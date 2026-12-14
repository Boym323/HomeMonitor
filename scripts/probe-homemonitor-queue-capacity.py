#!/usr/bin/env python3
"""Measure HomeMonitor queue saturation and exact recovery on disposable services."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener


MIN_FREE_BYTES = 2 * 1024**3
DEVICES = 24
GAUGES = 200
COUNTERS = 200
SAMPLES_PER_BATCH = GAUGES + COUNTERS
QUEUE_CAPACITY_BYTES = 64 << 20
MAX_EXPORT_BYTES = 128 << 20
PINNED_VM_SHA256 = "5018ff8b29c76a9cb798ddee9d0e7f191679c2b41498973039252a10381e2737"


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def epoch_milliseconds(raw: str) -> int:
    value = datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc)
    return int(value.timestamp()) * 1000 + value.microsecond // 1000


def add_expected_sample(expected: dict, sample: dict) -> None:
    labels = sample["labels"]
    device = labels.get("device")
    metric = sample.get("metric")
    if not isinstance(device, str) or not isinstance(metric, str):
        raise ValueError("queue sample has no metric/device identity")
    key = (metric, device)
    full_labels = {"__name__": metric, **labels,
                   "homemonitor_kind": sample["kind"], "homemonitor_unit": sample["unit"]}
    points = expected.setdefault(key, {"labels": full_labels, "points": {}})["points"]
    timestamp = epoch_milliseconds(sample["time"])
    if timestamp in points:
        raise ValueError(f"duplicate expected sample: {key} at {timestamp}")
    value = float(sample["value"])
    if not math.isfinite(value):
        raise ValueError("queue contains a non-finite value")
    points[timestamp] = value


def queue_expected(queue_dir: Path) -> tuple[dict, list[Path]]:
    files = sorted(queue_dir.glob("*.batch"))
    expected: dict = {}
    for path in files:
        record = json.loads(path.read_text(encoding="utf-8"))
        samples = record.get("samples")
        if not isinstance(samples, list) or not samples:
            raise ValueError(f"queue batch is empty or invalid: {path.name}")
        for sample in samples:
            add_expected_sample(expected, sample)
    return expected, files


def cancelled_samples_at_stop(attempted: int, retained: int, dropped_batches: int) -> int:
    unsubmitted = attempted - retained - dropped_batches * SAMPLES_PER_BATCH
    # Saturation is polled every 100ms while 24 scheduler workers may finish collections.
    # Count these collection results separately from queue rejections; they were not durable writes.
    if unsubmitted < 0 or unsubmitted > DEVICES * SAMPLES_PER_BATCH or unsubmitted % SAMPLES_PER_BATCH:
        raise ValueError(f"saturation accounting does not reconcile within one concurrent device cycle: {unsubmitted}")
    return unsubmitted


def add_successful_restart_cycle(expected: dict, run_report: dict) -> int:
    statuses = run_report.get("scheduler_status", {})
    timestamps = run_report.get("first_collection_times_utc", {})
    if len(statuses) != DEVICES or len(timestamps) != DEVICES:
        raise ValueError("recovery report omitted a device collection status")
    accepted = 0
    dropped = 0
    for task_id, status in statuses.items():
        try:
            device_number = int(task_id.rsplit("-", 1)[-1])
        except ValueError as exc:
            raise ValueError(f"unexpected fixture task id: {task_id}") from exc
        device = f"synthetic-{device_number:02d}"
        if status.get("sample_count") != SAMPLES_PER_BATCH:
            raise ValueError(f"incomplete fixture collection for {device}")
        if status.get("storage_error"):
            dropped += 1
            continue
        accepted += 1
        timestamp = timestamps.get(device)
        if not isinstance(timestamp, str):
            raise ValueError(f"successful collection has no timestamp for {device}")
        at = datetime.fromisoformat(timestamp.replace("Z", "+00:00")).astimezone(timezone.utc)
        slot = int(at.timestamp()) // 60
        device_index = int(device[-2:]) - 1
        for index in range(GAUGES):
            value = ((device_index * 17 + index * 13 + (slot % 10000) * 7) % 10000) / 100
            add_expected_sample(expected, {"metric": f"hm_bench_gauge_{index:03d}",
                "unit": "ratio", "kind": "gauge", "labels": {"collector": "http_json", "device": device},
                "time": timestamp, "value": value})
        for index in range(COUNTERS):
            value = device_index * 100000 + index * 100 + slot
            add_expected_sample(expected, {"metric": f"hm_bench_counter_{index:03d}_total",
                "unit": "items", "kind": "counter", "labels": {"collector": "http_json", "device": device},
                "time": timestamp, "value": value})
    if run_report.get("queue", {}).get("dropped_batches", 0) < dropped:
        raise ValueError("reported queue drop count is smaller than rejected fixture collections")
    return accepted


def validate_export(data: bytes, expected: dict) -> dict:
    actual = {}
    for line in data.splitlines():
        if not line:
            continue
        row = json.loads(line)
        labels = row.get("metric")
        if not isinstance(labels, dict) or "__name__" not in labels or "device" not in labels:
            raise ValueError("export row omitted its metric identity")
        key = (labels["__name__"], labels["device"])
        spec = expected.get(key)
        if spec is None or labels != spec["labels"] or key in actual:
            raise ValueError(f"export contains an unexpected/duplicate series: {key}")
        timestamps, values = row.get("timestamps"), row.get("values")
        if (not isinstance(timestamps, list) or not isinstance(values, list) or len(timestamps) != len(values)
                or any(type(timestamp) is not int for timestamp in timestamps)
                or timestamps != sorted(set(timestamps))):
            raise ValueError(f"export contains invalid or duplicate timestamps: {key}")
        points = {}
        for timestamp, raw_value in zip(timestamps, values, strict=True):
            value = float(raw_value)
            if not math.isfinite(value):
                raise ValueError(f"export contains a non-finite value: {key}")
            points[timestamp] = value
        if points != spec["points"]:
            missing = len(set(spec["points"]) - set(points))
            extra = len(set(points) - set(spec["points"]))
            raise ValueError(f"sample mismatch for {key}: missing={missing}, extra={extra}")
        actual[key] = points
    if set(actual) != set(expected):
        raise ValueError(f"export has {len(actual)} series; expected {len(expected)}")
    by_device = {}
    for (metric, device), points in actual.items():
        timestamps = sorted(points)
        prior = by_device.setdefault(device, timestamps)
        if prior != timestamps:
            raise ValueError(f"timestamps differ across series for {device}")
        kind = "counter" if metric.endswith("_total") else "gauge"
        index_metric = metric.removesuffix("_total") if kind == "counter" else metric
        index = int(index_metric.rsplit("_", 1)[-1])
        device_index = int(device[-2:]) - 1
        for timestamp, value in points.items():
            slot = timestamp // 60000
            wanted = (device_index * 100000 + index * 100 + slot) if kind == "counter" else (
                (device_index * 17 + index * 13 + (slot % 10000) * 7) % 10000 / 100)
            if value != wanted:
                raise ValueError(f"fixture value mismatch for {device}/{metric}/{timestamp}")
    return {"series": len(actual), "samples": sum(len(points) for points in actual.values()),
            "devices": len(by_device), "samples_per_series_by_device": {device: len(ts) for device, ts in by_device.items()},
            "duplicates": 0, "labels_timestamps_values_match": True, "raw_export_bytes": len(data),
            "raw_export_sha256": hashlib.sha256(data).hexdigest()}


def request_bytes(url: str, data: bytes | None = None) -> bytes:
    opener = build_opener(ProxyHandler({}))
    with opener.open(Request(url, data=data), timeout=30) as response:
        body = response.read(MAX_EXPORT_BYTES + 1)
    if len(body) > MAX_EXPORT_BYTES:
        raise ValueError("VictoriaMetrics export exceeds the 128 MiB probe limit")
    return body


def free_bytes(path: Path) -> int:
    free = shutil.disk_usage(path).free
    if free < MIN_FREE_BYTES + (64 << 20):
        raise RuntimeError("probe stopped to preserve the 2 GiB free-space reserve")
    return free


def filesystem_type(path: Path, mountinfo: str | None = None) -> str:
    resolved = str(path.resolve())
    text = mountinfo if mountinfo is not None else Path("/proc/self/mountinfo").read_text(encoding="utf-8")
    matches = []
    for line in text.splitlines():
        fields = line.split()
        try:
            separator = fields.index("-")
        except ValueError:
            continue
        mountpoint = fields[4].replace("\\040", " ").replace("\\011", "\t").replace("\\134", "\\")
        if resolved == mountpoint or resolved.startswith(mountpoint.rstrip("/") + "/"):
            matches.append((len(mountpoint), fields[separator + 1]))
    if not matches:
        raise ValueError("could not identify temporary-root filesystem type")
    return max(matches)[1]


def validate_output_path(output: Path, temp_root: Path) -> None:
    output = output.resolve()
    temp_root = temp_root.resolve()
    if output == temp_root or any(parent.name.startswith("hm-queue-capacity-") for parent in output.parents):
        raise ValueError("output must be outside the disposable run directory")


def run(args) -> dict:
    repo = Path(args.repo_root).resolve()
    root = Path(args.temp_root).resolve()
    vm_binary = Path(args.vm_binary).resolve()
    if not vm_binary.is_file() or not os.access(vm_binary, os.X_OK):
        raise ValueError("VictoriaMetrics binary is unavailable")
    if sha256(vm_binary) != PINNED_VM_SHA256:
        raise ValueError("VictoriaMetrics binary does not match the pinned v1.158.0 build")
    status = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=repo,
                            capture_output=True, text=True, timeout=10, check=True)
    if status.stdout.strip():
        raise ValueError("run from a clean source tree so build metadata is reproducible")
    free_before = free_bytes(root)
    if filesystem_type(root) in {"tmpfs", "ramfs", "devtmpfs", "hugetlbfs"}:
        raise ValueError("temporary root must use a disk-backed filesystem")
    with tempfile.TemporaryDirectory(prefix="hm-queue-capacity-", dir=root) as temporary:
        work = Path(temporary)
        os.chmod(work, 0o700)
        queue_dir = work / "queue"
        queue_dir.mkdir(mode=0o700)
        data_dir = work / "vm-data"
        data_dir.mkdir(mode=0o700)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        base = f"http://127.0.0.1:{port}"
        fixture_binary = work / "homemonitor-benchmark-fixture"
        go = shutil.which("go", path=os.pathsep.join(filter(None, (os.environ.get("PATH", ""), "/usr/local/go/bin", "/usr/bin"))))
        if go is None:
            raise RuntimeError("Go compiler is unavailable")
        build_env = os.environ.copy()
        build_env.setdefault("HOME", str(Path.home()))
        build = subprocess.run([go, "build", "-p", "2", "-o", str(fixture_binary), "./cmd/homemonitor-benchmark-fixture"],
                               cwd=repo, env=build_env, capture_output=True, text=True, timeout=120, check=False)
        if build.returncode:
            raise RuntimeError("fixture build failed: " + "\n".join((build.stderr or build.stdout).splitlines()[-8:]))
        fixture_hash = sha256(fixture_binary)
        version = subprocess.run([go, "version", "-m", str(fixture_binary)], capture_output=True, text=True,
                                 timeout=15, check=True).stdout
        # Deliberately keep the local VM offline while the queue reaches its declared 64 MiB limit.
        saturation = subprocess.run([str(fixture_binary), "queue", "-data-dir", str(queue_dir), "-vm-url", base,
            "-devices", str(DEVICES), "-gauges", str(GAUGES), "-counters", str(COUNTERS), "-interval", "1s",
            "-run-for", "3m", "-stop-on-saturation", "-keep-pending", "-drain-timeout", "0s"],
            capture_output=True, text=True, timeout=210, check=False)
        if saturation.returncode:
            raise RuntimeError("queue saturation phase failed: " + saturation.stderr[-2000:])
        saturation_lines = [line for line in saturation.stdout.splitlines() if line.startswith("{")]
        saturation_report = json.loads(saturation_lines[-1])
        if saturation_report.get("stop_reason") != "queue_saturated":
            raise RuntimeError("queue failed to reach saturation during the bounded outage")
        expected, pending_files = queue_expected(queue_dir)
        retained_samples = sum(len(item["points"]) for item in expected.values())
        initial_status = saturation_report["queue"]
        if initial_status["capacity_bytes"] != QUEUE_CAPACITY_BYTES or not initial_status["dropped_batches"]:
            raise RuntimeError(f"queue cap/drop state is unexpected: {initial_status}")
        if initial_status["pending_bytes"] >= initial_status["capacity_bytes"]:
            raise RuntimeError("queue pending bytes exceeded its declared capacity")
        try:
            cancelled_samples = cancelled_samples_at_stop(saturation_report["samples_collected"], retained_samples,
                                                          initial_status["dropped_batches"])
        except ValueError as exc:
            raise RuntimeError(str(exc)) from exc
        per_device_samples = {}
        for (metric, device), item in expected.items():
            per_device_samples[device] = per_device_samples.get(device, 0) + len(item["points"])
        if len(expected) != DEVICES * (GAUGES + COUNTERS) or set(per_device_samples) != {
                f"synthetic-{device:02d}" for device in range(1, DEVICES + 1)}:
            raise RuntimeError("saturated queue did not preserve the complete active series profile")
        pending_logical_bytes = sum(path.stat().st_size for path in pending_files)
        pending_allocated_bytes = sum(path.stat().st_blocks * 512 for path in pending_files)
        vm_log = (work / "victoriametrics.log").open("wb")
        vm = subprocess.Popen([str(vm_binary), f"-storageDataPath={data_dir}", f"-httpListenAddr=127.0.0.1:{port}",
            "-retentionPeriod=30d", "-memory.allowedPercent=10", "-search.latencyOffset=0s",
            "-search.maxResponseSeries=20000"], stdout=vm_log, stderr=subprocess.STDOUT, start_new_session=True)
        try:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                try:
                    request_bytes(base + "/health")
                    break
                except Exception:
                    if vm.poll() is not None:
                        raise RuntimeError("disposable VictoriaMetrics exited before readiness")
                    time.sleep(.2)
            else:
                raise TimeoutError("disposable VictoriaMetrics readiness timed out")
            recovery_started = time.monotonic()
            recovery = subprocess.run([str(fixture_binary), "queue", "-data-dir", str(queue_dir), "-vm-url", base,
                "-devices", str(DEVICES), "-gauges", str(GAUGES), "-counters", str(COUNTERS), "-interval", "1s",
                "-drain-timeout", "180s"], capture_output=True, text=True, timeout=240, check=False)
            recovery_seconds = time.monotonic() - recovery_started
            if recovery.returncode:
                raise RuntimeError("queue restart/drain failed: " + recovery.stderr[-2000:])
            recovery_report = json.loads(recovery.stdout)
            recovery_status = recovery_report["queue"]
            if recovery_status["pending_batches"] or recovery_status["pending_bytes"] or recovery_status["uncertain"]:
                raise RuntimeError(f"queue did not drain cleanly: {recovery_status}")
            new_drops = recovery_status["dropped_batches"] - initial_status["dropped_batches"]
            accepted_new_batches = add_successful_restart_cycle(expected, recovery_report)
            if new_drops != DEVICES - accepted_new_batches:
                raise RuntimeError(f"restart cycle reconciliation failed: drops={new_drops}, accepted={accepted_new_batches}")
            for attempt in range(4):
                time.sleep(1)
                start = min(min(item["points"]) for item in expected.values()) - 1000
                end = max(max(item["points"]) for item in expected.values()) + 1000
                query = urlencode({"match[]": '{__name__=~"hm_bench_.*"}', "start": str(start / 1000), "end": str(end / 1000)})
                try:
                    export = request_bytes(base + "/api/v1/export?" + query)
                    validation = validate_export(export, expected)
                    break
                except ValueError:
                    if attempt == 3:
                        raise
            if recovery_status["dropped_batches"] != initial_status["dropped_batches"] + new_drops:
                raise RuntimeError("persistent queue drop count changed unexpectedly")
            return {"status": "pass", "synthetic": True, "candidate": "HomeMonitor A queue",
                "profile": {"devices": DEVICES, "series": DEVICES * (GAUGES + COUNTERS),
                            "samples_per_device_per_batch": SAMPLES_PER_BATCH,
                            "queue_outage_interval_seconds": 1,
                            "reference_interval_seconds": 60,
                            "accelerated_time_multiplier": 60},
                "saturation": {"duration_seconds": (datetime.fromisoformat(saturation_report["run_ended_utc"]) -
                                datetime.fromisoformat(saturation_report["run_started_utc"])).total_seconds(),
                    "reason": saturation_report["stop_reason"], "queue_capacity_bytes": initial_status["capacity_bytes"],
                    "pending_batches": initial_status["pending_batches"], "pending_bytes": initial_status["pending_bytes"],
                    "pending_logical_file_bytes": pending_logical_bytes,
                    "pending_allocated_file_bytes": pending_allocated_bytes,
                    "retained_samples": retained_samples, "retained_series": len(expected),
                    "min_retained_samples_per_device": min(per_device_samples.values()),
                    "rejected_batches": initial_status["dropped_batches"],
                    "rejected_samples": initial_status["dropped_batches"] * SAMPLES_PER_BATCH,
                    "collected_not_enqueued_samples_at_test_stop": cancelled_samples,
                    "retry_count": initial_status["retries"], "delivery_error_visible": initial_status["last_delivery_error"],
                    "durability_uncertain": initial_status["uncertain"]},
                "recovery": {"elapsed_seconds_including_one_scheduled_cycle": recovery_seconds,
                    "new_cycle_batches_accepted": accepted_new_batches, "new_cycle_batches_rejected": new_drops,
                    "pending_batches_after_recovery": recovery_status["pending_batches"],
                    "pending_bytes_after_recovery": recovery_status["pending_bytes"],
                    "persistent_rejected_batch_count": recovery_status["dropped_batches"],
                    "verification": validation},
                "environment": {"homemonitor_commit": subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo,
                    capture_output=True, text=True, timeout=10, check=True).stdout.strip(),
                    "fixture_sha256": fixture_hash, "fixture_build_metadata": version.strip(),
                    "victoria_metrics_version": subprocess.run([str(vm_binary), "-version"], capture_output=True,
                        text=True, timeout=15, check=True).stdout.strip(), "victoria_metrics_sha256": sha256(vm_binary),
                    "free_bytes_before": free_before, "free_bytes_after": free_bytes(root)},
                "limitations": ["The outage phase uses a 1s fixture interval to reach queue saturation quickly; retained cycles are converted to the configured 60s interval for capacity reporting.",
                    "The test verifies the exact recovered queue contents and explicitly accounts for additional batches rejected while restart recovery was draining; it is not a continuous steady-state performance comparison."]}
        finally:
            vm.terminate()
            try:
                vm.wait(timeout=5)
            except subprocess.TimeoutExpired:
                vm.kill(); vm.wait(timeout=5)
            vm_log.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vm-binary", default="/usr/local/bin/victoria-metrics-prod")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--temp-root", default="/var/tmp")
    parser.add_argument("--output", required=True, help="persistent JSON result path outside the disposable work directory")
    args = parser.parse_args()
    output = Path(args.output).resolve()
    temp_root = Path(args.temp_root).resolve()
    try:
        validate_output_path(output, temp_root)
    except ValueError as exc:
        parser.error(str(exc))
    result = run(args)
    output.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    output.write_text(json.dumps(result, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
