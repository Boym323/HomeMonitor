#!/usr/bin/env python3
"""Run a complete synthetic HomeMonitor queue-to-VictoriaMetrics raw parity probe."""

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
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


DEVICES = 24
GAUGES = 200
COUNTERS = 200
EXPECTED_SAMPLES = DEVICES * (GAUGES + COUNTERS)
MIN_FREE_BYTES = 2 * 1024**3
EXPORT_LIMIT_BYTES = 128 << 20
MAX_SHORT_CYCLES = 6
MAX_SOAK_CYCLES = 76


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def open_local(request: Request, timeout: float = 5):
    return build_opener(ProxyHandler({}), _NoRedirectHandler()).open(request, timeout=timeout)


def request_bytes(base: str, path: str, params: dict[str, str] | None = None, limit: int = EXPORT_LIMIT_BYTES, post: bool = False) -> bytes:
    url = base + path
    body = None
    if params and post:
        body = urlencode(params).encode()
    elif params:
        url += "?" + urlencode(params)
    headers = {"Content-Type": "application/x-www-form-urlencoded"} if body is not None else {}
    with open_local(Request(url, data=body, headers=headers), timeout=10) as response:
        if response.status != 200:
            raise RuntimeError(f"isolated VictoriaMetrics returned HTTP {response.status}")
        data = response.read(limit + 1)
    if len(data) > limit:
        raise RuntimeError("VictoriaMetrics export exceeded the 64 MiB response limit")
    return data


def expected_value(kind: str, device: int, index: int, timestamp_ms: int) -> float:
    minute = timestamp_ms // 60_000
    if kind == "counter":
        return float(device * 100_000 + index * 100 + minute)
    return float((device * 17 + index * 13 + (minute % 10_000) * 7) % 10_000) / 100


def expected_series() -> dict[tuple[str, str], tuple[str, str, int]]:
    result = {}
    for device in range(DEVICES):
        device_name = f"synthetic-{device + 1:02d}"
        for kind, count in (("gauge", GAUGES), ("counter", COUNTERS)):
            prefix = "hm_bench_gauge" if kind == "gauge" else "hm_bench_counter"
            for index in range(count):
                metric = f"{prefix}_{index:03d}" + ("_total" if kind == "counter" else "")
                result[(device_name, metric)] = (kind, "ratio" if kind == "gauge" else "items", index)
    return result


def parse_and_verify_export(data: bytes, report: dict) -> dict:
    expected = expected_series()
    first_times = report["first_collection_times_utc"]
    last_times = report["last_collection_times_utc"]
    calls_by_device = report["collection_calls_by_device"]
    if len(first_times) != DEVICES or len(last_times) != DEVICES or len(calls_by_device) != DEVICES:
        raise ValueError("queue report does not include first/last timestamps and calls for every device")
    expected_times = {}
    for device_name, raw in first_times.items():
        at = datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc)
        expected_times[device_name] = int(at.timestamp() * 1000)
    last_expected_times = {
        device_name: int(datetime.fromisoformat(raw.replace("Z", "+00:00")).astimezone(timezone.utc).timestamp() * 1000)
        for device_name, raw in last_times.items()
    }

    seen = set()
    timestamps_by_device = {}
    matched_points = 0
    for line in data.splitlines():
        if not line:
            continue
        record = json.loads(line)
        labels = record.get("metric")
        if not isinstance(labels, dict):
            raise ValueError("VictoriaMetrics export row has no metric labels")
        device = labels.get("device")
        metric = labels.get("__name__")
        key = (device, metric)
        if key not in expected or key in seen:
            raise ValueError("VictoriaMetrics export contains an unexpected or duplicate series")
        seen.add(key)
        kind, unit, index = expected[key]
        wanted_labels = {
            "__name__": metric,
            "collector": "http_json",
            "device": device,
            "homemonitor_kind": kind,
            "homemonitor_unit": unit,
        }
        if labels != wanted_labels:
            raise ValueError(f"series labels differ from the fixture contract for {device}/{metric}")
        timestamps = record.get("timestamps")
        values = record.get("values")
        expected_count = calls_by_device.get(device)
        if (type(expected_count) is not int or expected_count < 1 or not isinstance(timestamps, list)
                or not isinstance(values, list) or len(timestamps) != expected_count or len(values) != expected_count):
            raise ValueError(f"raw export has missing or duplicate points for {device}/{metric}")
        if any(type(timestamp) is not int for timestamp in timestamps) or timestamps != sorted(set(timestamps)):
            raise ValueError(f"raw export contains duplicate or invalid timestamps for {device}/{metric}")
        if timestamps[0] != expected_times.get(device) or timestamps[-1] != last_expected_times.get(device):
            raise ValueError(f"sample timestamps differ from the collector run times for {device}/{metric}")
        previous = timestamps_by_device.setdefault(device, timestamps)
        if previous != timestamps:
            raise ValueError(f"series timestamps differ within device {device}")
        for timestamp, raw_value in zip(timestamps, values, strict=True):
            try:
                value = float(raw_value)
            except (TypeError, ValueError) as exc:
                raise ValueError("VictoriaMetrics export contains a non-numeric sample") from exc
            wanted = expected_value(kind, int(device[-2:]) - 1, index, timestamp)
            if not math.isfinite(value) or value != wanted:
                raise ValueError(f"sample value differs from the fixture contract for {device}/{metric}")
            matched_points += 1

    expected_points = sum(calls_by_device.values()) * (GAUGES + COUNTERS)
    if len(seen) != EXPECTED_SAMPLES or matched_points != expected_points or expected_points != report.get("samples_collected"):
        raise ValueError(f"raw export has {matched_points} samples; expected exactly {expected_points}")
    return {
        "series": len(seen), "samples": matched_points, "labels_timestamps_values_equal": True,
        "duplicates": 0, "raw_export_bytes": len(data), "raw_export_sha256": hashlib.sha256(data).hexdigest(),
    }


def free_bytes(path: Path) -> int:
    return shutil.disk_usage(path).free


def reserve_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def validate_cycles(cycles: int, allow_long_soak: bool = False) -> None:
    if cycles < 1 or cycles > MAX_SOAK_CYCLES:
        raise ValueError(f"cycles must be between 1 and {MAX_SOAK_CYCLES}")
    if cycles > MAX_SHORT_CYCLES and not allow_long_soak:
        raise ValueError("cycles above 6 require --allow-long-soak and systemd supervision")


def run(args) -> dict:
    repo = Path(args.repo_root).resolve()
    vm_binary = Path(args.vm_binary).resolve()
    fixture_source = repo / "cmd" / "homemonitor-benchmark-fixture"
    if not (fixture_source / "main.go").is_file() or not vm_binary.is_file() or not os.access(vm_binary, os.X_OK):
        raise ValueError("repo root or VictoriaMetrics executable is invalid")
    work_parent = Path(args.temp_root).resolve()
    work_parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if free_bytes(work_parent) < MIN_FREE_BYTES:
        raise ValueError("at least 2 GiB must remain free before starting the isolated parity probe")
    validate_cycles(args.cycles, args.allow_long_soak)

    with tempfile.TemporaryDirectory(prefix="hm-raw-parity-", dir=work_parent) as raw_work:
        work = Path(raw_work)
        os.chmod(work, 0o700)
        vm_data = work / "vm-data"
        queue_data = work / "queue-data"
        vm_data.mkdir(mode=0o700)
        port = reserve_loopback_port()
        base = f"http://127.0.0.1:{port}"
        fixture_binary = work / "homemonitor-benchmark-fixture"
        build = subprocess.run(
            ["go", "build", "-o", str(fixture_binary), "./cmd/homemonitor-benchmark-fixture"],
            cwd=repo, capture_output=True, text=True, timeout=120, check=False,
        )
        if build.returncode != 0:
            raise RuntimeError("could not build the benchmark fixture binary")
        fixture_sha = sha256_file(fixture_binary)
        vm_sha = sha256_file(vm_binary)
        vm_version = subprocess.run([str(vm_binary), "-version"], capture_output=True, text=True, timeout=15, check=False)
        if vm_version.returncode != 0 or not vm_version.stdout.strip():
            raise RuntimeError("could not read VictoriaMetrics version metadata")
        source_commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, timeout=10, check=False)
        if source_commit.returncode != 0:
            raise RuntimeError("could not identify the HomeMonitor source commit")
        build_info = subprocess.run(["go", "version", "-m", str(fixture_binary)], capture_output=True, text=True, timeout=15, check=False)
        if build_info.returncode != 0:
            raise RuntimeError("could not read Go fixture build metadata")
        vm_args = [
            str(vm_binary), f"-storageDataPath={vm_data}", f"-httpListenAddr=127.0.0.1:{port}",
            "-retentionPeriod=1d", "-memory.allowedPercent=10", "-search.maxMemoryPerQuery=64MiB",
            "-search.maxResponseSeries=200", "-search.maxPointsPerTimeseries=1500",
            "-search.maxConcurrentRequests=4", "-dedup.minScrapeInterval=1ms",
        ]
        vm_log = (work / "victoria-metrics.log").open("wb")
        vm = subprocess.Popen(vm_args, stdout=vm_log, stderr=subprocess.STDOUT, start_new_session=True)
        queue_result = None
        try:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if vm.poll() is not None:
                    raise RuntimeError("isolated VictoriaMetrics exited before becoming ready")
                try:
                    request_bytes(base, "/health", limit=1024)
                    break
                except Exception:
                    time.sleep(0.25)
            else:
                raise TimeoutError("isolated VictoriaMetrics did not become ready in 20 seconds")

            queue_args = [
                str(fixture_binary), "queue", "--data-dir", str(queue_data), "--vm-url", base,
                "--devices", str(DEVICES), "--gauges", str(GAUGES), "--counters", str(COUNTERS),
                "--interval", "60s", "--collection-timeout", "30s", "--drain-timeout", "30s",
            ]
            run_seconds = 0
            if args.cycles > 1:
                run_seconds = (args.cycles - 1) * 60 + 30
                queue_args.extend(["--run-for", f"{run_seconds}s"])
            queue_result = subprocess.run(queue_args, capture_output=True, text=True, timeout=run_seconds + 90, check=False)
            if queue_result.returncode != 0:
                raise RuntimeError("HomeMonitor full-profile queue cycle failed")
            report = json.loads(queue_result.stdout.strip().splitlines()[-1])
            expected_samples = EXPECTED_SAMPLES * args.cycles
            if report.get("samples_collected") != expected_samples or report.get("collection_calls") != DEVICES * args.cycles:
                raise ValueError("HomeMonitor queue collected an unexpected number of full profile cycles")
            expected_stop = "one_cycle" if args.cycles == 1 else "duration_elapsed"
            if report.get("stop_reason") != expected_stop or report.get("pending_preserved_for_restart"):
                raise ValueError("HomeMonitor queue cycle did not finish in a drained state")
            queue_status = report.get("queue", {})
            if (queue_status.get("pending_batches") != 0 or queue_status.get("dropped_batches") != 0
                    or queue_status.get("uncertain") or queue_status.get("last_delivery_error")):
                raise ValueError("HomeMonitor queue reported pending, dropped, or uncertain data")
            if any(value != args.cycles for value in report.get("collection_calls_by_device", {}).values()):
                raise ValueError("a synthetic device did not complete the expected collection count")
            if any(status.get("missed_runs", 0) != 0 or status.get("queue_saturated", 0) != 0 for status in report.get("scheduler_status", {}).values()):
                raise ValueError("scheduler reported a missed run or queue saturation")

            # Respect the upstream 30-second query visibility offset so the
            # export proves data after its normal query-visibility boundary.
            time.sleep(31)
            observed_times = [
                datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
                for value in report["first_collection_times_utc"].values()
            ]
            observed_times.extend(
                datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
                for value in report["last_collection_times_utc"].values()
            )
            export = request_bytes(base, "/api/v1/export", {
                "match[]": '{__name__=~"hm_bench_.*"}',
                "start": f"{min(observed_times) - 1:.3f}",
                "end": f"{max(observed_times) + 1:.3f}",
            }, post=True)
            if not export:
                raise ValueError("VictoriaMetrics raw export was empty after the normal query-visibility offset")
            parity = parse_and_verify_export(export, report)
            if free_bytes(work_parent) < MIN_FREE_BYTES:
                raise ValueError("the parity probe would leave less than the required 2 GiB free")
            config = {
                "profile": {"devices": DEVICES, "gauges_per_device": GAUGES, "counters_per_device": COUNTERS,
                            "interval": "60s", "collection_cycles": args.cycles},
                "queue_capacity_bytes": 64 * 1024**2,
                "victoria_metrics_flags": [
                    "-retentionPeriod=1d", "-memory.allowedPercent=10", "-search.maxMemoryPerQuery=64MiB",
                    "-search.maxResponseSeries=200", "-search.maxPointsPerTimeseries=1500",
                    "-search.maxConcurrentRequests=4", "-dedup.minScrapeInterval=1ms",
                ],
                "query_visibility_wait_seconds": 31,
                "stream_aggregation": False,
            }
            return {
                "status": "pass", "profile": {"devices": DEVICES, "gauges_per_device": GAUGES, "counters_per_device": COUNTERS,
                            "active_series": EXPECTED_SAMPLES, "collection_cycles": args.cycles,
                            "samples_per_cycle": EXPECTED_SAMPLES, "samples_total": expected_samples},
                "soak": {"long_soak": args.cycles > MAX_SHORT_CYCLES, "scheduled_duration_seconds": run_seconds},
                "parity": parity, "queue": queue_status,
                "collection": {"run_started_utc": report["run_started_utc"], "run_ended_utc": report["run_ended_utc"],
                                "calls": report["collection_calls"], "samples": report["samples_collected"],
                                "calls_by_device": report["collection_calls_by_device"],
                                "first_timestamps_utc": report["first_collection_times_utc"],
                                "last_timestamps_utc": report["last_collection_times_utc"]},
                "victoria_metrics": {"sha256": vm_sha, "version": vm_version.stdout.strip()},
                "fixture_binary_sha256": fixture_sha, "fixture_build_metadata": build_info.stdout.strip(),
                "fixture_commit": source_commit.stdout.strip(), "probe_source_sha256": sha256_file(Path(__file__).resolve()),
                "config": config, "config_sha256": hashlib.sha256(json.dumps(config, sort_keys=True).encode()).hexdigest(),
            }
        finally:
            vm.terminate()
            try:
                vm.wait(timeout=5)
            except subprocess.TimeoutExpired:
                vm.kill()
                vm.wait(timeout=5)
            vm_log.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vm-binary", default="/usr/local/bin/victoria-metrics-prod", help="VictoriaMetrics executable used for a disposable local instance")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--temp-root", default="/var/tmp", help="directory on a filesystem with at least 2 GiB free")
    parser.add_argument("--cycles", type=int, default=1, help="complete 60-second full-profile cycles (1..76)")
    parser.add_argument("--allow-long-soak", action="store_true", help="allow 7..76 cycles; use a systemd unit with a time limit and resource guards")
    args = parser.parse_args()
    try:
        result = run(args)
    except Exception as exc:
        parser.exit(1, f"parity probe failed: {exc}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
