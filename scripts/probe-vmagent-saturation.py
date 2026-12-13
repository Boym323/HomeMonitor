#!/usr/bin/env python3
"""Measure vmagent persistent-queue saturation and exact raw sample loss.

This opt-in probe uses only loopback synthetic Prometheus targets and fresh
VictoriaMetrics/vmagent state. It must run under a bounded systemd service.
The requested 64 MiB remote-write queue limit is intentionally tested as-is;
the report records the effective on-disk bound and complete post-recovery raw
export comparison.
"""

import argparse
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import re
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from urllib.parse import urlencode
from urllib.request import ProxyHandler, Request, build_opener


DEVICES = 24
GAUGES = 200
COUNTERS = 200
SERIES_PER_TARGET = DEVICES * (GAUGES + COUNTERS)
MIN_FREE_BYTES = 2 * 1024**3
MAX_TARGETS = 20
MAX_RUNTIME_SECONDS = 1800
QUERY_VISIBILITY_SECONDS = 31
COUNTERS_TO_RECORD = (
    "vm_persistentqueue_bytes_dropped_total",
    "vm_persistentqueue_blocks_dropped_total",
    "vm_persistentqueue_bytes_pending",
    "vmagent_remotewrite_samples_dropped_total",
    "vmagent_remotewrite_packets_dropped_total",
    "vmagent_remotewrite_push_failures_total",
    "vmagent_remotewrite_pending_data_bytes",
    "vmagent_remotewrite_bytes_sent_total",
    "vm_promscrape_scrapes_total",
    "vm_promscrape_scrapes_failed_total",
    "vm_promscrape_samples_scraped",
)


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def free_bytes(path: Path) -> int:
    return os.statvfs(path).f_bavail * os.statvfs(path).f_frsize


def check_free_space(path: Path, report: dict) -> int:
    available = free_bytes(path)
    report["minimum_free_bytes_observed"] = min(report.get("minimum_free_bytes_observed", available), available)
    if available < MIN_FREE_BYTES:
        raise RuntimeError("free space fell below the mandatory 2 GiB floor")
    return available


def guarded_lines(response, path: Path, report: dict):
    last_check = time.monotonic()
    for line in response:
        now = time.monotonic()
        if now - last_check >= 5:
            check_free_space(path, report)
            last_check = now
        yield line


def require_systemd_limits() -> dict:
    """Require a cgroup-v2 transient unit capped at <=512 MiB and <=50% CPU."""
    raw = Path("/proc/self/cgroup").read_text(encoding="ascii")
    cg_rel = next((line.split("::", 1)[1] for line in raw.splitlines() if "::" in line), None)
    if cg_rel is None:
        raise RuntimeError("cgroup v2 is required for the saturation probe")
    cg = Path("/sys/fs/cgroup") / cg_rel.lstrip("/")
    memory_raw = (cg / "memory.max").read_text(encoding="ascii").strip()
    cpu_raw = (cg / "cpu.max").read_text(encoding="ascii").split()
    if memory_raw == "max" or len(cpu_raw) != 2 or cpu_raw[0] == "max":
        raise RuntimeError("the systemd unit must set finite memory and CPU limits")
    memory_max = int(memory_raw)
    quota, period = map(int, cpu_raw)
    tasks_raw = (cg / "pids.max").read_text(encoding="ascii").strip()
    if tasks_raw == "max":
        raise RuntimeError("the systemd unit must set a finite TasksMax")
    tasks_max = int(tasks_raw)
    if memory_max > 512 * 1024**2 or quota * 2 > period or tasks_max > 64:
        raise RuntimeError("the saturation probe requires MemoryMax<=512MiB, CPUQuota<=50%, and TasksMax<=64")
    return {
        "memory_max_bytes": memory_max,
        "cpu_quota": quota,
        "cpu_period": period,
        "tasks_max": tasks_max,
    }


def metric_totals(payload: str) -> dict[str, float | None]:
    """Sum matching Prometheus counter/gauge samples, preserving absent metrics."""
    wanted = set(COUNTERS_TO_RECORD)
    totals: dict[str, float | None] = {name: None for name in wanted}
    pattern = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s+([-+0-9.eE]+)(?:\s+\d+)?\s*$")
    for line in payload.splitlines():
        match = pattern.match(line)
        if not match or match.group(1) not in wanted:
            continue
        name, raw = match.groups()
        value = float(raw)
        totals[name] = (totals[name] or 0.0) + value
    return totals


def expected_value(kind: str, device: int, index: int, cycle: int) -> float:
    if kind == "counter":
        return float(device * 100_000 + index * 100 + cycle)
    return float((device * 17 + index * 13 + cycle * 7) % 10_000) / 100


def expected_series(shard: str, instance: str) -> dict[tuple[str, str], dict[str, str]]:
    result = {}
    for device in range(DEVICES):
        device_name = f"synthetic-{device + 1:02d}"
        for kind, count in (("gauge", GAUGES), ("counter", COUNTERS)):
            prefix = "hm_bench_gauge" if kind == "gauge" else "hm_bench_counter"
            unit = "ratio" if kind == "gauge" else "items"
            for index in range(count):
                metric = f"{prefix}_{index:03d}" + ("_total" if kind == "counter" else "")
                result[(device_name, metric)] = {
                    "__name__": metric,
                    "collector": "http_json",
                    "device": device_name,
                    "homemonitor_kind": kind,
                    "homemonitor_unit": unit,
                    "job": "homemonitor-saturation",
                    "instance": instance,
                    "shard": shard,
                }
    return result


def verify_export(response, cycles_by_shard: dict[str, list[int]], targets: int, instances_by_shard: dict[str, str]) -> dict:
    """Stream the complete native export and validate every observed point."""
    expected_labels = {
        shard: expected_series(shard, instances_by_shard[shard])
        for shard in cycles_by_shard
    }
    cycles_by_time = {
        shard: {timestamp: cycle for cycle, timestamp in enumerate(timestamps)}
        for shard, timestamps in cycles_by_shard.items()
    }
    if any(len(by_time) != len(cycles_by_shard[shard]) for shard, by_time in cycles_by_time.items()):
        raise ValueError("fixture generated repeated timestamps within a shard")

    seen_series: set[tuple[str, str, str]] = set()
    points = 0
    missing = 0
    digest = hashlib.sha256()
    rows = 0
    per_shard = {
        shard: {"series": 0, "observed_samples": 0, "missing_samples": 0,
                "minimum_samples_per_series": None, "maximum_samples_per_series": 0,
                "first_timestamp_ms": None, "last_timestamp_ms": None}
        for shard in cycles_by_shard
    }
    for line in response:
        digest.update(line)
        if not line.strip():
            continue
        record = json.loads(line)
        labels = record.get("metric")
        if not isinstance(labels, dict):
            raise ValueError("VictoriaMetrics export row has no metric labels")
        shard = labels.get("shard")
        key = (shard, labels.get("device"), labels.get("__name__"))
        if shard not in cycles_by_shard or key in seen_series or key[1:] not in expected_labels[shard]:
            raise ValueError("export contains an unexpected or duplicate series")
        seen_series.add(key)
        rows += 1
        shard_stats = per_shard[shard]
        shard_stats["series"] += 1
        if labels != expected_labels[shard][key[1:]]:
            raise ValueError(f"series labels differ from the fixture contract for {key}")

        timestamps = record.get("timestamps")
        values = record.get("values")
        if not isinstance(timestamps, list) or not isinstance(values, list) or len(timestamps) != len(values):
            raise ValueError("export row has invalid timestamps or values")
        if any(type(timestamp) is not int for timestamp in timestamps) or timestamps != sorted(set(timestamps)):
            raise ValueError("export row contains duplicate, unordered, or invalid timestamps")
        lookup = cycles_by_time[shard]
        kind = labels["homemonitor_kind"]
        device = int(labels["device"][-2:]) - 1
        metric = labels["__name__"]
        index = int(metric.removesuffix("_total").rsplit("_", 1)[-1])
        present = set(timestamps)
        if not present.issubset(lookup):
            raise ValueError(f"export contains a timestamp not served by fixture shard {shard}")
        wanted_count = len(lookup)
        row_missing = wanted_count - len(timestamps)
        missing += row_missing
        shard_stats["missing_samples"] += row_missing
        shard_stats["observed_samples"] += len(timestamps)
        shard_stats["minimum_samples_per_series"] = (
            len(timestamps) if shard_stats["minimum_samples_per_series"] is None
            else min(shard_stats["minimum_samples_per_series"], len(timestamps))
        )
        shard_stats["maximum_samples_per_series"] = max(shard_stats["maximum_samples_per_series"], len(timestamps))
        if timestamps:
            first = min(timestamps)
            last = max(timestamps)
            shard_stats["first_timestamp_ms"] = (
                first if shard_stats["first_timestamp_ms"] is None
                else min(shard_stats["first_timestamp_ms"], first)
            )
            shard_stats["last_timestamp_ms"] = (
                last if shard_stats["last_timestamp_ms"] is None
                else max(shard_stats["last_timestamp_ms"], last)
            )
        for timestamp, raw_value in zip(timestamps, values, strict=True):
            cycle = lookup[timestamp]
            try:
                value = float(raw_value)
            except (TypeError, ValueError) as exc:
                raise ValueError("export contains a non-numeric sample") from exc
            wanted = expected_value(kind, device, index, cycle)
            if not math.isfinite(value) or value != wanted:
                raise ValueError(f"sample value differs from fixture for {key} at {timestamp}")
            points += 1

    expected_rows = targets * SERIES_PER_TARGET
    expected_points = sum(map(len, cycles_by_shard.values())) * SERIES_PER_TARGET
    if rows != expected_rows or len(seen_series) != expected_rows:
        raise ValueError(f"raw export has {rows} series; expected {expected_rows}")
    if points + missing != expected_points:
        raise ValueError("raw export point accounting is inconsistent")
    return {
        "series": rows,
        "expected_samples": expected_points,
        "observed_samples": points,
        "missing_samples": missing,
        "duplicate_series": 0,
        "export_sha256": digest.hexdigest(),
        "per_shard": per_shard,
    }


def choose_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def get_local(url: str, timeout: float = 5, read_limit: int = 64 << 20) -> bytes:
    opener = build_opener(ProxyHandler({}))
    with opener.open(url, timeout=timeout) as response:
        data = response.read(read_limit + 1)
    if len(data) > read_limit:
        raise RuntimeError("local response exceeded the configured safety limit")
    return data


def stop_process(process: subprocess.Popen | None, timeout: int = 10) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=10)


class FixtureState:
    def __init__(self):
        self.lock = threading.Lock()
        self.cycles: dict[str, list[int]] = {}
        self.errors = 0

    def next_cycle(self, shard: str) -> tuple[int, int]:
        with self.lock:
            series = self.cycles.setdefault(shard, [])
            cycle = len(series)
            timestamp = int(time.time() * 1000)
            if series and timestamp <= series[-1]:
                timestamp = series[-1] + 1
            series.append(timestamp)
            return cycle, timestamp


def make_handler(state: FixtureState, shard: str):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self):
            if self.path.partition("?")[0] != "/metrics":
                self.send_error(400)
                return
            cycle, timestamp = state.next_cycle(shard)
            lines = []
            for device in range(DEVICES):
                device_name = f"synthetic-{device + 1:02d}"
                for kind, count in (("gauge", GAUGES), ("counter", COUNTERS)):
                    prefix = "hm_bench_gauge" if kind == "gauge" else "hm_bench_counter"
                    unit = "ratio" if kind == "gauge" else "items"
                    for index in range(count):
                        metric = f"{prefix}_{index:03d}" + ("_total" if kind == "counter" else "")
                        value = expected_value(kind, device, index, cycle)
                        lines.append(
                            f'{metric}{{collector="http_json",device="{device_name}",'
                            f'homemonitor_kind="{kind}",homemonitor_unit="{unit}"}} '
                            f"{value:.12g} {timestamp}\n"
                        )
            body = "".join(lines).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
                self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                with state.lock:
                    state.errors += 1

        def log_message(self, _format, *_args):
            return

    return Handler


def queue_disk_usage(path: Path) -> dict:
    logical = 0
    allocated = 0
    files = 0
    if path.exists():
        for item in path.rglob("*"):
            if item.is_file():
                stat = item.stat()
                logical += stat.st_size
                allocated += stat.st_blocks * 512
                files += 1
    return {"logical_bytes": logical, "allocated_bytes": allocated, "files": files}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vm-binary", type=Path, required=True)
    parser.add_argument("--vmagent-binary", type=Path, required=True)
    parser.add_argument("--vm-sha256", required=True)
    parser.add_argument("--vmagent-sha256", required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--targets", type=int, default=10)
    parser.add_argument("--max-runtime-seconds", type=int, default=1800)
    parser.add_argument("--allow-saturate", action="store_true")
    parser.add_argument("--keep-workdir", action="store_true")
    args = parser.parse_args()
    if not args.allow_saturate:
        parser.error("--allow-saturate is required because this test intentionally fills and drops a queue")
    if not (1 <= args.targets <= MAX_TARGETS):
        parser.error(f"--targets must be 1..{MAX_TARGETS}")
    if not (120 <= args.max_runtime_seconds <= MAX_RUNTIME_SECONDS):
        parser.error(f"--max-runtime-seconds must be 120..{MAX_RUNTIME_SECONDS}")
    if not args.vm_binary.is_file() or not args.vmagent_binary.is_file():
        parser.error("both pinned binaries must be existing regular files")

    started = time.monotonic()
    workdir = Path(tempfile.mkdtemp(prefix="homemonitor-vmagent-saturation-", dir="/var/tmp"))
    report_path = args.report.resolve()
    report_path.parent.mkdir(parents=True, exist_ok=True)
    vm = agent = None
    servers = []
    logs = {}
    final_report = {
        "probe": "vmagent-persistent-queue-saturation",
        "started_at_utc": datetime.now(timezone.utc).isoformat(),
        "source_commit": os.environ.get("GIT_COMMIT", "unknown"),
        "targets": args.targets,
        "series_per_target": SERIES_PER_TARGET,
        "aggregate_active_series": args.targets * SERIES_PER_TARGET,
        "aggregate_target_samples_per_second": args.targets * SERIES_PER_TARGET,
        "scrape_interval_seconds": 1,
        "requested_queue_limit_bytes": 64 * 1024**2,
        "max_runtime_seconds": args.max_runtime_seconds,
        "outcome": "failed",
        "workdir_retained": False,
    }
    try:
        limits = require_systemd_limits()
        final_report["systemd_limits"] = limits
        available = free_bytes(Path("/var/tmp"))
        final_report["free_bytes_before"] = available
        if available < MIN_FREE_BYTES:
            raise RuntimeError("less than 2 GiB free before starting the probe")
        vm_hash = sha256_file(args.vm_binary)
        agent_hash = sha256_file(args.vmagent_binary)
        if vm_hash != args.vm_sha256 or agent_hash != args.vmagent_sha256:
            raise RuntimeError("one or both upstream binary SHA-256 values do not match the pinned values")
        final_report["binaries"] = {
            "victoria_metrics": {"path_basename": args.vm_binary.name, "sha256": vm_hash},
            "vmagent": {"path_basename": args.vmagent_binary.name, "sha256": agent_hash},
        }
        final_report["versions"] = {
            "victoria_metrics": subprocess.run([str(args.vm_binary), "-version"], capture_output=True, text=True, timeout=10).stdout.strip(),
            "vmagent": subprocess.run([str(args.vmagent_binary), "-version"], capture_output=True, text=True, timeout=10).stdout.strip(),
        }

        source_ports = [choose_port() for _ in range(args.targets)]
        agent_port = choose_port()
        vm_port = choose_port()
        while len(set(source_ports + [agent_port, vm_port])) != args.targets + 2:
            source_ports = [choose_port() for _ in range(args.targets)]
            agent_port, vm_port = choose_port(), choose_port()
        state = FixtureState()
        for shard, port in enumerate(source_ports):
            server = ThreadingHTTPServer(("127.0.0.1", port), make_handler(state, f"{shard:02d}"))
            server.daemon_threads = True
            threading.Thread(target=server.serve_forever, daemon=True).start()
            servers.append(server)
        instances_by_shard = {f"{shard:02d}": f"127.0.0.1:{port}" for shard, port in enumerate(source_ports)}
        final_report["fixture"] = {
            "listen_address": "127.0.0.1", "target_ports": source_ports,
            "hash": sha256_file(Path(__file__)),
        }

        scrape_config = workdir / "vmagent-scrape.yml"
        scrape_config.write_text(
            "global:\n  scrape_interval: 1s\n  scrape_timeout: 2s\n"
            "scrape_configs:\n  - job_name: homemonitor-saturation\n"
            "    honor_labels: true\n    honor_timestamps: true\n    static_configs:\n"
            + "".join(
                f'      - targets: ["127.0.0.1:{port}"]\n        labels:\n          shard: "{shard:02d}"\n'
                for shard, port in enumerate(source_ports)
            ),
            encoding="utf-8",
        )
        final_report["scrape_config_sha256"] = sha256_file(scrape_config)
        final_report["scrape_config"] = scrape_config.read_text(encoding="utf-8")
        queue_dir = workdir / "queue"
        queue_path = queue_dir / "remote-write"
        vm_data = workdir / "vm-data"
        queue_dir.mkdir()
        agent_log = (workdir / "vmagent.log").open("wb")
        vm_log = (workdir / "victoriametrics.log").open("wb")
        logs = {"vmagent": agent_log, "victoria_metrics": vm_log}
        remote_url = f"http://127.0.0.1:{vm_port}/api/v1/write"
        agent = subprocess.Popen(
            [str(args.vmagent_binary), f"-promscrape.config={scrape_config}",
             f"-remoteWrite.tmpDataPath={queue_dir}", "-remoteWrite.maxDiskUsagePerURL=64MiB",
             f"-remoteWrite.url={remote_url}", f"-remoteWrite.queuePath={queue_path}",
             f"-httpListenAddr=127.0.0.1:{agent_port}",
             "-promscrape.maxScrapeSize=16MB"],
            stdout=agent_log, stderr=subprocess.STDOUT,
        )
        agent_metrics_url = f"http://127.0.0.1:{agent_port}/metrics"
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if agent.poll() is not None:
                raise RuntimeError("vmagent exited before metrics endpoint became ready")
            try:
                get_local(agent_metrics_url)
                break
            except Exception:
                time.sleep(0.25)
        else:
            raise RuntimeError("vmagent metrics endpoint did not become ready")

        before_metrics = metric_totals(get_local(agent_metrics_url).decode())
        final_report["counters_before"] = before_metrics
        saturation_started = time.monotonic()
        saturation_deadline = time.monotonic() + args.max_runtime_seconds
        last_disk_check = 0.0
        saturation_metrics = None
        while time.monotonic() < saturation_deadline:
            if agent.poll() is not None:
                raise RuntimeError("vmagent exited during the saturation phase")
            now = time.monotonic()
            if now - last_disk_check >= 5:
                check_free_space(workdir, final_report)
                last_disk_check = now
            current = metric_totals(get_local(agent_metrics_url).decode())
            dropped = current.get("vm_persistentqueue_bytes_dropped_total") or 0
            if dropped > (before_metrics.get("vm_persistentqueue_bytes_dropped_total") or 0):
                saturation_metrics = current
                break
            time.sleep(1)
        if saturation_metrics is None:
            raise TimeoutError("queue did not report dropped bytes before the saturation deadline")

        with state.lock:
            final_report["fixture_cycles_by_shard"] = {shard: list(times) for shard, times in state.cycles.items()}
            final_report["fixture_write_errors"] = state.errors
        final_report["counters_at_saturation"] = saturation_metrics
        final_report["queue_at_saturation"] = queue_disk_usage(queue_dir)
        if final_report["queue_at_saturation"]["logical_bytes"] > 600 * 1024**2:
            raise RuntimeError("persistent queue exceeded the 600 MiB saturation safety bound")
        final_report["saturation_elapsed_seconds"] = round(time.monotonic() - saturation_started, 3)
        for server in servers:
            server.shutdown()
            server.server_close()
        servers.clear()
        time.sleep(2)
        with state.lock:
            final_report["fixture_cycles_by_shard"] = {shard: list(times) for shard, times in state.cycles.items()}
            final_report["fixture_write_errors"] = state.errors
        stop_process(agent, timeout=30)
        agent = None

        vm = subprocess.Popen(
            [str(args.vm_binary), f"-storageDataPath={vm_data}", f"-httpListenAddr=127.0.0.1:{vm_port}",
             "-retentionPeriod=30d", "-search.latencyOffset=0s"],
            stdout=vm_log, stderr=subprocess.STDOUT,
        )
        vm_url = f"http://127.0.0.1:{vm_port}"
        ready_deadline = time.monotonic() + 60
        while time.monotonic() < ready_deadline:
            if vm.poll() is not None:
                raise RuntimeError("disposable VictoriaMetrics exited before becoming ready")
            try:
                get_local(vm_url + "/health")
                break
            except Exception:
                time.sleep(0.25)
        else:
            raise RuntimeError("disposable VictoriaMetrics did not become healthy")

        # Restart vmagent without scrape targets so that queue recovery cannot
        # add new samples or turn target shutdown into unrelated scrape errors.
        agent = subprocess.Popen(
            [str(args.vmagent_binary), f"-remoteWrite.tmpDataPath={queue_dir}",
             "-remoteWrite.maxDiskUsagePerURL=64MiB", f"-remoteWrite.url={remote_url}",
             f"-remoteWrite.queuePath={queue_path}", f"-httpListenAddr=127.0.0.1:{agent_port}"],
            stdout=agent_log, stderr=subprocess.STDOUT,
        )
        restart_deadline = time.monotonic() + 30
        while time.monotonic() < restart_deadline:
            if agent.poll() is not None:
                raise RuntimeError("vmagent exited during queue-recovery restart")
            try:
                get_local(agent_metrics_url)
                break
            except Exception:
                time.sleep(0.25)
        else:
            raise RuntimeError("restarted vmagent metrics endpoint did not become ready")
        final_report["vmagent_restarted_without_scrape_targets"] = True

        drain_deadline = time.monotonic() + min(600, args.max_runtime_seconds)
        stable = 0
        observed_pending = False
        drain_metrics = None
        while time.monotonic() < drain_deadline:
            if agent.poll() is not None or vm.poll() is not None:
                raise RuntimeError("vmagent or VictoriaMetrics exited during queue recovery")
            check_free_space(workdir, final_report)
            current = metric_totals(get_local(agent_metrics_url).decode())
            pending = current.get("vmagent_remotewrite_pending_data_bytes")
            if pending is None:
                raise RuntimeError("vmagent does not expose vmagent_remotewrite_pending_data_bytes")
            if pending > 0 or (current.get("vmagent_remotewrite_bytes_sent_total") or 0) > 0:
                observed_pending = True
            if pending <= 0.0:
                stable = stable + 1 if observed_pending else 0
                if stable >= 3:
                    drain_metrics = current
                    break
            else:
                stable = 0
            time.sleep(2)
        if drain_metrics is None:
            raise TimeoutError("persistent queue did not drain before recovery deadline")
        final_report["counters_after_drain"] = drain_metrics
        visibility_deadline = time.monotonic() + QUERY_VISIBILITY_SECONDS
        while time.monotonic() < visibility_deadline:
            check_free_space(workdir, final_report)
            time.sleep(min(2, visibility_deadline - time.monotonic()))

        match = '{__name__=~"hm_bench_(gauge|counter)_.*"}'
        query = urlencode({"match[]": match})
        export_url = f"{vm_url}/api/v1/export/native?{query}"
        opener = build_opener(ProxyHandler({}))
        request = Request(export_url, headers={"Accept": "application/x-ndjson"})
        with opener.open(request, timeout=900) as response:
            parity = verify_export(guarded_lines(response, workdir, final_report), final_report["fixture_cycles_by_shard"], args.targets, instances_by_shard)
        expected_samples = sum(map(len, final_report["fixture_cycles_by_shard"].values())) * SERIES_PER_TARGET
        final_report["raw_export_parity"] = parity
        final_report["sample_loss_fraction"] = parity["missing_samples"] / expected_samples if expected_samples else 0
        final_report["safely_retained_samples"] = parity["observed_samples"]
        final_report["equivalent_outage_seconds_at_160_samples_per_second"] = parity["observed_samples"] / 160
        final_report["queue_disk_after_drain"] = queue_disk_usage(queue_dir)
        final_report["storage_dir_bytes"] = sum(p.stat().st_size for p in vm_data.rglob("*") if p.is_file())
        final_report["fixture_write_errors"] = state.errors
        final_report["free_bytes_after"] = free_bytes(Path("/var/tmp"))
        final_report["runtime_seconds"] = round(time.monotonic() - started, 3)
        loss_bytes = (saturation_metrics.get("vm_persistentqueue_bytes_dropped_total") or 0) - (
            before_metrics.get("vm_persistentqueue_bytes_dropped_total") or 0
        )
        if loss_bytes <= 0 or parity["missing_samples"] <= 0:
            raise RuntimeError("saturation did not produce both a dropped-byte counter and an exact raw sample deficit")
        if final_report["fixture_write_errors"]:
            raise RuntimeError("fixture observed incomplete HTTP writes")
        if final_report["free_bytes_after"] < MIN_FREE_BYTES:
            raise RuntimeError("free space fell below the mandatory 2 GiB floor after the probe")
        scrape_failures = saturation_metrics.get("vm_promscrape_scrapes_failed_total")
        if scrape_failures is None or scrape_failures != 0:
            raise RuntimeError("vmagent reported failed scrapes during the saturation run")
        scrape_attempts = saturation_metrics.get("vm_promscrape_scrapes_total")
        if scrape_attempts is None or scrape_attempts <= 0:
            raise RuntimeError("vmagent did not report successful fixture scrapes")
        final_report["scrape_attempts_at_saturation"] = scrape_attempts
        final_report["outcome"] = "loss_observed_and_exactly_counted"
        final_report["counter_deltas"] = {
            name: None if saturation_metrics.get(name) is None or before_metrics.get(name) is None
            else saturation_metrics[name] - before_metrics[name]
            for name in COUNTERS_TO_RECORD
        }
    except Exception as exc:
        final_report["error"] = f"{type(exc).__name__}: {exc}"
        final_report["runtime_seconds"] = round(time.monotonic() - started, 3)
        final_report["free_bytes_at_exit"] = free_bytes(Path("/var/tmp"))
        final_report["workdir"] = str(workdir)
        final_report["workdir_retained"] = True
        raise
    finally:
        for server in servers:
            server.shutdown()
            server.server_close()
        stop_process(agent)
        stop_process(vm)
        for log in logs.values():
            log.close()
        try:
            cg_rel = next(line.split("::", 1)[1] for line in Path("/proc/self/cgroup").read_text(encoding="ascii").splitlines() if "::" in line)
            cg = Path("/sys/fs/cgroup") / cg_rel.lstrip("/")
            final_report["systemd_resource_usage"] = {
                "memory_peak_bytes": int((cg / "memory.peak").read_text(encoding="ascii").strip()),
                "cpu_usage_usec": int(next(
                    line.split()[1] for line in (cg / "cpu.stat").read_text(encoding="ascii").splitlines()
                    if line.startswith("usage_usec ")
                )),
            }
        except (OSError, StopIteration, ValueError):
            final_report["systemd_resource_usage"] = None
        if final_report.get("outcome") != "failed" and not args.keep_workdir:
            shutil.rmtree(workdir, ignore_errors=True)
        elif workdir.exists():
            final_report["workdir"] = str(workdir)
            final_report["workdir_retained"] = True
        final_report["completed_at_utc"] = datetime.now(timezone.utc).isoformat()
        report_path.write_text(json.dumps(final_report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps({key: final_report.get(key) for key in (
        "outcome", "targets", "series_per_target", "fixture_cycles_by_shard",
        "counters_at_saturation", "raw_export_parity", "sample_loss_fraction",
        "runtime_seconds", "free_bytes_before", "free_bytes_after", "error", "workdir_retained",
    )}, sort_keys=True))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        raise SystemExit(str(exc))
