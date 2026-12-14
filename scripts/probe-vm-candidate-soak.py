#!/usr/bin/env python3
"""Compare one HomeMonitor A/B/C ingest path under a bounded long soak.

Each run builds the checked-out HomeMonitor API and synthetic fixture, loads a
365-day synthetic history into a disposable VictoriaMetrics instance, enables
the query cache after backfill, and then runs one candidate for a 5-minute
warmup plus a 30-minute measurement window. Run candidates sequentially in
separate systemd units with the same limits and pinned binaries.
"""

import argparse
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


MIN_FREE_BYTES = 2 * 1024**3
DEVICES = 24
GAUGES = 200
COUNTERS = 200
SERIES_PER_DEVICE = GAUGES + COUNTERS
ACTIVE_SERIES = DEVICES * SERIES_PER_DEVICE
HISTORY_DAYS = 365
DAY_SAMPLES = 1440
IMPORT_BATCH_SAMPLES = 20_000
MAX_RESPONSE_BYTES = 128 << 20
PINNED_VM_SHA256 = "5018ff8b29c76a9cb798ddee9d0e7f191679c2b41498973039252a10381e2737"
PINNED_VM_VERSION = "v1.158.0"
PINNED_VM_AGENT_SHA256 = "7a15283953b33bcfa80a60c0bf991bdcc4c2d49a75aad6c7609e26b00f1762a9"
PINNED_VM_AGENT_VERSION = "v1.158.0"
QUERY_TARGETS = {
    "main": (0.5, 289),
    "day": (0.2, 289),
    "year": (0.3, 365),
}
QUERY_SCOPE = {
    "series_per_request": 1,
    "metric": "hm_bench_gauge_000",
    "device": "synthetic-01",
    "full_dashboard": False,
}


def load_script(name: str, filename: str):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"cannot load shared probe helper: {filename}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


parity = load_script("candidate_parity", "parity-victoriametrics.py")
history = load_script("candidate_history", "probe-vm-history-query.py")


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def local_request(url: str, data: bytes | None = None, content_type: str | None = None,
                  timeout: float = 10, limit: int = MAX_RESPONSE_BYTES) -> bytes:
    headers = {"Content-Type": content_type} if content_type else {}
    try:
        with build_opener(ProxyHandler({}), NoRedirect()).open(
            Request(url, data=data, headers=headers), timeout=timeout
        ) as response:
            body = response.read(limit + 1)
    except HTTPError as exc:
        detail = exc.read(2048).decode("utf-8", errors="replace")
        raise RuntimeError(f"loopback endpoint returned HTTP {exc.code}: {detail}") from exc
    if len(body) > limit:
        raise RuntimeError("loopback response exceeded its configured size limit")
    return body


def free_bytes(path: Path) -> int:
    return shutil.disk_usage(path).free


def ensure_disk_reserve(path: Path) -> int:
    available = free_bytes(path)
    if available < MIN_FREE_BYTES:
        raise RuntimeError("the benchmark would leave less than the mandatory 2 GiB free")
    return available


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def systemd_timespan_usec(value: str) -> int | None:
    if not value.strip() or value.strip() == "infinity":
        return None
    result = subprocess.run(["systemd-analyze", "timespan", value.strip()], capture_output=True,
                            text=True, timeout=10, check=False, env={**os.environ, "LC_ALL": "C"})
    if result.returncode != 0:
        return None
    match = re.search(r"^\s*us:\s*(\d+)\s*$", result.stdout, re.MULTILINE)
    return int(match.group(1)) if match else None


def require_cgroup_limits() -> tuple[Path, dict]:
    raw = Path("/proc/self/cgroup").read_text(encoding="ascii")
    group = next((line.split("::", 1)[1] for line in raw.splitlines() if "::" in line), None)
    if group is None:
        raise RuntimeError("candidate soaks require cgroup v2 systemd supervision")
    cgroup = Path("/sys/fs/cgroup") / group.lstrip("/")
    memory_max = (cgroup / "memory.max").read_text(encoding="ascii").strip()
    cpu_max = (cgroup / "cpu.max").read_text(encoding="ascii").split()
    tasks_max = (cgroup / "pids.max").read_text(encoding="ascii").strip()
    if memory_max == "max" or len(cpu_max) != 2 or cpu_max[0] == "max" or tasks_max == "max":
        raise RuntimeError("systemd must set finite memory, CPU, and task limits")
    memory_bytes = int(memory_max)
    quota, period = map(int, cpu_max)
    task_count = int(tasks_max)
    if memory_bytes > 512 * 1024**2 or quota * 2 > period or task_count > 64:
        raise RuntimeError("candidate soaks require MemoryMax<=512MiB, CPUQuota<=50%, and TasksMax<=64")
    unit = cgroup.name
    if not unit.endswith(".service"):
        raise RuntimeError("candidate soaks must run in a systemd service unit")
    runtime = subprocess.run(["systemctl", "show", unit, "--property=RuntimeMaxUSec", "--value"],
                             capture_output=True, text=True, timeout=10, check=False)
    runtime_usec = systemd_timespan_usec(runtime.stdout) if runtime.returncode == 0 else None
    if runtime_usec is None or runtime_usec <= 0 or runtime_usec > 100 * 60 * 1_000_000:
        raise RuntimeError("candidate soak systemd service must have RuntimeMaxSec<=100 minutes")
    return cgroup, {
        "memory_max_bytes": memory_bytes, "cpu_quota_us": quota,
        "cpu_period_us": period, "tasks_max": task_count,
        "runtime_max_usec": runtime_usec,
    }


def cgroup_usage(cgroup: Path) -> dict:
    cpu = {}
    for line in (cgroup / "cpu.stat").read_text(encoding="ascii").splitlines():
        fields = line.split()
        if len(fields) == 2:
            cpu[fields[0]] = int(fields[1])
    io = {}
    io_path = cgroup / "io.stat"
    if io_path.exists():
        for line in io_path.read_text(encoding="ascii").splitlines():
            fields = line.split()
            if fields:
                io[fields[0]] = {
                    key: int(value) for item in fields[1:]
                    for key, value in (item.split("=", 1),) if key in {"rbytes", "wbytes", "rios", "wios"}
                }
    return {
        "cpu_usage_usec": cpu.get("usage_usec", 0),
        "memory_current_bytes": int((cgroup / "memory.current").read_text().strip()),
        "memory_peak_bytes": int((cgroup / "memory.peak").read_text().strip()),
        "io_stat": io,
    }


def reset_memory_peak(cgroup: Path) -> bool:
    """Reset the unit's peak counter so backfill memory is excluded."""
    try:
        (cgroup / "memory.peak").write_text("0", encoding="ascii")
        return True
    except OSError:
        return False


def create_candidate_history(start_day: int, end_day: int, end_seconds: int):
    """Yield 365 daily points and one full minute-sampled day for 9,600 series."""
    lines: list[bytes] = []
    for day in range(start_day - 1, end_day - 1):
        timestamp = day * 86400 + 12 * 3600
        day_index = day - start_day + 1
        for device_index in range(1, DEVICES + 1):
            device = f"synthetic-{device_index:02d}"
            for metric_index in range(GAUGES):
                labels = (f'collector="http_json",device="{device}",'
                          'homemonitor_kind="gauge",homemonitor_unit="ratio"')
                value = (metric_index + day_index) % 101
                lines.append(f"hm_bench_gauge_{metric_index:03d}{{{labels}}} {value} {timestamp * 1000}\n".encode())
            for metric_index in range(COUNTERS):
                labels = (f'collector="http_json",device="{device}",'
                          'homemonitor_kind="counter",homemonitor_unit="items"')
                value = device_index * 100_000 + metric_index * 100 + day_index * DAY_SAMPLES
                lines.append(f"hm_bench_counter_{metric_index:03d}_total{{{labels}}} {value} {timestamp * 1000}\n".encode())
            if len(lines) >= IMPORT_BATCH_SAMPLES:
                yield b"".join(lines)
                lines.clear()
    latest_midnight = (end_day - 1) * 86400
    for minute in range(DAY_SAMPLES):
        timestamp = latest_midnight + minute * 60
        if timestamp > end_seconds:
            break
        for device_index in range(1, DEVICES + 1):
            device = f"synthetic-{device_index:02d}"
            for metric_index in range(GAUGES):
                labels = (f'collector="http_json",device="{device}",'
                          'homemonitor_kind="gauge",homemonitor_unit="ratio"')
                value = (metric_index + minute) % 101
                lines.append(f"hm_bench_gauge_{metric_index:03d}{{{labels}}} {value} {timestamp * 1000}\n".encode())
            for metric_index in range(COUNTERS):
                labels = (f'collector="http_json",device="{device}",'
                          'homemonitor_kind="counter",homemonitor_unit="items"')
                value = device_index * 100_000 + metric_index * 100 + HISTORY_DAYS * DAY_SAMPLES + minute
                lines.append(f"hm_bench_counter_{metric_index:03d}_total{{{labels}}} {value} {timestamp * 1000}\n".encode())
            if len(lines) >= IMPORT_BATCH_SAMPLES:
                yield b"".join(lines)
                lines.clear()
    if lines:
        yield b"".join(lines)


def export_profile(start_day: int, end_day: int) -> dict:
    end = datetime.fromtimestamp(end_day * 86400, timezone.utc)
    day_start = datetime.fromtimestamp((end_day - 1) * 86400, timezone.utc)
    year_start = datetime.fromtimestamp(start_day * 86400, timezone.utc)
    return {
        "main": (day_start, end, 500, 289),
        "day": (day_start, end, 1441, 289),
        "year": (year_start, end, 366, 365),
    }


def validate_api_response(body: bytes, profile: str, minimum_points: int) -> dict:
    data = json.loads(body)
    rows = data.get("data", {}).get("result")
    if data.get("status") != "success" or not isinstance(rows, list) or len(rows) != 1:
        raise ValueError(f"{profile} graph returned no complete series")
    row = rows[0]
    if row.get("metric") != {
        "collector": "http_json", "device": "synthetic-01",
        "homemonitor_kind": "gauge", "homemonitor_unit": "ratio",
    }:
        raise ValueError(f"{profile} graph returned an unexpected series identity")
    counts = {}
    for statistic in ("min", "avg", "max"):
        points = row.get(statistic)
        if not isinstance(points, list) or len(points) < minimum_points:
            raise ValueError(f"{profile} graph {statistic} has fewer than {minimum_points} points")
        non_null = 0
        for point in points:
            if not isinstance(point, list) or len(point) != 2 or point[1] is None:
                continue
            value = float(point[1])
            if not math.isfinite(value) or value < 0 or value > 100:
                raise ValueError(f"{profile} graph {statistic} has an invalid synthetic gauge value")
            non_null += 1
        if non_null < minimum_points:
            raise ValueError(f"{profile} graph {statistic} has incomplete non-null coverage")
        counts[statistic] = non_null
    return {"series": 1, "non_null_points_by_stat": counts, "response_bytes": len(body)}


def query_parameters(profile: str, ranges: dict) -> str:
    start, end, width, _ = ranges[profile]
    return urlencode({
        "metric": "hm_bench_gauge_000", "device": "synthetic-01",
        "from": start.isoformat().replace("+00:00", "Z"),
        "to": end.isoformat().replace("+00:00", "Z"),
        "width": str(width), "kind": "gauge",
    })


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, math.ceil(len(ordered) * p) - 1)]


def summarize_queries(records: list[dict], repetitions: int) -> dict:
    result = {}
    for name in QUERY_TARGETS:
        samples = [row["duration_seconds"] for row in records if row["profile"] == name]
        if len(samples) != repetitions:
            raise ValueError(f"{name} graph completed {len(samples)} requests; expected {repetitions}")
        target, minimum_points = QUERY_TARGETS[name]
        result[name] = {
            "requests": len(samples), "p50_seconds": percentile(samples, 0.50),
            "p95_seconds": percentile(samples, 0.95), "max_seconds": max(samples),
            "p95_target_seconds": target, "p95_pass": percentile(samples, 0.95) <= target,
            "minimum_points": minimum_points,
            "validated_responses": sum(1 for row in records if row["profile"] == name),
        }
    return result


def is_full_profile(warmup_cycles: int, measure_cycles: int, repetitions: int) -> bool:
    return warmup_cycles == 5 and measure_cycles == 30 and repetitions == 30


def parse_fixture_events(log_path: Path) -> list[int]:
    events = []
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        if "fixture request path=/metrics " not in line or "sample_timestamp_ms=" not in line:
            continue
        suffix = line.split("sample_timestamp_ms=", 1)[1]
        fields = dict(item.split("=", 1) for item in suffix.split() if "=" in item)
        timestamp = int(suffix.split(None, 1)[0])
        if int(fields.get("samples", "0")) != ACTIVE_SERIES or int(fields.get("burst_samples", "0")) != 1:
            raise ValueError("synthetic scrape did not contain exactly 9,600 current samples")
        events.append(timestamp)
    if len(events) != len(set(events)):
        raise ValueError("synthetic fixture generated duplicate scrape timestamps")
    return events


def parse_prometheus_metrics(text: str, requested: tuple[str, ...]) -> dict[str, float | None]:
    values: dict[str, float | None] = {name: None for name in requested}
    pattern = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s+([-+0-9.eE]+)(?:\s+\d+)?$")
    for line in text.splitlines():
        match = pattern.match(line)
        if not match or match.group(1) not in values:
            continue
        name, raw = match.groups()
        value = float(raw)
        values[name] = (values[name] or 0.0) + value
    return values


def wait_ready(url: str, process: subprocess.Popen, path: str, timeout: int = 20,
               response_limit: int = 1024):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"{path} exited before readiness with status {process.returncode}")
        try:
            local_request(url + path, limit=response_limit)
            return
        except Exception:
            time.sleep(0.25)
    raise TimeoutError(f"loopback endpoint did not become ready: {path}")


def stop(process: subprocess.Popen | None):
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def reserve_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def build_binary(go: str, repo: Path, destination: Path, package: str) -> dict:
    env = os.environ.copy()
    env.setdefault("HOME", str(Path.home()))
    build = subprocess.run([go, "build", "-p", "2", "-o", str(destination), package], cwd=repo,
                          env=env, capture_output=True, text=True, timeout=180, check=False)
    if build.returncode:
        detail = (build.stderr or build.stdout).strip().splitlines()[-8:]
        raise RuntimeError("benchmark binary build failed: " + "\n".join(detail))
    info = subprocess.run([go, "version", "-m", str(destination)], capture_output=True,
                          text=True, timeout=15, check=True).stdout.strip()
    return {"sha256": sha256_file(destination), "build_metadata": info}


def write_scrape_config(repo: Path, path: Path, fixture_port: int):
    source = (repo / "configs" / "benchmark" / "victoriametrics-scrape.yml").read_text(encoding="utf-8")
    if source.count("127.0.0.1:19090") != 1:
        raise ValueError("checked-in native scrape config has an unexpected synthetic target")
    path.write_text(source.replace("127.0.0.1:19090", f"127.0.0.1:{fixture_port}"), encoding="utf-8")


def verify_candidate_series(vm_url: str, start_seconds: int, end_seconds: int) -> dict:
    params = urlencode({"match[]": '{__name__=~"hm_bench_.*"}',
                        "start": str(start_seconds), "end": str(end_seconds)})
    result = json.loads(local_request(vm_url + "/api/v1/series?" + params))
    rows = result.get("data") if result.get("status") == "success" else None
    if not isinstance(rows, list):
        raise ValueError("VictoriaMetrics returned an invalid candidate series inventory")
    identities = {(row.get("device"), row.get("__name__")) for row in rows if isinstance(row, dict)}
    expected = {(f"synthetic-{device:02d}", f"hm_bench_gauge_{index:03d}")
                for device in range(1, DEVICES + 1) for index in range(GAUGES)}
    expected |= {(f"synthetic-{device:02d}", f"hm_bench_counter_{index:03d}_total")
                 for device in range(1, DEVICES + 1) for index in range(COUNTERS)}
    if identities != expected:
        raise ValueError(f"VictoriaMetrics candidate series mismatch: {len(identities)} observed, {len(expected)} expected")
    return {"series": len(identities), "devices": DEVICES, "series_per_device": SERIES_PER_DEVICE}


def start_vm(binary: Path, data: Path, port: int, log, *, scrape_config: Path | None = None,
             importing: bool = False) -> subprocess.Popen:
    args = [str(binary), f"-storageDataPath={data}", f"-httpListenAddr=127.0.0.1:{port}",
            "-retentionPeriod=2y", "-memory.allowedPercent=10", "-search.maxMemoryPerQuery=64MiB",
            "-search.maxResponseSeries=200", "-search.maxPointsPerTimeseries=1500",
            "-search.maxConcurrentRequests=4", "-search.latencyOffset=30s"]
    if importing:
        args.append("-search.disableCache")
    else:
        args.append("-search.resetRollupResultCacheOnStartup")
    if scrape_config is not None:
        args.append(f"-promscrape.config={scrape_config}")
    return subprocess.Popen(args, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)


def run(args) -> dict:
    repo = Path(args.repo_root).resolve(strict=True)
    root = Path(args.temp_root).resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    cgroup, cgroup_limits = require_cgroup_limits()
    disk_before = ensure_disk_reserve(root)
    vm_binary = Path(args.vm_binary).resolve(strict=True)
    vmagent_binary = Path(args.vmagent_binary).resolve(strict=True) if args.vmagent_binary else None
    if sha256_file(vm_binary) != PINNED_VM_SHA256:
        raise ValueError("candidate soak requires the pinned VictoriaMetrics v1.158.0 binary")
    if args.candidate == "B" and (vmagent_binary is None or sha256_file(vmagent_binary) != PINNED_VM_AGENT_SHA256):
        raise ValueError("candidate B requires the pinned vmagent v1.158.0 binary")
    cycles = args.warmup_cycles + args.measure_cycles + 1
    if cycles < 2 or cycles > 76:
        raise ValueError("warmup and measurement must total between 1 and 75 one-minute intervals")
    repetitions = args.repetitions_per_profile
    candidate_start_at = None
    api = vm = vmagent = fixture = queue = None
    processes = []
    report_path = Path(args.output).resolve() if args.output else None
    if report_path:
        report_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=f"hm-candidate-{args.candidate.lower()}-", dir=root) as temporary:
        work = Path(temporary)
        os.chmod(work, 0o700)
        vm_data, queue_data, vmagent_data = work / "vm-data", work / "queue-data", work / "vmagent-data"
        for directory in (vm_data, queue_data, vmagent_data):
            directory.mkdir(mode=0o700)
        vm_port, api_port, fixture_port, agent_port = (reserve_port() for _ in range(4))
        vm_url = f"http://127.0.0.1:{vm_port}"
        api_url = f"http://127.0.0.1:{api_port}"
        fixture_url = f"http://127.0.0.1:{fixture_port}"
        fixture_config = work / "scrape.yml"
        write_scrape_config(repo, fixture_config, fixture_port)
        log_file = (work / "services.log").open("wb")
        api_log = (work / "api.log").open("wb")
        fixture_log = (work / "fixture.log").open("wb")
        queue_log = (work / "queue.log").open("wb")
        go = history.find_go_binary()
        fixture_binary = work / "homemonitor-benchmark-fixture"
        api_binary = work / "homemonitor"
        fixture_build = build_binary(go, repo, fixture_binary, "./cmd/homemonitor-benchmark-fixture")
        api_build = build_binary(go, repo, api_binary, "./cmd/homemonitor")
        fixture_sha = sha256_file(fixture_binary)
        vm_version = subprocess.run([str(vm_binary), "-version"], capture_output=True, text=True,
                                    timeout=15, check=True).stdout.strip()
        vmagent_version = None
        if vmagent_binary:
            vmagent_version = subprocess.run([str(vmagent_binary), "-version"], capture_output=True, text=True,
                                             timeout=15, check=True).stdout.strip()
        if PINNED_VM_VERSION not in vm_version or (vmagent_version and PINNED_VM_AGENT_VERSION not in vmagent_version):
            raise ValueError("VictoriaMetrics component version metadata does not match the pinned release")
        try:
            vm = start_vm(vm_binary, vm_data, vm_port, log_file, importing=True)
            processes.append(vm)
            wait_ready(vm_url, vm, "/health")
            end_day = int(time.time()) // 86400
            end_seconds = end_day * 86400
            start_day = end_day - HISTORY_DAYS
            sample_count = 0
            import_batches = 0
            for payload in create_candidate_history(start_day, end_day, end_seconds):
                ensure_disk_reserve(root)
                local_request(vm_url + "/api/v1/import/prometheus", payload,
                              "text/plain; version=0.0.4", timeout=30, limit=4096)
                sample_count += payload.count(b"\n")
                import_batches += 1
                if import_batches % 100 == 0:
                    print(f"candidate history batches={import_batches} samples={sample_count}", file=sys.stderr, flush=True)
            expected_history = ACTIVE_SERIES * (HISTORY_DAYS + DAY_SAMPLES)
            if sample_count != expected_history:
                raise ValueError(f"history generated {sample_count} samples; expected {expected_history}")
            payload = b""
            stop(vm)
            log_file.flush()
            if args.candidate in {"B", "C"}:
                fixture = subprocess.Popen([
                    str(fixture_binary), "serve", f"--listen=127.0.0.1:{fixture_port}",
                    f"--devices={DEVICES}", f"--gauges={GAUGES}", f"--counters={COUNTERS}",
                    "--interval=60s",
                ], cwd=repo, stdout=fixture_log, stderr=subprocess.STDOUT, start_new_session=True)
                processes.append(fixture)
                wait_ready(fixture_url, fixture, "/healthz")
            vm = start_vm(vm_binary, vm_data, vm_port, log_file,
                          scrape_config=fixture_config if args.candidate == "C" else None)
            processes.append(vm)
            wait_ready(vm_url, vm, "/health")
            series_summary = verify_candidate_series(vm_url, end_seconds - 86400, end_seconds)
            if series_summary["series"] != ACTIVE_SERIES:
                raise ValueError("preload did not produce exactly 9,600 active time series")

            api_env = {"PATH": os.environ.get("PATH", "/usr/local/go/bin:/usr/bin:/bin"),
                       "LANG": "C.UTF-8", "HOMEMONITOR_PROCESS_MODE": "api",
                       "HOMEMONITOR_LISTEN_ADDR": f"127.0.0.1:{api_port}",
                       "HOMEMONITOR_VICTORIA_URL": vm_url,
                       "HOMEMONITOR_WEB_DIR": str(repo / "web" / "dist")}
            api = subprocess.Popen([str(api_binary)], cwd=repo, env=api_env,
                                   stdout=api_log, stderr=subprocess.STDOUT, start_new_session=True)
            processes.append(api)
            wait_ready(api_url, api, "/healthz")
            if args.candidate == "B":
                remote_write_args = [
                    str(vmagent_binary), f"-httpListenAddr=127.0.0.1:{agent_port}",
                    f"-promscrape.config={fixture_config}", f"-remoteWrite.url={vm_url}/api/v1/write",
                    f"-remoteWrite.tmpDataPath={vmagent_data}", "-remoteWrite.maxDiskUsagePerURL=64MiB",
                    "-memory.allowedPercent=5",
                ]
                vmagent = subprocess.Popen(remote_write_args, stdout=log_file, stderr=subprocess.STDOUT,
                                           start_new_session=True)
                processes.append(vmagent)
                wait_ready(f"http://127.0.0.1:{agent_port}", vmagent, "/metrics",
                           response_limit=16 << 20)
            if args.candidate == "A":
                candidate_start_at = time.monotonic()
                run_seconds = (cycles - 1) * 60 + 30
                queue = subprocess.Popen([
                    str(fixture_binary), "queue", "--data-dir", str(queue_data), "--vm-url", vm_url,
                    "--devices", str(DEVICES), "--gauges", str(GAUGES), "--counters", str(COUNTERS),
                    "--interval", "60s", "--collection-timeout", "30s", "--drain-timeout", "30s",
                    "--run-for", f"{run_seconds}s",
                ], cwd=repo, stdout=queue_log, stderr=subprocess.STDOUT, start_new_session=True)
                processes.append(queue)
            else:
                # Anchor the cycle schedule to the first actual fixture scrape,
                # since vmagent and native scraping may wait up to one interval
                # after their process becomes ready before the first scrape.
                first_scrape_deadline = time.monotonic() + 120
                while time.monotonic() < first_scrape_deadline:
                    active_events = parse_fixture_events(work / "fixture.log")
                    if active_events:
                        break
                    for process in (vm, vmagent, fixture):
                        if process is not None and process.poll() is not None:
                            raise RuntimeError("candidate component exited before the first synthetic scrape")
                    ensure_disk_reserve(root)
                    time.sleep(0.2)
                else:
                    raise TimeoutError("candidate did not complete its first synthetic scrape within 120 seconds")
                candidate_start_at = time.monotonic()

            measure_start = candidate_start_at + args.warmup_cycles * 60
            measure_end = measure_start + args.measure_cycles * 60
            query_ranges = export_profile(start_day, end_day)
            query_records: list[dict] = []
            query_log_path = report_path.with_suffix(report_path.suffix + ".queries.jsonl") if report_path else None
            query_handle = query_log_path.open("w", encoding="utf-8") if query_log_path else None
            number_of_queries = repetitions * len(QUERY_TARGETS)
            query_due = [measure_start + (index + 1) * (measure_end - measure_start) / (number_of_queries + 1)
                         for index in range(number_of_queries)]
            deadline = candidate_start_at + (cycles - 1) * 60 + 120
            expected_events = cycles
            latest_events: list[int] = []
            resource_samples = []
            resource_path = report_path.with_suffix(report_path.suffix + ".resources.jsonl") if report_path else None
            resource_handle = resource_path.open("w", encoding="utf-8") if resource_path else None
            next_resource_at = time.monotonic()
            measurement_baseline = None
            measurement_cutoff = None
            peak_reset = False
            completed = False
            try:
                while time.monotonic() < deadline:
                    now = time.monotonic()
                    if args.candidate == "A":
                        if queue.poll() is not None:
                            completed = True
                            break
                    else:
                        latest_events = parse_fixture_events(work / "fixture.log")
                        if len(latest_events) >= expected_events:
                            completed = True
                    if now >= measure_start and measurement_baseline is None:
                        peak_reset = reset_memory_peak(cgroup)
                        measurement_baseline = {**cgroup_usage(cgroup), "monotonic": now}
                    if measure_start <= now <= measure_end:
                        while len(query_records) < len(query_due) and now >= query_due[len(query_records)]:
                            index = len(query_records)
                            profile_name = tuple(QUERY_TARGETS)[index % len(QUERY_TARGETS)]
                            url = api_url + "/api/v1/metrics?" + query_parameters(profile_name, query_ranges)
                            started = time.perf_counter()
                            body = local_request(url, timeout=30, limit=8 << 20)
                            duration = time.perf_counter() - started
                            validation = validate_api_response(body, profile_name, QUERY_TARGETS[profile_name][1])
                            record = {
                                "profile": profile_name, "utc": datetime.now(timezone.utc).isoformat(),
                                "duration_seconds": duration, "validation": validation,
                            }
                            query_records.append(record)
                            if query_handle:
                                query_handle.write(json.dumps(record, sort_keys=True) + "\n")
                                query_handle.flush()
                    if now >= next_resource_at:
                        usage = {"elapsed_seconds": now - candidate_start_at, **cgroup_usage(cgroup),
                                 "free_bytes": ensure_disk_reserve(root)}
                        resource_samples.append(usage)
                        if resource_handle:
                            resource_handle.write(json.dumps(usage, sort_keys=True) + "\n")
                            resource_handle.flush()
                        next_resource_at = now + 5
                    if now >= measure_end and measurement_cutoff is None:
                        measurement_cutoff = {**cgroup_usage(cgroup), "monotonic": now}
                    if completed and now >= measure_end:
                        break
                    time.sleep(0.2)
            finally:
                if query_handle:
                    query_handle.close()
                if resource_handle:
                    resource_handle.close()
            if not completed:
                raise TimeoutError("candidate did not complete the expected collection window")
            if measurement_baseline is None or measurement_cutoff is None or not peak_reset:
                raise RuntimeError("could not start a clean measured cgroup memory peak window")
            if args.candidate == "A":
                if queue.returncode != 0:
                    raise RuntimeError("HomeMonitor A queue runner failed")
                lines = [line for line in queue_log_path(queue_log).read_text(encoding="utf-8").splitlines()]
                report_rows = [json.loads(line) for line in lines if line.lstrip().startswith("{")]
                queue_report = next((row for row in reversed(report_rows) if "samples_collected" in row), None)
                if queue_report is None:
                    raise ValueError("HomeMonitor A queue runner produced no final report")
                if (queue_report.get("samples_collected") != ACTIVE_SERIES * cycles
                        or queue_report.get("collection_calls") != DEVICES * cycles
                        or queue_report.get("stop_reason") != "duration_elapsed"):
                    raise ValueError("HomeMonitor A did not collect every expected profile cycle")
                if any(value != cycles for value in queue_report.get("collection_calls_by_device", {}).values()):
                    raise ValueError("HomeMonitor A missed a synthetic device collection")
                queue_status = queue_report.get("queue", {})
                scheduler_status = queue_report.get("scheduler_status", {})
                if (queue_status.get("dropped_batches") != 0 or queue_status.get("pending_batches") != 0
                        or queue_status.get("uncertain") or queue_status.get("last_delivery_error")
                        or any(row.get("missed_runs", 0) != 0 or row.get("queue_saturated", 0) != 0
                               for row in scheduler_status.values())):
                    raise ValueError("HomeMonitor A queue dropped data or failed to drain")
                input_report = queue_report
            else:
                if len(latest_events) != cycles:
                    raise ValueError(f"candidate {args.candidate} emitted {len(latest_events)} scrapes; expected {cycles}")
                input_report = parity_native_report(latest_events)
            if len(query_records) != number_of_queries:
                raise ValueError(f"query profile completed {len(query_records)} requests; expected {number_of_queries}")
            query_summary = summarize_queries(query_records, repetitions)
            for _ in range(31):
                ensure_disk_reserve(root)
                time.sleep(1)
            observed = [datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
                        for value in input_report["first_collection_times_utc"].values()]
            observed.extend(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
                            for value in input_report["last_collection_times_utc"].values())
            raw = local_request(vm_url + "/api/v1/export?" + urlencode({
                "match[]": '{__name__=~"hm_bench_.*"}',
                "start": f"{min(observed) - 1:.3f}", "end": f"{max(observed) + 1:.3f}",
            }), timeout=60)
            raw_summary = parity.parse_and_verify_export(raw, input_report)
            if args.candidate == "B":
                component_metrics = parse_prometheus_metrics(
                    local_request(f"http://127.0.0.1:{agent_port}/metrics").decode("utf-8", errors="replace"),
                    ("vmagent_remotewrite_samples_dropped_total", "vmagent_remotewrite_packets_dropped_total",
                     "vmagent_remotewrite_push_failures_total", "vm_promscrape_scrapes_total",
                     "vmagent_remotewrite_pending_data_bytes", "vmagent_remotewrite_bytes_sent_total",
                     "vm_promscrape_scrapes_failed_total", "vm_promscrape_scraped_samples_sum"),
                )
            elif args.candidate == "C":
                component_metrics = parse_prometheus_metrics(
                    local_request(vm_url + "/metrics").decode("utf-8", errors="replace"),
                    ("vm_promscrape_scrapes_total", "vm_promscrape_scrapes_failed_total",
                     "vm_promscrape_scraped_samples_sum"),
                )
            else:
                component_metrics = {
                    "queue_dropped_batches": float(queue_status["dropped_batches"]),
                    "queue_pending_batches": float(queue_status["pending_batches"]),
                    "scheduler_missed_runs": float(sum(row.get("missed_runs", 0)
                                                        for row in scheduler_status.values())),
                }
            stats = measurement_cutoff
            measured_seconds = measurement_cutoff["monotonic"] - measurement_baseline["monotonic"]
            cpu_delta_usec = measurement_cutoff["cpu_usage_usec"] - measurement_baseline["cpu_usage_usec"]
            cpu_percent = (cpu_delta_usec / (measured_seconds * 1_000_000)) * 100
            vm_storage = history.victoria_storage_stats(vm_url, vm_data)
            free_after = ensure_disk_reserve(root)
            full_profile = is_full_profile(args.warmup_cycles, args.measure_cycles, repetitions)
            ingest_health_pass = all(value == 0 for key, value in component_metrics.items()
                                     if "dropped" in key or "failed" in key or "push_failures" in key
                                     or "missed_runs" in key or "pending_batches" in key
                                     or "pending_data_bytes" in key)
            ingest_health_verified = all(value is not None for key, value in component_metrics.items()
                                         if "dropped" in key or "failed" in key or "push_failures" in key
                                         or "missed_runs" in key or "scraped_samples_sum" in key)
            for metric, value in component_metrics.items():
                if "scrapes_total" in metric and value != cycles:
                    ingest_health_pass = False
                if "scraped_samples_sum" in metric and value != ACTIVE_SERIES * cycles:
                    ingest_health_pass = False
                if "bytes_sent_total" in metric and not (value and value > 0):
                    ingest_health_pass = False
            measured_pass = (full_profile and all(item["p95_pass"] for item in query_summary.values())
                             and cpu_percent <= 5 and stats["memory_peak_bytes"] <= cgroup_limits["memory_max_bytes"]
                             and ingest_health_pass and ingest_health_verified)
            report = {
                "status": "pass" if measured_pass else "partial",
                "scope": "full_long_comparison_round" if full_profile else "short_harness_smoke",
                "candidate": args.candidate,
                "role": "performance_reference" if args.candidate == "C" else "architecture_candidate",
                "profile": {"devices": DEVICES, "active_series": ACTIVE_SERIES,
                            "gauges_per_device": GAUGES, "counters_per_device": COUNTERS,
                            "input_interval_seconds": 60, "samples_per_cycle": ACTIVE_SERIES,
                            "collection_cycles": cycles, "warmup_cycles": args.warmup_cycles,
                            "warmup_seconds": args.warmup_cycles * 60,
                            "measured_cycles": args.measure_cycles, "measure_seconds": args.measure_cycles * 60,
                            "historical_samples": sample_count, "historical_days": HISTORY_DAYS},
                "parity": raw_summary,
                "queries": query_summary,
                "query_scope": QUERY_SCOPE,
                "ingest_health": {"metrics": component_metrics, "pass": ingest_health_pass,
                                  "verified": ingest_health_verified},
                "resources": {
                    "systemd_limits": cgroup_limits, "measurement_elapsed_seconds": measured_seconds,
                    "cpu_usage_delta_usec": cpu_delta_usec, "average_cpu_percent_one_vcpu": cpu_percent,
                    "cpu_average_target_percent": 5, "cpu_pass": cpu_percent <= 5,
                    "memory_peak_bytes": stats["memory_peak_bytes"],
                    "memory_limit_bytes": cgroup_limits["memory_max_bytes"],
                    "memory_pass": stats["memory_peak_bytes"] <= cgroup_limits["memory_max_bytes"],
                    "memory_peak_reset_at_measurement_start": peak_reset,
                    "memory_current_final_bytes": stats["memory_current_bytes"],
                    "cgroup_io_stat_delta_available": False,
                    "cgroup_samples": len(resource_samples),
                },
                "storage": vm_storage,
                "environment": {
                    "homemonitor_commit": subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo,
                                                         capture_output=True, text=True, check=True).stdout.strip(),
                    "fixture_sha256": fixture_sha, "fixture_build": fixture_build,
                    "homemonitor_api_sha256": api_build["sha256"], "homemonitor_api_build": api_build["build_metadata"],
                    "victoria_metrics_version": vm_version, "victoria_metrics_sha256": sha256_file(vm_binary),
                    "vmagent_version": vmagent_version,
                    "vmagent_sha256": sha256_file(vmagent_binary) if vmagent_binary else None,
                    "cache_enabled_after_backfill": True, "stream_aggregation": False,
                    "query_profile_repetitions": repetitions,
                    "free_bytes_before": disk_before, "free_bytes_after": free_after,
                    "minimum_free_bytes": MIN_FREE_BYTES,
                },
                "limitations": [
                    "Each main/day/year request selects one fixed gauge series; this is not full-dashboard latency.",
                    "Physical host I/O is not observed; cgroup and VictoriaMetrics logical storage metrics are not a host write comparison.",
                ],
            }
            if report_path:
                temporary_report = report_path.with_suffix(report_path.suffix + ".tmp")
                temporary_report.write_text(json.dumps(report, sort_keys=True, indent=2) + "\n", encoding="utf-8")
                temporary_report.replace(report_path)
            return report
        finally:
            for process in reversed(processes):
                stop(process)
            for handle in (log_file, api_log, fixture_log, queue_log):
                handle.close()


def parity_native_report(timestamps_ms: list[int]) -> dict:
    if not timestamps_ms:
        raise ValueError("synthetic fixture recorded no completed scrape")
    timestamps = [datetime.fromtimestamp(value / 1000, timezone.utc).isoformat().replace("+00:00", "Z")
                  for value in timestamps_ms]
    devices = [f"synthetic-{index:02d}" for index in range(1, DEVICES + 1)]
    return {
        "samples_collected": len(timestamps_ms) * ACTIVE_SERIES,
        "first_collection_times_utc": {device: timestamps[0] for device in devices},
        "last_collection_times_utc": {device: timestamps[-1] for device in devices},
        "collection_calls_by_device": {device: len(timestamps_ms) for device in devices},
    }


def queue_log_path(handle) -> Path:
    return Path(handle.name)


def main() -> None:
    def handle_sigterm(signum, _frame):
        raise TimeoutError(f"candidate soak received signal {signum}")

    signal.signal(signal.SIGTERM, handle_sigterm)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate", choices=("A", "B", "C"), required=True)
    parser.add_argument("--vm-binary", default="/usr/local/bin/victoria-metrics-prod")
    parser.add_argument("--vmagent-binary", help="pinned vmagent v1.158.0 executable (required for candidate B)")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--temp-root", default="/var/tmp")
    parser.add_argument("--output", help="durable JSON report path outside the repository")
    parser.add_argument("--warmup-cycles", type=int, default=5)
    parser.add_argument("--measure-cycles", type=int, default=30)
    parser.add_argument("--repetitions-per-profile", type=int, default=30)
    args = parser.parse_args()
    try:
        if args.warmup_cycles < 0 or args.measure_cycles < 1 or args.repetitions_per_profile < 1:
            raise ValueError("warmup must be nonnegative and measurement/query repetitions must be positive")
        result = run(args)
        print(json.dumps(result, sort_keys=True))
    except Exception as exc:
        parser.exit(1, f"candidate soak failed: {exc}\n")


if __name__ == "__main__":
    main()
