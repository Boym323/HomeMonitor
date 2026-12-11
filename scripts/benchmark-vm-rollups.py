#!/usr/bin/env python3
"""Short loopback-only benchmark for the configured six-rule VM rollup set."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
import os
from pathlib import Path
import re
import statistics
import threading
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

DEVICES = 24
SERIES_PER_DEVICE = 200
SAMPLE_VALUES = (10, 20, 5, 15, 10)
COUNTER_VALUES = (100, 110, 5, 8, 12)
INTERVAL_SECONDS = 300
SAMPLE_PERIOD_SECONDS = 60
CHUNK_SAMPLES = 5000
CONCURRENT_WRITERS = 4
CONCURRENT_SAMPLES_PER_WRITER = 500
MIN_FREE_BYTES = 2 * 1024**3
BENCHMARK_HEADROOM_BYTES = 64 * 1024**2
QUERY_LIMIT_SERIES = 200
QUERY_LIMIT_POINTS = 1500
QUERY_LIMIT_CONCURRENCY = 4
QUERY_LIMIT_ROUNDS = 3
QUERY_LIMIT_CHUNK_SAMPLES = 5000
QUERY_LIMIT_RESPONSE_BYTES = 16 << 20
QUERY_LIMIT_MEMORY_BYTES = 512 << 20
QUERY_LIMIT_WARMUP_TIMEOUT_SECONDS = 30
DAILY_WINDOW_SAMPLE_PERIOD_SECONDS = 60
DAILY_WINDOW_DEVICES = 24
DAILY_WINDOW_SERIES_PER_KIND = 200


def local_origin(raw: str) -> str:
    parsed = urlsplit(raw)
    if parsed.scheme != "http" or parsed.username or parsed.password or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("VictoriaMetrics URL must be a plain local HTTP origin")
    if parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("rollup benchmark is restricted to loopback")
    return raw.rstrip("/")


def request(base: str, path: str, params=None, body: bytes | None = None, max_response_bytes: int = 2 << 20) -> bytes:
    url = base + path
    if params:
        url += "?" + urlencode(params)
    headers = {"Content-Type": "text/plain; version=0.0.4"} if body else {}
    with urlopen(Request(url, data=body, headers=headers), timeout=30) as response:
        data = response.read(max_response_bytes + 1)
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"VictoriaMetrics returned HTTP {response.status}")
        if len(data) > max_response_bytes:
            raise RuntimeError("VictoriaMetrics response exceeded benchmark byte limit")
        return data


def query_response_summary(data: bytes, max_series: int, max_points_per_series: int) -> tuple[int, int, int]:
    try:
        response = json.loads(data)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("invalid VictoriaMetrics query response") from exc
    if response.get("status") != "success":
        raise ValueError("VictoriaMetrics query did not succeed")
    result = response.get("data", {}).get("result")
    if not isinstance(result, list):
        raise ValueError("VictoriaMetrics query response has no result list")
    if len(result) > max_series:
        raise ValueError("VictoriaMetrics query series limit exceeded")
    points = 0
    for item in result:
        values = item.get("values", [])
        if not isinstance(values, list) or len(values) > max_points_per_series:
            raise ValueError("VictoriaMetrics query point limit exceeded")
        points += len(values)
    return len(result), points, len(data)


def next_utc_day_boundary(unix_seconds: int) -> int:
    return (unix_seconds // 86400 + 1) * 86400


def next_full_utc_day_boundary(first_sample_utc: int) -> int:
    # The first day bucket after VM startup is incomplete and is dropped by
    # VictoriaMetrics. Collect through the following midnight to observe a
    # complete 24h aggregation window.
    return next_utc_day_boundary(first_sample_utc) + 86400


def validate_daily_rollup_counts(hourly: list[float], daily: list[float]) -> tuple[float, float]:
    expected_hourly = 3600 / SAMPLE_PERIOD_SECONDS
    expected_daily = 86400 / SAMPLE_PERIOD_SECONDS
    if hourly != [expected_hourly] or daily != [expected_daily]:
        raise ValueError(
            "daily-window count rollups did not contain exactly the expected full-window counts: "
            f"1h={hourly} (expected [{expected_hourly}]), 24h={daily} (expected [{expected_daily}])"
        )
    return hourly[0], daily[0]


def stream_aggregation_output_samples(exposition: str) -> dict[str, float]:
    samples = {}
    for line in exposition.splitlines():
        if not line.startswith("vm_streamaggr_output_samples_total{"):
            continue
        sample, separator, raw_value = line.rpartition(" ")
        match = re.search(r'(?:\{|,)position="([1-6])"(?:,|\})', sample)
        if not separator or match is None:
            continue
        try:
            samples[match.group(1)] = float(raw_value)
        except ValueError:
            continue
    return samples


def wait_for_query_response(fetch, expected_series: int, expected_points: int, timeout: float, interval: float = 1.0):
    deadline = time.monotonic() + timeout
    last_result = (0, 0)
    while True:
        started = time.perf_counter()
        data = fetch()
        series, points, _ = query_response_summary(data, expected_series, QUERY_LIMIT_POINTS)
        last_result = (series, points)
        if last_result == (expected_series, expected_points):
            return time.perf_counter() - started, last_result
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None, last_result
        time.sleep(min(interval, remaining))


def query_cgroup(pid: int) -> tuple[int, int, int]:
    proc = Path(f"/proc/{pid}")
    command = proc.joinpath("cmdline").read_bytes().decode(errors="replace").split("\0")
    required = {
        "-search.maxMemoryPerQuery=64MiB",
        "-search.maxResponseSeries=200",
        "-search.maxPointsPerTimeseries=1500",
        "-search.maxConcurrentRequests=4",
        "-memory.allowedPercent=20",
    }
    if not required.issubset(set(command)):
        raise ValueError("VictoriaMetrics process is missing the expected query and cache budgets")
    cgroup_path = None
    for line in proc.joinpath("cgroup").read_text().splitlines():
        hierarchy, controllers, path = line.split(":", 2)
        if hierarchy == "0" and controllers == "":
            cgroup_path = path
            break
    if cgroup_path is None:
        raise ValueError("VictoriaMetrics process is not in a readable cgroup v2")
    cgroup = Path("/sys/fs/cgroup") / cgroup_path.lstrip("/")
    memory_max = int((cgroup / "memory.max").read_text().strip())
    if memory_max != QUERY_LIMIT_MEMORY_BYTES:
        raise ValueError("query-limit benchmark requires MemoryMax=512 MiB")
    current = int((cgroup / "memory.current").read_text().strip())
    try:
        peak = int((cgroup / "memory.peak").read_text().strip())
    except OSError:
        peak = current
    return memory_max, current, peak


def run_concurrent_writes(write, workers: int = CONCURRENT_WRITERS) -> list[float]:
    if not 1 <= workers <= 16:
        raise ValueError("concurrent writer count must be between 1 and 16")
    barrier = threading.Barrier(workers)

    def run(worker: int) -> float:
        barrier.wait(timeout=10)
        started = time.perf_counter()
        write(worker)
        return time.perf_counter() - started

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return list(pool.map(run, range(workers)))


def metric_counter(exposition: str, metric: str, labels: dict[str, str]) -> float | None:
    for line in exposition.splitlines():
        fields = line.split()
        if len(fields) != 2 or not fields[0].startswith(metric):
            continue
        sample = fields[0]
        if sample == metric:
            observed = {}
        elif sample.startswith(metric + "{") and sample.endswith("}"):
            observed = {}
            for item in sample[len(metric) + 1:-1].split(","):
                key, separator, value = item.partition("=")
                if not separator:
                    observed = {}
                    break
                observed[key] = value.strip('"')
        else:
            continue
        if observed == labels:
            try:
                return float(fields[1])
            except ValueError:
                return None
    return None


def validate_data_dir(path: Path, mountinfo: str | None = None, available_bytes: int | None = None) -> dict[str, int | str]:
    if path.is_symlink() or not path.is_dir():
        raise ValueError("--data-dir must be a real existing directory")
    resolved = path.resolve()
    if mountinfo is None:
        mountinfo = Path("/proc/self/mountinfo").read_text()
    mount_matches: list[tuple[int, str]] = []
    for line in mountinfo.splitlines():
        left, separator, right = line.partition(" - ")
        if not separator:
            continue
        fields = left.split()
        fs_fields = right.split()
        if len(fields) < 5 or not fs_fields:
            continue
        mountpoint = re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), fields[4])
        mount = Path(mountpoint)
        if resolved == mount or mount in resolved.parents:
            mount_matches.append((len(mount.parts), fs_fields[0]))
    if not mount_matches:
        raise ValueError("could not identify --data-dir filesystem type")
    fs_type = max(mount_matches)[1]
    if fs_type in {"tmpfs", "ramfs", "devtmpfs", "hugetlbfs"}:
        raise ValueError("--data-dir must use a disk-backed filesystem, not tmpfs")
    if available_bytes is None:
        stats = os.statvfs(resolved)
        available_bytes = stats.f_bavail * stats.f_frsize
    if available_bytes < MIN_FREE_BYTES + BENCHMARK_HEADROOM_BYTES:
        raise ValueError("benchmark stopped to preserve the 2 GiB free-space reserve")
    return {"filesystem_type": fs_type, "available_bytes": available_bytes}


def storage_inserted_rows(base: str) -> float | None:
    exposition = request(base, "/metrics").decode("utf-8", errors="replace")
    return metric_counter(exposition, "vm_rows_inserted_total", {"type": "prometheus"})


def process_sample(pid: int) -> dict[str, int]:
    root = Path(f"/proc/{pid}")
    command = (root / "cmdline").read_bytes().lower()
    if b"victoria" not in command:
        raise ValueError("--pid must identify a VictoriaMetrics process")
    fields = (root / "stat").read_text().rsplit(")", 1)[1].split()
    ticks = int(fields[11]) + int(fields[12])
    rss_text = next(line for line in (root / "status").read_text().splitlines() if line.startswith("VmRSS:"))
    rss_kib = int(rss_text.split()[1])
    io = dict(line.split(":", 1) for line in (root / "io").read_text().splitlines() if ":" in line)
    return {"cpu_ticks": ticks, "rss_kib": rss_kib, "write_bytes": int(io.get("write_bytes", "0"))}


def configured_storage_dir(command: list[str]) -> Path | None:
    for argument in command:
        if argument.startswith("-storageDataPath="):
            return Path(argument.partition("=")[2])
    return None


def require_process_data_dir(pid: int, data_dir: Path) -> None:
    command = Path(f"/proc/{pid}/cmdline").read_bytes().decode(errors="replace").split("\0")
    configured = configured_storage_dir(command)
    if configured is None or configured.resolve() != data_dir.resolve():
        raise ValueError("--data-dir must match the selected VictoriaMetrics process storage path")


def directory_bytes(path: str | None) -> int | None:
    if path is None:
        return None
    total = 0
    for root, dirs, files in os.walk(path, followlinks=False):
        dirs[:] = [name for name in dirs if not os.path.islink(os.path.join(root, name))]
        for name in files:
            file_path = os.path.join(root, name)
            if not os.path.islink(file_path):
                try:
                    total += os.path.getsize(file_path)
                except FileNotFoundError:
                    pass
    return total


def make_lines(gauge: str, counter: str, timestamp_ms: int, minute: int) -> list[bytes]:
    lines = []
    gauge_value = SAMPLE_VALUES[minute]
    counter_value = COUNTER_VALUES[minute]
    for device in range(DEVICES):
        for series in range(SERIES_PER_DEVICE):
            labels = f'device="synthetic-{device:02d}",homemonitor_kind="gauge",homemonitor_unit="count",series="{series:03d}"'
            lines.append(f"{gauge}{{{labels}}} {gauge_value} {timestamp_ms}\n".encode())
            labels = f'device="synthetic-{device:02d}",homemonitor_kind="counter",homemonitor_unit="count",series="{series:03d}"'
            lines.append(f"{counter}{{{labels}}} {counter_value} {timestamp_ms}\n".encode())
    return lines


def make_concurrent_lines(metric: str, timestamp_ms: int, worker: int) -> bytes:
    return b"".join(
        f'{metric}{{device="concurrent-{worker:02d}",homemonitor_kind="gauge",homemonitor_unit="count",series="{series:03d}"}} {series % 17} {timestamp_ms}\n'.encode()
        for series in range(CONCURRENT_SAMPLES_PER_WRITER)
    )


def run_concurrency_probe(base: str, pid: int, data_dir: Path) -> dict[str, object]:
    disk_before = validate_data_dir(data_dir)
    process_before = process_sample(pid)
    size_before = directory_bytes(str(data_dir))
    rows_before = storage_inserted_rows(base)
    metric = f"hm_rollup_concurrency_{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    timestamp_ms = int(time.time() * 1000)
    rss_samples: list[int] = []
    rss_lock = threading.Lock()

    def write(worker: int) -> None:
        validate_data_dir(data_dir)
        request(base, "/api/v1/import/prometheus", body=make_concurrent_lines(metric, timestamp_ms, worker))
        with rss_lock:
            rss_samples.append(process_sample(pid)["rss_kib"])

    latencies = run_concurrent_writes(write)
    rows_after = storage_inserted_rows(base)
    size_after = directory_bytes(str(data_dir))
    disk_after = validate_data_dir(data_dir)
    process_after = process_sample(pid)
    tick_rate = os.sysconf("SC_CLK_TCK")
    return {
        "status": "pass",
        "synthetic": True,
        "filesystem_type": disk_before["filesystem_type"],
        "workers": CONCURRENT_WRITERS,
        "samples_per_worker": CONCURRENT_SAMPLES_PER_WRITER,
        "samples_written": CONCURRENT_WRITERS * CONCURRENT_SAMPLES_PER_WRITER,
        "write_request_latency_s": {"p50": statistics.median(latencies), "p95": percentile(latencies, 0.95)},
        "victoriametrics": {
            "cpu_seconds_delta": (process_after["cpu_ticks"] - process_before["cpu_ticks"]) / tick_rate,
            "rss_kib_sampled_min": min(rss_samples + [process_before["rss_kib"], process_after["rss_kib"]]),
            "rss_kib_sampled_max": max(rss_samples + [process_before["rss_kib"], process_after["rss_kib"]]),
            "process_write_bytes_delta": process_after["write_bytes"] - process_before["write_bytes"],
            "vm_rows_inserted_prometheus_delta": rows_after - rows_before if rows_before is not None and rows_after is not None else None,
            "data_dir_bytes_delta": size_after - size_before if size_before is not None and size_after is not None else None,
            "free_bytes_before": disk_before["available_bytes"],
            "free_bytes_after": disk_after["available_bytes"],
        },
    }


def query_limit_history(metric: str, start_ms: int):
    batch: list[bytes] = []
    for point in range(QUERY_LIMIT_POINTS):
        timestamp = start_ms + point * 1000
        for series in range(QUERY_LIMIT_SERIES):
            line = (
                f'{metric}{{device="synthetic-query-limit",homemonitor_kind="gauge",'
                f'homemonitor_unit="count",series="{series:03d}"}} '
                f'{(series + point) % 97} {timestamp}\n'
            ).encode()
            batch.append(line)
            if len(batch) == QUERY_LIMIT_CHUNK_SAMPLES:
                yield b"".join(batch)
                batch.clear()
    if batch:
        yield b"".join(batch)


def run_query_limit_probe(base: str, pid: int, data_dir: Path) -> dict[str, object]:
    require_process_data_dir(pid, data_dir)
    disk_before = validate_data_dir(data_dir)
    memory_max, memory_before, memory_peak_before = query_cgroup(pid)
    process_before = process_sample(pid)
    size_before = directory_bytes(str(data_dir))
    rows_before = storage_inserted_rows(base)
    suffix = f"{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    metric = f"hm_query_limit_{suffix}"
    end_ms = int(time.time()) * 1000 - 1000
    start_ms = end_ms - (QUERY_LIMIT_POINTS - 1) * 1000
    write_latencies = []
    input_samples = 0
    for payload in query_limit_history(metric, start_ms):
        disk = validate_data_dir(data_dir)
        if disk["available_bytes"] < MIN_FREE_BYTES + BENCHMARK_HEADROOM_BYTES:
            raise RuntimeError("query-limit benchmark stopped to preserve the 2 GiB free-space reserve")
        started = time.perf_counter()
        request(base, "/api/v1/import/prometheus", body=payload)
        write_latencies.append(time.perf_counter() - started)
        input_samples += payload.count(b"\n")

    expression = f'{metric}{{device="synthetic-query-limit",homemonitor_kind="gauge"}}'
    params = [
        ("query", expression),
        ("start", str(start_ms // 1000)),
        ("end", str(end_ms // 1000)),
        ("step", "1s"),
    ]
    expected_points = QUERY_LIMIT_SERIES * QUERY_LIMIT_POINTS
    print(json.dumps({"status": "query_warmup", "metric": metric, "start": start_ms // 1000, "end": end_ms // 1000}, sort_keys=True), flush=True)
    warmup_latency, last_warmup = wait_for_query_response(
        lambda: request(base, "/api/v1/query_range", params=params, max_response_bytes=QUERY_LIMIT_RESPONSE_BYTES),
        QUERY_LIMIT_SERIES, expected_points, QUERY_LIMIT_WARMUP_TIMEOUT_SECONDS,
    )
    if warmup_latency is None:
        raise ValueError(f"single query warmup timed out after {QUERY_LIMIT_WARMUP_TIMEOUT_SECONDS}s with {last_warmup[0]} series and {last_warmup[1]} points; expected {QUERY_LIMIT_SERIES} and {expected_points}")
    query_latencies: list[float] = []
    query_response_bytes: list[int] = []
    query_result_series: list[int] = []
    query_result_points: list[int] = []
    rss_samples: list[int] = []
    sample_lock = threading.Lock()

    def query(_worker: int) -> None:
        started = time.perf_counter()
        data = request(base, "/api/v1/query_range", params=params, max_response_bytes=QUERY_LIMIT_RESPONSE_BYTES)
        series_count, point_count, response_bytes = query_response_summary(data, QUERY_LIMIT_SERIES, QUERY_LIMIT_POINTS)
        if series_count != QUERY_LIMIT_SERIES or point_count != expected_points:
            raise ValueError(f"query returned {series_count} series and {point_count} points; expected the configured limits")
        elapsed = time.perf_counter() - started
        with sample_lock:
            query_latencies.append(elapsed)
            query_response_bytes.append(response_bytes)
            query_result_series.append(series_count)
            query_result_points.append(point_count)
            rss_samples.append(process_sample(pid)["rss_kib"])

    for _ in range(QUERY_LIMIT_ROUNDS):
        run_concurrent_writes(query, workers=QUERY_LIMIT_CONCURRENCY)

    process_after = process_sample(pid)
    memory_max_after, memory_after, memory_peak_after = query_cgroup(pid)
    size_after = directory_bytes(str(data_dir))
    disk_after = validate_data_dir(data_dir)
    rows_after = storage_inserted_rows(base)
    tick_rate = os.sysconf("SC_CLK_TCK")
    return {
        "status": "pass",
        "synthetic": True,
        "series": QUERY_LIMIT_SERIES,
        "points_per_series": QUERY_LIMIT_POINTS,
        "samples_written": input_samples,
        "write_request_latency_s": {"p50": statistics.median(write_latencies), "p95": percentile(write_latencies, 0.95)},
        "query_requests": len(query_latencies),
        "query_warmup_latency_s": warmup_latency,
        "concurrent_queries": QUERY_LIMIT_CONCURRENCY,
        "query_latency_s": {"p50": statistics.median(query_latencies), "p95": percentile(query_latencies, 0.95)},
        "query_response_bytes": {"min": min(query_response_bytes), "max": max(query_response_bytes)},
        "query_result_series": {"min": min(query_result_series), "max": max(query_result_series)},
        "query_result_points": {"min": min(query_result_points), "max": max(query_result_points)},
        "victoriametrics": {
            "cpu_seconds_delta": (process_after["cpu_ticks"] - process_before["cpu_ticks"]) / tick_rate,
            "rss_kib_sampled_min": min(rss_samples + [process_before["rss_kib"], process_after["rss_kib"]]),
            "rss_kib_sampled_max": max(rss_samples + [process_before["rss_kib"], process_after["rss_kib"]]),
            "process_write_bytes_delta": process_after["write_bytes"] - process_before["write_bytes"],
            "vm_rows_inserted_prometheus_delta": rows_after - rows_before if rows_before is not None and rows_after is not None else None,
            "data_dir_bytes_delta": size_after - size_before if size_before is not None and size_after is not None else None,
            "memory_max_bytes": memory_max_after,
            "memory_current_before_bytes": memory_before,
            "memory_current_after_bytes": memory_after,
            "memory_peak_before_bytes": memory_peak_before,
            "memory_peak_after_bytes": memory_peak_after,
            "free_bytes_before": disk_before["available_bytes"],
            "free_bytes_after": disk_after["available_bytes"],
            "filesystem_type": disk_before["filesystem_type"],
        },
        "limitations": ["Only the max-series/max-points instant-query response was stressed; 1h/24h rollup cost and host physical I/O are not measured."],
    }


def run_daily_window_probe(base: str, pid: int, data_dir: Path) -> dict[str, object]:
    require_process_data_dir(pid, data_dir)
    disk_before = validate_data_dir(data_dir)
    memory_max, memory_before, memory_peak_before = query_cgroup(pid)
    process_before = process_sample(pid)
    size_before = directory_bytes(str(data_dir))
    rows_before = storage_inserted_rows(base)
    metrics_before = stream_aggregation_output_samples(request(base, "/metrics").decode("utf-8", errors="replace"))
    suffix = f"{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    gauge = f"hm_a4_window_gauge_{suffix}"
    counter = f"hm_a4_window_counter_total_{suffix}"
    next_sample = (int(time.time()) // DAILY_WINDOW_SAMPLE_PERIOD_SECONDS + 1) * DAILY_WINDOW_SAMPLE_PERIOD_SECONDS
    boundary = next_full_utc_day_boundary(next_sample)
    if boundary - next_sample < 2 * DAILY_WINDOW_SAMPLE_PERIOD_SECONDS:
        raise ValueError("daily-window probe needs at least two minutes before the next UTC day boundary")
    latencies: list[float] = []
    rss_samples: list[int] = []
    samples_written = 0
    sample_index = 0
    print(json.dumps({"status": "daily_window_started", "series_per_kind": DAILY_WINDOW_DEVICES * DAILY_WINDOW_SERIES_PER_KIND, "first_sample_utc": next_sample, "close_boundary_utc": boundary, "end_in_seconds": boundary - int(time.time())}, sort_keys=True), flush=True)
    while next_sample <= boundary:
        delay = next_sample - time.time()
        if delay > 0:
            time.sleep(delay)
        if time.time() - next_sample > DAILY_WINDOW_SAMPLE_PERIOD_SECONDS // 2:
            raise RuntimeError("daily-window probe missed a sample deadline by more than 30 seconds")
        lines = make_lines(gauge, counter, next_sample * 1000, sample_index % len(SAMPLE_VALUES))
        for offset in range(0, len(lines), CHUNK_SAMPLES):
            disk = validate_data_dir(data_dir)
            if disk["available_bytes"] < MIN_FREE_BYTES + BENCHMARK_HEADROOM_BYTES:
                raise RuntimeError("daily-window probe stopped to preserve the 2 GiB free-space reserve")
            payload = b"".join(lines[offset:offset + CHUNK_SAMPLES])
            started = time.perf_counter()
            request(base, "/api/v1/import/prometheus", body=payload)
            latencies.append(time.perf_counter() - started)
            samples_written += len(lines[offset:offset + CHUNK_SAMPLES])
            rss_samples.append(process_sample(pid)["rss_kib"])
        sample_index += 1
        if sample_index % 15 == 0:
            print(json.dumps({"status": "daily_window_progress", "samples": samples_written, "sample_minutes": sample_index, "utc": int(time.time()), "free_bytes": validate_data_dir(data_dir)["available_bytes"]}, sort_keys=True), flush=True)
        next_sample += DAILY_WINDOW_SAMPLE_PERIOD_SECONDS

    deadline = time.monotonic() + 60
    gauge_1h = []
    gauge_24h = []
    while time.monotonic() < deadline:
        gauge_1h = exported_values(base, gauge + ":1h_count_samples", "synthetic-00", "000")
        gauge_24h = exported_values(base, gauge + ":24h_count_samples", "synthetic-00", "000")
        if gauge_1h and gauge_24h:
            break
        time.sleep(2)
    validate_daily_rollup_counts(gauge_1h, gauge_24h)

    process_after = process_sample(pid)
    memory_max_after, memory_after, memory_peak_after = query_cgroup(pid)
    disk_after = validate_data_dir(data_dir)
    size_after = directory_bytes(str(data_dir))
    rows_after = storage_inserted_rows(base)
    metrics_after = stream_aggregation_output_samples(request(base, "/metrics").decode("utf-8", errors="replace"))
    output_delta = {position: metrics_after.get(position, 0) - metrics_before.get(position, 0) for position in ("1", "2", "3", "4", "5", "6")}
    tick_rate = os.sysconf("SC_CLK_TCK")
    return {
        "status": "pass",
        "synthetic": True,
        "devices": DAILY_WINDOW_DEVICES,
        "series_per_device_per_kind": DAILY_WINDOW_SERIES_PER_KIND,
        "sample_period_seconds": DAILY_WINDOW_SAMPLE_PERIOD_SECONDS,
        "sample_minutes": sample_index,
        "samples_written": samples_written,
        "utc_close_boundary": boundary,
        "import_latency_s": {"p50": statistics.median(latencies), "p95": percentile(latencies, 0.95)},
        "rollup_output_samples_delta_by_rule_position": output_delta,
        "verified_single_series_count_rollups": {"1h": gauge_1h, "24h": gauge_24h},
        "victoriametrics": {
            "cpu_seconds_delta": (process_after["cpu_ticks"] - process_before["cpu_ticks"]) / tick_rate,
            "rss_kib_sampled_max": max(rss_samples + [process_before["rss_kib"], process_after["rss_kib"]]),
            "process_write_bytes_delta": process_after["write_bytes"] - process_before["write_bytes"],
            "vm_rows_inserted_prometheus_delta": rows_after - rows_before if rows_before is not None and rows_after is not None else None,
            "data_dir_bytes_delta": size_after - size_before if size_before is not None and size_after is not None else None,
            "memory_max_bytes": memory_max_after,
            "memory_current_before_bytes": memory_before,
            "memory_current_after_bytes": memory_after,
            "memory_peak_before_bytes": memory_peak_before,
            "memory_peak_after_bytes": memory_peak_after,
            "free_bytes_before": disk_before["available_bytes"],
            "free_bytes_after": disk_after["available_bytes"],
            "filesystem_type": disk_before["filesystem_type"],
        },
        "limitations": ["The 24h bucket spans the remainder of the current UTC day in this bounded run; the VM's full-day wall-clock interval itself is not accelerated."],
    }


def exported_values(base: str, metric: str, device: str, series: str) -> list[float]:
    selector = f'{{__name__="{metric}",device="{device}",series="{series}"}}'
    data = request(base, "/api/v1/export", [("match[]", selector)])
    values = []
    for line in data.splitlines():
        if not line:
            continue
        record = json.loads(line)
        labels = record.get("metric", {})
        if labels.get("device") == device and labels.get("series") == series:
            values.extend(float(value) for value in record.get("values", []))
    return values


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int((len(ordered) - 1) * p))]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8428")
    parser.add_argument("--pid", type=int, required=True, help="PID of the local VictoriaMetrics process")
    parser.add_argument("--data-dir", type=Path, required=True, help="existing VictoriaMetrics data directory on a disk-backed filesystem")
    parser.add_argument("--max-wait-seconds", type=int, default=900)
    parser.add_argument("--concurrency-only", action="store_true", help="run only the bounded four-writer DEV disk probe")
    parser.add_argument("--query-limit-only", action="store_true", help="profile four concurrent 200-series x 1500-point queries under the VM cgroup limit")
    parser.add_argument("--daily-window-only", action="store_true", help="write synthetic 24-device samples until the next UTC day boundary to measure 1h/24h rollup flushes")
    args = parser.parse_args()
    if args.pid < 2 or not 1 <= args.max_wait_seconds <= 1800:
        parser.error("pid or max-wait-seconds is outside the allowed range")
    try:
        base = local_origin(args.url)
        process_sample(args.pid)
        disk_before = validate_data_dir(args.data_dir)
    except (OSError, ValueError, StopIteration) as exc:
        parser.error(str(exc))

    if args.concurrency_only:
        try:
            print(json.dumps(run_concurrency_probe(base, args.pid, args.data_dir), sort_keys=True))
        except (OSError, RuntimeError, ValueError) as exc:
            raise SystemExit(f"concurrency probe failed: {exc}") from exc
        return

    if args.query_limit_only:
        try:
            print(json.dumps(run_query_limit_probe(base, args.pid, args.data_dir), sort_keys=True))
        except (OSError, RuntimeError, ValueError) as exc:
            raise SystemExit(f"query-limit probe failed: {exc}") from exc
        return

    if args.daily_window_only:
        try:
            print(json.dumps(run_daily_window_probe(base, args.pid, args.data_dir), sort_keys=True))
        except (OSError, RuntimeError, ValueError) as exc:
            raise SystemExit(f"daily-window probe failed: {exc}") from exc
        return

    suffix = f"{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    gauge = f"hm_rollup_bench_gauge_{suffix}"
    counter = f"hm_rollup_bench_counter_total_{suffix}"
    concurrent_metric = f"hm_rollup_bench_concurrent_{suffix}"
    write_latencies = []
    sample_count = 0
    aligned_start = (int(time.time()) // INTERVAL_SECONDS + 1) * INTERVAL_SECONDS + 2
    if aligned_start - time.time() > args.max_wait_seconds:
        parser.error("next 5-minute boundary exceeds max-wait-seconds")

    print(json.dumps({"status": "waiting", "next_bucket_start_utc": aligned_start}, sort_keys=True), flush=True)
    time.sleep(max(0, aligned_start - time.time()))
    started = time.monotonic()
    before_process = process_sample(args.pid)
    disk_before = validate_data_dir(args.data_dir)
    before_data = directory_bytes(str(args.data_dir))
    before_inserted_rows = storage_inserted_rows(base)
    rss_samples = [before_process["rss_kib"]]
    concurrent_rss: list[int] = []
    concurrent_rss_lock = threading.Lock()
    for minute in range(len(SAMPLE_VALUES)):
        target = aligned_start + minute * SAMPLE_PERIOD_SECONDS
        delay = target - time.time()
        if delay > args.max_wait_seconds:
            raise SystemExit("benchmark exceeded max wait before sample dispatch")
        time.sleep(max(0, delay))
        timestamp_ms = target * 1000
        lines = make_lines(gauge, counter, timestamp_ms, minute)
        for offset in range(0, len(lines), CHUNK_SAMPLES):
            validate_data_dir(args.data_dir)
            payload = b"".join(lines[offset : offset + CHUNK_SAMPLES])
            start = time.perf_counter()
            request(base, "/api/v1/import/prometheus", body=payload)
            write_latencies.append(time.perf_counter() - start)
            sample_count += min(CHUNK_SAMPLES, len(lines) - offset)
        rss_samples.append(process_sample(args.pid)["rss_kib"])

    concurrent_timestamp_ms = int((aligned_start + 4 * SAMPLE_PERIOD_SECONDS) * 1000)

    def concurrent_write(worker: int) -> None:
        validate_data_dir(args.data_dir)
        request(base, "/api/v1/import/prometheus", body=make_concurrent_lines(concurrent_metric, concurrent_timestamp_ms, worker))
        with concurrent_rss_lock:
            concurrent_rss.append(process_sample(args.pid)["rss_kib"])

    concurrent_write_latencies = run_concurrent_writes(concurrent_write)
    sample_count += CONCURRENT_WRITERS * CONCURRENT_SAMPLES_PER_WRITER

    close_time = aligned_start + INTERVAL_SECONDS + 2
    delay = close_time - time.time()
    if delay > args.max_wait_seconds:
        raise SystemExit("benchmark exceeded max wait before bucket close")
    time.sleep(max(0, delay))
    closed_at = time.monotonic()
    outputs = {
        "minimum": (gauge + ":5m_min", 5.0),
        "maximum": (gauge + ":5m_max", 20.0),
        "sum": (gauge + ":5m_sum_samples", 60.0),
        "count": (gauge + ":5m_count_samples", 5.0),
        "counter_delta": (counter + ":5m_increase_prometheus", 22.0),
    }
    output_wait_limit = min(60, args.max_wait_seconds)
    observed = {}
    while True:
        observed = {name: exported_values(base, metric, "synthetic-00", "000") for name, (metric, _) in outputs.items()}
        if all(observed[name] for name in outputs) or time.monotonic() - closed_at >= output_wait_limit:
            break
        time.sleep(1)
    output_wait_seconds = time.monotonic() - closed_at
    errors = []
    for name, (_, expected) in outputs.items():
        values = observed[name]
        actual = sum(values) if name in ("sum", "count", "counter_delta") else (min(values) if name == "minimum" and values else max(values) if values else math.nan)
        if not math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9):
            errors.append(f"{name}: expected {expected}, got {values}")
    raw_gauge = exported_values(base, gauge, "synthetic-00", "000")
    raw_counter = exported_values(base, counter, "synthetic-00", "000")
    if sorted(raw_gauge) != sorted(float(value) for value in SAMPLE_VALUES) or sorted(raw_counter) != sorted(float(value) for value in COUNTER_VALUES):
        errors.append("raw samples were not kept")
    if errors:
        raise SystemExit("rollup benchmark failed: " + "; ".join(errors))

    after_process = process_sample(args.pid)
    after_data = directory_bytes(str(args.data_dir))
    disk_after = validate_data_dir(args.data_dir)
    after_inserted_rows = storage_inserted_rows(base)
    elapsed = time.monotonic() - started
    tick_rate = os.sysconf("SC_CLK_TCK")
    result = {
        "status": "pass",
        "synthetic": True,
        "configured_rules": 6,
        "devices": DEVICES,
        "series_per_device_per_kind": SERIES_PER_DEVICE,
        "samples_written": sample_count,
        "concurrent_writers": CONCURRENT_WRITERS,
        "concurrent_samples_per_writer": CONCURRENT_SAMPLES_PER_WRITER,
        "rollup_interval": "5m",
        "bucket_values": {name: values for name, values in observed.items()},
        "write_request_latency_s": {"p50": statistics.median(write_latencies), "p95": percentile(write_latencies, 0.95)},
        "concurrent_write_request_latency_s": {"p50": statistics.median(concurrent_write_latencies), "p95": percentile(concurrent_write_latencies, 0.95)},
        "elapsed_s": elapsed,
        "aggregation_flush_wait_s": output_wait_seconds,
        "victoriametrics": {
            "cpu_seconds_delta": (after_process["cpu_ticks"] - before_process["cpu_ticks"]) / tick_rate,
            "cpu_percent_one_core": 100 * (after_process["cpu_ticks"] - before_process["cpu_ticks"]) / tick_rate / elapsed,
            "rss_kib_sampled_min": min(rss_samples + concurrent_rss + [after_process["rss_kib"]]),
            "rss_kib_sampled_max": max(rss_samples + concurrent_rss + [after_process["rss_kib"]]),
            "process_write_bytes_delta": after_process["write_bytes"] - before_process["write_bytes"],
            "vm_rows_inserted_prometheus_delta": after_inserted_rows - before_inserted_rows if before_inserted_rows is not None and after_inserted_rows is not None else None,
            "data_dir_bytes_before": before_data,
            "data_dir_bytes_after": after_data,
            "data_dir_bytes_delta": after_data - before_data if before_data is not None and after_data is not None else None,
            "filesystem_type": disk_before["filesystem_type"],
            "free_bytes_before": disk_before["available_bytes"],
            "free_bytes_after": disk_after["available_bytes"],
        },
        "limitations": ["Only the 5m bucket closed during this short run; 1h/24h output cost, long retention, and physical host I/O are not measured."],
    }
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
