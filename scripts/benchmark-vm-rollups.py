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


def local_origin(raw: str) -> str:
    parsed = urlsplit(raw)
    if parsed.scheme != "http" or parsed.username or parsed.password or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("VictoriaMetrics URL must be a plain local HTTP origin")
    if parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("rollup benchmark is restricted to loopback")
    return raw.rstrip("/")


def request(base: str, path: str, params=None, body: bytes | None = None) -> bytes:
    url = base + path
    if params:
        url += "?" + urlencode(params)
    headers = {"Content-Type": "text/plain; version=0.0.4"} if body else {}
    with urlopen(Request(url, data=body, headers=headers), timeout=30) as response:
        data = response.read(2 << 20)
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"VictoriaMetrics returned HTTP {response.status}")
        return data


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
