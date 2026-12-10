#!/usr/bin/env python3
"""Short loopback-only benchmark for the configured six-rule VM rollup set."""

import argparse
import json
import math
import os
import statistics
import time
from pathlib import Path
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

DEVICES = 24
SERIES_PER_DEVICE = 200
SAMPLE_VALUES = (10, 20, 5, 15, 10)
COUNTER_VALUES = (100, 110, 5, 8, 12)
INTERVAL_SECONDS = 300
SAMPLE_PERIOD_SECONDS = 60
CHUNK_SAMPLES = 5000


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
    parser.add_argument("--data-dir", help="VictoriaMetrics data directory, for before/after size")
    parser.add_argument("--max-wait-seconds", type=int, default=900)
    args = parser.parse_args()
    if args.pid < 2 or not 1 <= args.max_wait_seconds <= 1800:
        parser.error("pid or max-wait-seconds is outside the allowed range")
    try:
        base = local_origin(args.url)
        process_sample(args.pid)
    except (OSError, ValueError, StopIteration) as exc:
        parser.error(str(exc))

    suffix = f"{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    gauge = f"hm_rollup_bench_gauge_{suffix}"
    counter = f"hm_rollup_bench_counter_total_{suffix}"
    write_latencies = []
    sample_count = 0
    aligned_start = (int(time.time()) // INTERVAL_SECONDS + 1) * INTERVAL_SECONDS + 2
    if aligned_start - time.time() > args.max_wait_seconds:
        parser.error("next 5-minute boundary exceeds max-wait-seconds")

    print(json.dumps({"status": "waiting", "next_bucket_start_utc": aligned_start}, sort_keys=True), flush=True)
    time.sleep(max(0, aligned_start - time.time()))
    started = time.monotonic()
    before_process = process_sample(args.pid)
    before_data = directory_bytes(args.data_dir)
    rss_samples = [before_process["rss_kib"]]
    for minute in range(len(SAMPLE_VALUES)):
        target = aligned_start + minute * SAMPLE_PERIOD_SECONDS
        delay = target - time.time()
        if delay > args.max_wait_seconds:
            raise SystemExit("benchmark exceeded max wait before sample dispatch")
        time.sleep(max(0, delay))
        timestamp_ms = target * 1000
        lines = make_lines(gauge, counter, timestamp_ms, minute)
        for offset in range(0, len(lines), CHUNK_SAMPLES):
            payload = b"".join(lines[offset : offset + CHUNK_SAMPLES])
            start = time.perf_counter()
            request(base, "/api/v1/import/prometheus", body=payload)
            write_latencies.append(time.perf_counter() - start)
            sample_count += min(CHUNK_SAMPLES, len(lines) - offset)
        rss_samples.append(process_sample(args.pid)["rss_kib"])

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
    after_data = directory_bytes(args.data_dir)
    elapsed = time.monotonic() - started
    tick_rate = os.sysconf("SC_CLK_TCK")
    result = {
        "status": "pass",
        "synthetic": True,
        "configured_rules": 6,
        "devices": DEVICES,
        "series_per_device_per_kind": SERIES_PER_DEVICE,
        "samples_written": sample_count,
        "rollup_interval": "5m",
        "bucket_values": {name: values for name, values in observed.items()},
        "write_request_latency_s": {"p50": statistics.median(write_latencies), "p95": percentile(write_latencies, 0.95)},
        "elapsed_s": elapsed,
        "aggregation_flush_wait_s": output_wait_seconds,
        "victoriametrics": {
            "cpu_seconds_delta": (after_process["cpu_ticks"] - before_process["cpu_ticks"]) / tick_rate,
            "cpu_percent_one_core": 100 * (after_process["cpu_ticks"] - before_process["cpu_ticks"]) / tick_rate / elapsed,
            "rss_kib_sampled_min": min(rss_samples + [after_process["rss_kib"]]),
            "rss_kib_sampled_max": max(rss_samples + [after_process["rss_kib"]]),
            "process_write_bytes_delta": after_process["write_bytes"] - before_process["write_bytes"],
            "data_dir_bytes_before": before_data,
            "data_dir_bytes_after": after_data,
            "data_dir_bytes_delta": after_data - before_data if before_data is not None and after_data is not None else None,
        },
        "limitations": ["Only the 5m bucket closed during this short run; 1h/24h output cost, long retention, and physical host I/O are not measured."],
    }
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
