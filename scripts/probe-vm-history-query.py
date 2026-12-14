#!/usr/bin/env python3
"""Measure main/day/year HomeMonitor graph queries over a disposable raw history fixture."""

import argparse
from datetime import datetime, timezone
import hashlib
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
SERIES_PER_DEVICE = 400
ACTIVE_SERIES = DEVICES * SERIES_PER_DEVICE
DAILY_HISTORY_DAYS = 365
DAY_SAMPLES = 1440
DAY_GRAPH_POINTS = 24 * 60 // 5 + 1
IMPORT_BATCH_SAMPLES = 20000
REPETITIONS = 30
MAX_RESPONSE_BYTES = 8 << 20
QUERY_SERIES = 1
MAIN_GRAPH_WIDTH = 500
MAIN_P95_TARGET_SECONDS = 0.5
DAY_P95_TARGET_SECONDS = 0.2
YEAR_P95_TARGET_SECONDS = 0.3


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def open_local(request: Request, timeout: float = 10):
    return build_opener(ProxyHandler({}), NoRedirect()).open(request, timeout=timeout)


def request_bytes(url: str, data: bytes | None = None, content_type: str | None = None) -> bytes:
    headers = {"Content-Type": content_type} if content_type else {}
    try:
        with open_local(Request(url, data=data, headers=headers)) as response:
            body = response.read(MAX_RESPONSE_BYTES + 1)
    except HTTPError as exc:
        detail = exc.read(2048).decode("utf-8", errors="replace")
        raise RuntimeError(f"probe endpoint returned HTTP {exc.code}: {detail}") from exc
    if len(body) > MAX_RESPONSE_BYTES:
        raise RuntimeError("probe response exceeded 8 MiB")
    return body


def free_bytes(path: Path) -> int:
    usage = shutil.disk_usage(path)
    if usage.free < MIN_FREE_BYTES + (64 << 20):
        raise RuntimeError("probe stopped to preserve the 2 GiB free-space reserve")
    return usage.free


def reserve_ports() -> tuple[int, int]:
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]


def digest(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def find_go_binary() -> str:
    search_path = os.pathsep.join(filter(None, (os.environ.get("PATH", ""), "/usr/local/go/bin", "/usr/bin")))
    binary = shutil.which("go", path=search_path)
    if binary is None:
        raise RuntimeError("Go compiler is not available in PATH or /usr/local/go/bin")
    return binary


def query_vm_args(import_args: list[str], enable_query_cache: bool) -> list[str]:
    """Enable query caching only after backfill, and reset it at startup."""
    if not enable_query_cache:
        return import_args
    return [arg for arg in import_args if arg != "-search.disableCache"] + [
        "-search.resetRollupResultCacheOnStartup",
    ]


def percentile(values: list[float], p: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, math.ceil(len(ordered) * p) - 1)]


def summarize_latencies(values: list[float]) -> dict:
    ordered = sorted(values)
    return {"p50_seconds": ordered[len(ordered) // 2], "p95_seconds": percentile(values, 0.95),
            "max_seconds": ordered[-1], "requests": len(values), "p95_method": "nearest_rank",
            "latency_seconds": values}


def all_latency_targets_pass(acceptance: dict[str, bool | float]) -> bool:
    return all(acceptance.get(f"{name}_p95_pass") is True for name in ("main", "day", "year"))


def parse_victoria_metric_samples(text: str, metric_name: str) -> list[tuple[str, float]]:
    samples = []
    pattern = re.compile(rf"^{re.escape(metric_name)}(?:\{{([^}}]*)\}})?\s+([-+0-9.eE]+)(?:\s+.*)?$")
    for line in text.splitlines():
        match = pattern.match(line)
        if not match:
            continue
        labels = match.group(1) or ""
        type_match = re.search(r'(?:^|,)type="([^"\\]*(?:\\.[^"\\]*)*)"', labels)
        series_type = type_match.group(1) if type_match else ""
        value = float(match.group(2))
        if math.isfinite(value):
            samples.append((series_type, value))
    return samples


def victoria_storage_stats(vm_url: str, data_dir: Path) -> dict:
    metrics = request_bytes(vm_url + "/metrics").decode("utf-8", errors="replace")
    sizes = parse_victoria_metric_samples(metrics, "vm_data_size_bytes")
    rows = parse_victoria_metric_samples(metrics, "vm_rows")
    storage_bytes = sum(value for series_type, value in sizes if series_type.startswith("storage/"))
    indexdb_bytes = sum(value for series_type, value in sizes if series_type.startswith("indexdb/"))
    storage_rows = sum(value for series_type, value in rows if series_type.startswith("storage/"))
    if storage_bytes <= 0 or storage_rows <= 0:
        raise ValueError("VictoriaMetrics storage size/row metrics are unavailable")
    path_bytes = sum(path.stat().st_size for path in data_dir.rglob("*") if path.is_file())
    return {"storage_bytes": int(storage_bytes), "indexdb_bytes": int(indexdb_bytes),
            "storage_rows": int(storage_rows), "storage_bytes_per_row": storage_bytes / storage_rows,
            "storage_and_indexdb_bytes_per_row": (storage_bytes + indexdb_bytes) / storage_rows,
            "data_path_file_bytes": path_bytes,
            "data_path_file_count": sum(1 for path in data_dir.rglob("*") if path.is_file()),
            "method": "VictoriaMetrics vm_data_size_bytes/vm_rows scrape plus recursive file-size sum; before disposable cleanup"}


def stop(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def cgroup_stats() -> dict[str, int] | None:
    try:
        path = None
        for line in Path("/proc/self/cgroup").read_text().splitlines():
            hierarchy, controllers, group = line.split(":", 2)
            if hierarchy == "0" and controllers == "":
                path = Path("/sys/fs/cgroup") / group.lstrip("/")
                break
        if path is None or (path / "memory.max").read_text().strip() != str(512 << 20):
            return None
        return {
            "memory_max_bytes": 512 << 20,
            "memory_peak_bytes": int((path / "memory.peak").read_text().strip()),
            "cpu_usage_usec": int(next(line.split()[1] for line in (path / "cpu.stat").read_text().splitlines() if line.startswith("usage_usec "))),
        }
    except (OSError, ValueError, StopIteration):
        return None


def make_history(start_day: int, end_day: int, end_seconds: int, *, devices: int = DEVICES,
                 series_per_device: int = SERIES_PER_DEVICE, day_samples: int = DAY_SAMPLES,
                 batch_samples: int = IMPORT_BATCH_SAMPLES):
    """Create 365 daily observations and one complete minute-sampled day per series."""
    if series_per_device <= 0 or series_per_device % 2 or day_samples <= 0 or batch_samples <= 0:
        raise ValueError("history fixture dimensions must be positive and series count even")
    gauge_count = series_per_device // 2
    lines: list[bytes] = []
    # Emit samples in timestamp order. Inserting a complete series at a time
    # repeatedly backfills older timestamps and makes VictoriaMetrics reset
    # its rollup cache while historical data is being loaded.
    for day in range(start_day - 1, end_day - 1):
        timestamp = day * 86400 + 12 * 3600
        day_index = day - start_day + 1
        for device_index in range(devices):
            device = f"synthetic-{device_index:02d}"
            for series in range(series_per_device):
                kind = "gauge" if series < gauge_count else "counter"
                metric_index = series if kind == "gauge" else series - gauge_count
                metric = f"hm_history_{kind}_{'total_' if kind == 'counter' else ''}{metric_index:03d}"
                labels = f'device="{device}",homemonitor_kind="{kind}",homemonitor_unit="units"'
                value = (metric_index + day_index) % 101 if kind == "gauge" else day_index * day_samples
                lines.append(f"{metric}{{{labels}}} {value} {timestamp * 1000}\n".encode())
                if len(lines) >= batch_samples:
                    yield b"".join(lines)
                    lines.clear()
    current_midnight = (end_day - 1) * 86400
    for minute in range(day_samples):
        timestamp = current_midnight + minute * 60
        if timestamp > end_seconds:
            break
        for device_index in range(devices):
            device = f"synthetic-{device_index:02d}"
            for series in range(series_per_device):
                kind = "gauge" if series < gauge_count else "counter"
                metric_index = series if kind == "gauge" else series - gauge_count
                metric = f"hm_history_{kind}_{'total_' if kind == 'counter' else ''}{metric_index:03d}"
                labels = f'device="{device}",homemonitor_kind="{kind}",homemonitor_unit="units"'
                value = (metric_index + minute) % 101 if kind == "gauge" else (DAILY_HISTORY_DAYS * day_samples) + minute
                lines.append(f"{metric}{{{labels}}} {value} {timestamp * 1000}\n".encode())
                if len(lines) >= batch_samples:
                    yield b"".join(lines)
                    lines.clear()
    if lines:
        yield b"".join(lines)


def incorrect_daily_rollups(metric: str, device: str, unit: str, start_day: int, end_day: int,
                            latest_day_samples: int) -> bytes:
    """Create count-complete but numerically wrong daily rollups for one gauge series."""
    labels = f'device="{device}",homemonitor_kind="gauge",homemonitor_unit="{unit}"'
    lines = []
    for day in range(start_day, end_day + 1):
        timestamp = day * 86400 * 1000
        count = latest_day_samples if day == end_day else 1
        for output, value in (("min", 999), ("max", 999), ("sum_samples", 999 * count), ("count_samples", count)):
            name = f"{metric}:24h_by_device_homemonitor_kind_homemonitor_unit_{output}"
            lines.append(f'{name}{{{labels}}} {value} {timestamp}\n')
    return "".join(lines).encode()


def graph_query_profiles(start_day: int, end_day: int) -> dict[str, tuple[datetime, datetime, int, int]]:
    """Return main, daily, and yearly graph ranges, widths, and minimum points."""
    end = datetime.fromtimestamp(end_day * 86400, timezone.utc)
    day_start = datetime.fromtimestamp((end_day - 1) * 86400, timezone.utc)
    year_start = datetime.fromtimestamp(start_day * 86400, timezone.utc)
    return {
        # The UI derives width from half the rendered chart width. This is a
        # conservative desktop main-view case.
        # The API enforces a five-minute minimum step for range graphs, so a
        # 24-hour main view returns at most 289 aligned points at this width.
        "main": (day_start, end, MAIN_GRAPH_WIDTH, DAY_GRAPH_POINTS),
        "day": (day_start, end, DAY_SAMPLES + 1, DAY_GRAPH_POINTS),
        # 366 points yield an exact 24-hour step over 365 days.
        "year": (year_start, end, DAILY_HISTORY_DAYS + 1, DAILY_HISTORY_DAYS),
    }


def validate_graph(body: bytes, expected_series: int, min_points: int, *, max_value: float | None = None) -> dict:
    data = json.loads(body)
    rows = data.get("data", {}).get("result")
    if data.get("status") != "success" or not isinstance(rows, list) or len(rows) != expected_series:
        raise ValueError(f"graph returned unexpected status or series count: {data.get('status')}, {len(rows) if isinstance(rows, list) else 'invalid'}")
    series_ids = [json.dumps(row.get("metric"), sort_keys=True) for row in rows]
    if any(identity == "null" for identity in series_ids) or len(set(series_ids)) != expected_series:
        raise ValueError("graph returned duplicate or missing series identities")
    stat_points = {name: 0 for name in ("min", "avg", "max")}
    for row in rows:
        for name in stat_points:
            points = row.get(name)
            if not isinstance(points, list) or len(points) < min_points:
                raise ValueError(f"graph {name} has fewer than {min_points} aligned points")
            observed = 0
            for point in points:
                if not isinstance(point, list) or len(point) != 2 or point[1] is None:
                    continue
                value = float(point[1])
                if not math.isfinite(value) or (max_value is not None and value > max_value):
                    raise ValueError(f"graph {name} contains a non-finite or out-of-range value")
                observed += 1
            if observed < min_points:
                raise ValueError(f"graph {name} has fewer than {min_points} non-null points for a series")
            stat_points[name] += observed
    if not all(stat_points.values()):
        raise ValueError("graph returned no non-null statistic points")
    return {"series": len(rows), "non_null_points_by_stat": stat_points, "response_bytes": len(body)}


def verify_active_series(vm_url: str, start_seconds: int, end_seconds: int) -> dict[str, int]:
    selector = '{__name__=~"hm_history_.*"}'
    params = urlencode({"match[]": selector, "start": str(start_seconds), "end": str(end_seconds)})
    body = request_bytes(vm_url + "/api/v1/series?" + params)
    result = json.loads(body)
    rows = result.get("data") if result.get("status") == "success" else None
    if not isinstance(rows, list):
        raise ValueError("VictoriaMetrics returned an invalid active-series response")
    identities = {(row.get("device"), row.get("__name__")) for row in rows if isinstance(row, dict)}
    expected = {
        (f"synthetic-{device:02d}", f"hm_history_{kind}_{'total_' if kind == 'counter' else ''}{series:03d}")
        for device in range(DEVICES)
        for kind in ("gauge", "counter")
        for series in range(SERIES_PER_DEVICE // 2)
    }
    if len(identities) != ACTIVE_SERIES or identities != expected:
        raise ValueError(f"VictoriaMetrics active-series mismatch: observed {len(identities)}, expected {ACTIVE_SERIES}")
    per_device: dict[str, int] = {}
    for device, _ in identities:
        per_device[device] = per_device.get(device, 0) + 1
    if len(per_device) != DEVICES or any(count != SERIES_PER_DEVICE for count in per_device.values()):
        raise ValueError("VictoriaMetrics did not retain 400 series for each synthetic device")
    return {"series": len(identities), "devices": len(per_device), "series_per_device": SERIES_PER_DEVICE}


def run(args) -> dict:
    vm_binary = Path(args.vm_binary).resolve()
    repo = Path(args.repo_root).resolve()
    root = Path(args.temp_root).resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    disk_before = free_bytes(root)
    if not vm_binary.is_file() or not os.access(vm_binary, os.X_OK):
        raise ValueError("VictoriaMetrics executable is missing")
    with tempfile.TemporaryDirectory(prefix="hm-history-query-", dir=root) as temporary:
        work = Path(temporary)
        os.chmod(work, 0o700)
        data_dir = work / "vm-data"
        data_dir.mkdir(mode=0o700)
        vm_port, api_port = reserve_ports()
        vm_url = f"http://127.0.0.1:{vm_port}"
        api_url = f"http://127.0.0.1:{api_port}"
        version = subprocess.run([str(vm_binary), "-version"], capture_output=True, text=True, timeout=15, check=True).stdout.strip()
        vm_args = [str(vm_binary), f"-storageDataPath={data_dir}", f"-httpListenAddr=127.0.0.1:{vm_port}",
                   "-retentionPeriod=2y", "-memory.allowedPercent=10", "-search.maxMemoryPerQuery=64MiB",
                   "-search.maxResponseSeries=200", "-search.maxPointsPerTimeseries=1500",
                   "-search.maxConcurrentRequests=4", "-search.latencyOffset=30s", "-search.disableCache",
                   "-search.disableAutoCacheReset"]
        log_file = (work / "vm.log").open("wb")
        vm = subprocess.Popen(vm_args, stdout=log_file, stderr=subprocess.STDOUT, start_new_session=True)
        api = None
        api_log = None
        try:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if vm.poll() is not None:
                    raise RuntimeError("disposable VictoriaMetrics exited before readiness")
                try:
                    request_bytes(vm_url + "/health")
                    break
                except Exception:
                    time.sleep(0.25)
            else:
                raise TimeoutError("disposable VictoriaMetrics did not become ready")

            end_day = int(time.time()) // 86400
            # Query complete UTC days ending at today's midnight, leaving the
            # active live day outside the historical fixture.
            end_seconds = end_day * 86400
            start_day = end_day - DAILY_HISTORY_DAYS
            metric = "hm_history_gauge_000"
            device = "synthetic-00"
            sample_count = 0
            batch_count = 0
            for payload in make_history(start_day, end_day, end_seconds):
                free_bytes(root)
                request_bytes(vm_url + "/api/v1/import/prometheus", payload, "text/plain; version=0.0.4")
                sample_count += payload.count(b"\n")
                batch_count += 1
                if batch_count % 100 == 0:
                    print(f"history batches={batch_count} samples={sample_count} free_bytes={free_bytes(root)}", file=sys.stderr, flush=True)
            expected_samples = ACTIVE_SERIES * (DAILY_HISTORY_DAYS + DAY_SAMPLES)
            if sample_count != expected_samples:
                raise ValueError(f"fixture generated {sample_count} samples; expected {expected_samples}")
            rollup_fixture = incorrect_daily_rollups(
                metric, device, "units", start_day, end_day, DAY_SAMPLES,
            )
            request_bytes(vm_url + "/api/v1/import/prometheus", rollup_fixture, "text/plain; version=0.0.4")
            rollup_sample_count = rollup_fixture.count(b"\n")
            # Every series has minute samples in the latest complete day;
            # keep this inventory request within a single daily indexDB.
            series_summary = verify_active_series(vm_url, end_seconds - 86400, end_seconds)
            print(f"active series verified={series_summary['series']}", file=sys.stderr, flush=True)

            if args.enable_query_cache:
                # VictoriaMetrics recommends disabling its rollup cache during
                # historical backfill. Restart on the same disposable data
                # path with a reset cache before measuring cached queries.
                stop(vm)
                cached_vm_args = query_vm_args(vm_args, True)
                log_file.close()
                log_file = (work / "vm.log").open("ab")
                vm = subprocess.Popen(cached_vm_args, stdout=log_file, stderr=subprocess.STDOUT,
                                      start_new_session=True)
                deadline = time.monotonic() + 20
                while time.monotonic() < deadline:
                    if vm.poll() is not None:
                        raise RuntimeError("cache-enabled disposable VictoriaMetrics exited before readiness")
                    try:
                        request_bytes(vm_url + "/health")
                        break
                    except Exception:
                        time.sleep(0.25)
                else:
                    raise TimeoutError("cache-enabled disposable VictoriaMetrics did not become ready")

            binary = work / "homemonitor"
            go_binary = find_go_binary()
            go_env = os.environ.copy()
            go_env.setdefault("HOME", str(Path.home()))
            build = subprocess.run([go_binary, "build", "-p", "2", "-o", str(binary), "./cmd/homemonitor"], cwd=repo,
                                   env=go_env, capture_output=True, text=True, timeout=120, check=False)
            if build.returncode:
                detail = (build.stderr or build.stdout).strip().splitlines()[-8:]
                raise RuntimeError("HomeMonitor API build failed: " + "\n".join(detail))
            hm_hash = digest(binary)
            hm_version = subprocess.run([go_binary, "version", "-m", str(binary)], capture_output=True, text=True,
                                        timeout=15, check=True).stdout
            revision = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True,
                                      timeout=10, check=True).stdout.strip()
            env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8",
                   "HOMEMONITOR_PROCESS_MODE": "api", "HOMEMONITOR_LISTEN_ADDR": f"127.0.0.1:{api_port}",
                   "HOMEMONITOR_VICTORIA_URL": vm_url, "HOMEMONITOR_WEB_DIR": str(work)}
            api_log = (work / "api.log").open("wb")
            api = subprocess.Popen([str(binary)], cwd=repo, env=env, stdout=api_log, stderr=subprocess.STDOUT,
                                   start_new_session=True)
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if api.poll() is not None:
                    raise RuntimeError("HomeMonitor API exited before readiness")
                try:
                    request_bytes(api_url + "/healthz")
                    break
                except Exception:
                    time.sleep(0.2)
            else:
                raise TimeoutError("HomeMonitor API did not become ready")

            # The dataset is historical backfill; wait beyond VM's query visibility offset.
            time.sleep(31)
            queries = graph_query_profiles(start_day, end_day)
            latencies: dict[str, list[float]] = {name: [] for name in queries}
            summaries = {}
            for name, (start, stop_at, width, minimum_points) in queries.items():
                params = urlencode({"metric": metric, "device": device, "from": start.isoformat().replace("+00:00", "Z"),
                                    "to": stop_at.isoformat().replace("+00:00", "Z"), "width": str(width), "kind": "gauge"})
                for iteration in range(REPETITIONS):
                    before = time.perf_counter()
                    response = request_bytes(api_url + "/api/v1/metrics?" + params)
                    elapsed = time.perf_counter() - before
                    latencies[name].append(elapsed)
                    summary = validate_graph(response, QUERY_SERIES, minimum_points,
                                             max_value=100 if name == "year" else None)
                    if iteration == REPETITIONS - 1:
                        summaries[name] = summary
                print(f"query profile completed={name}", file=sys.stderr, flush=True)

            query_summaries = {name: {**summarize_latencies(values), **summaries[name]}
                               for name, values in latencies.items()}
            latency_acceptance = {
                "main_p95_target_seconds": MAIN_P95_TARGET_SECONDS,
                "main_p95_pass": query_summaries["main"]["p95_seconds"] <= MAIN_P95_TARGET_SECONDS,
                "day_p95_target_seconds": DAY_P95_TARGET_SECONDS,
                "day_p95_pass": query_summaries["day"]["p95_seconds"] <= DAY_P95_TARGET_SECONDS,
                "year_p95_target_seconds": YEAR_P95_TARGET_SECONDS,
                "year_p95_pass": query_summaries["year"]["p95_seconds"] <= YEAR_P95_TARGET_SECONDS,
            }
            storage = victoria_storage_stats(vm_url, data_dir)
            return {
                "status": "pass" if all_latency_targets_pass(latency_acceptance) else "partial",
                "latency_acceptance": latency_acceptance,
                "synthetic": True, "stream_aggregation": False,
                "rollup_verification_fixture": "count-complete daily gauge rollups with forged 999 min/max/average; API must compare against raw",
                "workload": {"devices": DEVICES, "series": ACTIVE_SERIES, "samples": sample_count,
                             "additional_forged_rollup_samples": rollup_sample_count,
                             "verified_stored_series": series_summary,
                             "series_per_device": SERIES_PER_DEVICE,
                             "samples_per_series": DAILY_HISTORY_DAYS + DAY_SAMPLES,
                             "days_of_raw_history": DAILY_HISTORY_DAYS,
                             "samples_per_series_on_latest_day": DAY_SAMPLES,
                             "latest_day_period_seconds": 60,
                             "query_series": QUERY_SERIES,
                             "expected_latest_day_samples_per_second": ACTIVE_SERIES / 60,
                             "year_points_per_series_minimum": DAILY_HISTORY_DAYS,
                             "repetitions_per_query": REPETITIONS},
                "queries": query_summaries,
                "storage": storage,
                "environment": {"victoria_metrics_version": version, "victoria_metrics_sha256": digest(vm_binary),
                                "homemonitor_commit": revision, "homemonitor_sha256": hm_hash,
                                "homemonitor_build_metadata": hm_version.strip(),
                                "historical_backfill_cache_disabled": True,
                                "query_rollup_cache_enabled": args.enable_query_cache,
                                "rollup_cache_reset_after_backfill": args.enable_query_cache,
                                "cgroup": cgroup_stats(), "free_bytes_before": disk_before,
                                "free_bytes_after": free_bytes(root)},
                "limitations": ["All 9,600 series are loaded, but each API request selects one device and one metric; this is not a full A/B/C performance comparison.",
                                "Synthetic one-sample-per-day history is used outside the latest day; physical host I/O is unavailable."],
            }
        finally:
            stop(api)
            stop(vm)
            if api_log is not None:
                api_log.close()
            log_file.close()


def main() -> None:
    def handle_sigterm(signum, _frame):
        raise TimeoutError(f"probe received signal {signum}")

    signal.signal(signal.SIGTERM, handle_sigterm)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vm-binary", default="/usr/local/bin/victoria-metrics-prod")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--temp-root", default="/var/tmp")
    parser.add_argument("--enable-query-cache", action="store_true",
                        help="restart after historical backfill with VictoriaMetrics rollup cache enabled and reset")
    args = parser.parse_args()
    try:
        print(json.dumps(run(args), sort_keys=True))
    except Exception as exc:
        parser.exit(1, f"history query probe failed: {exc}\n")


if __name__ == "__main__":
    main()
