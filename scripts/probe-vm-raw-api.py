#!/usr/bin/env python3
"""Check HomeMonitor raw gauge and reset-aware counter queries on disposable vmsingle."""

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


MIN_FREE_BYTES = 2 * 1024**3
MAX_RESPONSE_BYTES = 8 << 20
SAMPLE_OFFSETS_SECONDS = (-17 * 60, -16 * 60, -7 * 60, -2 * 60)


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def open_local(request: Request, timeout: float = 5):
    return build_opener(ProxyHandler({}), _NoRedirectHandler()).open(request, timeout=timeout)


def request_bytes(url: str, data: bytes | None = None, content_type: str | None = None, limit: int = MAX_RESPONSE_BYTES) -> bytes:
    headers = {"Content-Type": content_type} if content_type else {}
    with open_local(Request(url, data=data, headers=headers), timeout=10) as response:
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"isolated probe endpoint returned HTTP {response.status}")
        body = response.read(limit + 1)
    if len(body) > limit:
        raise RuntimeError("probe response exceeded its 8 MiB limit")
    return body


def reserve_two_loopback_ports() -> tuple[int, int]:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as first, socket.socket(socket.AF_INET, socket.SOCK_STREAM) as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def minimal_process_environment() -> dict[str, str]:
    return {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": os.environ.get("LANG", "C.UTF-8")}


def non_null_values(result: dict, key: str) -> list[float]:
    values = result.get(key)
    if not isinstance(values, list):
        return []
    output = []
    for point in values:
        if not isinstance(point, list) or len(point) != 2 or point[1] is None:
            continue
        try:
            value = float(point[1])
        except (TypeError, ValueError):
            continue
        if math.isfinite(value):
            output.append(value)
    return output


def has_leading_null(result: dict, key: str) -> bool:
    values = result.get(key)
    return (
        isinstance(values, list) and bool(values) and isinstance(values[0], list)
        and len(values[0]) == 2 and values[0][1] is None
    )


def validate_graph(body: bytes, kind: str) -> dict:
    response = json.loads(body)
    if response.get("status") != "success":
        raise ValueError(f"HomeMonitor {kind} graph query did not succeed")
    rows = response.get("data", {}).get("result")
    if not isinstance(rows, list) or len(rows) != 1:
        raise ValueError(f"HomeMonitor {kind} graph did not return exactly one series: {rows!r}")
    row = rows[0]
    if kind == "gauge":
        observed = {name: non_null_values(row, name) for name in ("min", "avg", "max")}
        for name, expected in (("min", 5), ("avg", 12.5), ("max", 20)):
            if not any(math.isclose(value, expected, rel_tol=1e-9, abs_tol=1e-9) for value in observed[name]):
                raise ValueError(f"raw gauge {name} did not contain the expected value")
            if not has_leading_null(row, name):
                raise ValueError(f"raw gauge {name} did not preserve the empty window as null")
        return {name: expected for name, expected in (("min", 5), ("avg", 12.5), ("max", 20))}
    observed = non_null_values(row, "avg")
    if not any(math.isclose(value, 18, rel_tol=1e-9, abs_tol=1e-9) for value in observed):
        raise ValueError("raw counter query did not produce the expected reset-aware increase")
    if not has_leading_null(row, "avg"):
        raise ValueError("raw counter query did not preserve the empty window as null")
    return {"increase": 18}


def incomplete_rollup_exposition(metric: str, device: str, unit: str, start_seconds: int) -> bytes:
    labels = f'device="{device}",homemonitor_kind="gauge",homemonitor_unit="{unit}"'
    lines = []
    for offset, value in ((60, 7), (360, 11), (480, 15), (660, 999)):
        lines.append(f'{metric}{{{labels}}} {value} {(start_seconds + offset) * 1000}')
    outputs = (
        ("min", 10), ("max", 20), ("sum_samples", 30), ("count_samples", 1),
    )
    for offset in range(0, 16 * 60, 5 * 60):
        timestamp = (start_seconds + offset) * 1000 - (1000 if offset == 0 else 0)
        for output, value in outputs:
            rollup = f"{metric}:5m_by_device_homemonitor_kind_homemonitor_unit_{output}"
            lines.append(f'{rollup}{{{labels}}} {value} {timestamp}')
    return ("\n".join(lines) + "\n").encode()


def validate_incomplete_rollup_fallback(body: bytes) -> dict:
    response = json.loads(body)
    rows = response.get("data", {}).get("result")
    if response.get("status") != "success" or not isinstance(rows, list) or len(rows) != 1:
        raise ValueError("HomeMonitor fallback graph did not return exactly one series")
    row = rows[0]
    expected = {"min": 7, "avg": 13, "max": 999}
    for name, value in expected.items():
        observed = non_null_values(row, name)
        if not any(math.isclose(point, value, rel_tol=1e-9, abs_tol=1e-9) for point in observed):
            raise ValueError(f"incomplete rollup was not replaced by raw {name} values")
    return {**expected, "incomplete_rollup_rejected": True}


def stop_process(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def run(args) -> dict:
    repo = Path(args.repo_root).resolve()
    vm_binary = Path(args.vm_binary).resolve()
    if not (repo / "cmd" / "homemonitor" / "main.go").is_file() or not vm_binary.is_file() or not os.access(vm_binary, os.X_OK):
        raise ValueError("repo root or VictoriaMetrics executable is invalid")
    temp_root = Path(args.temp_root).resolve()
    temp_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    if shutil.disk_usage(temp_root).free < MIN_FREE_BYTES:
        raise ValueError("at least 2 GiB must remain free before starting the raw API probe")

    with tempfile.TemporaryDirectory(prefix="hm-raw-api-", dir=temp_root) as raw_temp:
        work = Path(raw_temp)
        os.chmod(work, 0o700)
        vm_data = work / "vm-data"
        vm_data.mkdir(mode=0o700)
        vm_port, api_port = reserve_two_loopback_ports()
        vm_url = f"http://127.0.0.1:{vm_port}"
        api_url = f"http://127.0.0.1:{api_port}"
        vm_version = subprocess.run([str(vm_binary), "-version"], capture_output=True, text=True, timeout=15, check=False)
        if vm_version.returncode != 0 or not vm_version.stdout.strip():
            raise RuntimeError("could not read VictoriaMetrics version metadata")
        vm_sha = sha256_file(vm_binary)
        vm_args = [
            str(vm_binary), f"-storageDataPath={vm_data}", f"-httpListenAddr=127.0.0.1:{vm_port}",
            "-retentionPeriod=1d", "-memory.allowedPercent=10", "-search.maxMemoryPerQuery=64MiB",
            "-search.maxResponseSeries=200", "-search.maxPointsPerTimeseries=1500",
            "-search.maxConcurrentRequests=4", "-search.latencyOffset=30s", "-dedup.minScrapeInterval=1ms",
        ]
        vm_log = (work / "victoria-metrics.log").open("wb")
        vm = subprocess.Popen(vm_args, env=minimal_process_environment(), stdout=vm_log, stderr=subprocess.STDOUT, start_new_session=True)
        api = None
        api_log = None
        try:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if vm.poll() is not None:
                    raise RuntimeError("isolated VictoriaMetrics exited before becoming ready")
                try:
                    request_bytes(vm_url + "/health")
                    break
                except Exception:
                    time.sleep(0.25)
            else:
                raise TimeoutError("isolated VictoriaMetrics did not become ready")

            end_seconds = int(time.time() // 1200 * 1200)
            sample_times = [end_seconds + offset for offset in SAMPLE_OFFSETS_SECONDS]
            gauge_metric = "hm_raw_api_gauge_" + format(time.time_ns() & 0xFFFFFF, "06x")
            counter_metric = "hm_raw_api_counter_total_" + format(time.time_ns() & 0xFFFFFF, "06x")
            exposition = []
            for metric, kind, unit, values in (
                (gauge_metric, "gauge", "units", (10, 20, 5, 15)),
                (counter_metric, "counter", "items", (100, 110, 5, 8)),
            ):
                for timestamp, value in zip(sample_times, values, strict=True):
                    exposition.append(
                        f'{metric}{{device="synthetic-raw-api",homemonitor_kind="{kind}",homemonitor_unit="{unit}"}} '
                        f"{value} {timestamp * 1000}\n"
                    )
            request_bytes(vm_url + "/api/v1/import/prometheus", "".join(exposition).encode(), "text/plain; version=0.0.4")
            fallback_metric = "hm_rollup_fallback_" + format(time.time_ns() & 0xFFFFFF, "06x")
            fallback_device = "synthetic-rollup-fallback"
            request_bytes(
                vm_url + "/api/v1/import/prometheus",
                incomplete_rollup_exposition(fallback_metric, fallback_device, "units", end_seconds - 15 * 60),
                "text/plain; version=0.0.4",
            )
            # Respect the configured query visibility delay before calling the API.
            time.sleep(31)

            hm_binary = work / "homemonitor"
            build = subprocess.run(["go", "build", "-o", str(hm_binary), "./cmd/homemonitor"], cwd=repo, capture_output=True, text=True, timeout=120, check=False)
            if build.returncode != 0:
                raise RuntimeError("could not build HomeMonitor API probe binary")
            hm_sha = sha256_file(hm_binary)
            hm_build = subprocess.run(["go", "version", "-m", str(hm_binary)], capture_output=True, text=True, timeout=15, check=False)
            if hm_build.returncode != 0:
                raise RuntimeError("could not read HomeMonitor API build metadata")
            source_commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, timeout=10, check=False)
            if source_commit.returncode != 0:
                raise RuntimeError("could not identify the HomeMonitor source commit")
            env = minimal_process_environment()
            env.update({
                "HOMEMONITOR_PROCESS_MODE": "api", "HOMEMONITOR_LISTEN_ADDR": f"127.0.0.1:{api_port}",
                "HOMEMONITOR_VICTORIA_URL": vm_url, "HOMEMONITOR_WEB_DIR": str(work),
            })
            api_log = (work / "homemonitor-api.log").open("wb")
            api = subprocess.Popen([str(hm_binary)], cwd=repo, env=env, stdout=api_log, stderr=subprocess.STDOUT, start_new_session=True)
            deadline = time.monotonic() + 15
            last_probe_error = "none"
            while time.monotonic() < deadline:
                if api.poll() is not None:
                    raise RuntimeError("isolated HomeMonitor API exited before becoming ready")
                try:
                    request_bytes(api_url + "/healthz", limit=1024)
                    break
                except Exception as exc:
                    last_probe_error = str(exc)
                    time.sleep(0.2)
            else:
                api_log.flush()
                tail = (work / "homemonitor-api.log").read_text(errors="replace")[-1500:]
                raise TimeoutError(f"isolated HomeMonitor API did not become ready; last probe={last_probe_error}; log={tail!r}")

            from_time = datetime.fromtimestamp(end_seconds - 20 * 60, timezone.utc).isoformat().replace("+00:00", "Z")
            to_time = datetime.fromtimestamp(end_seconds, timezone.utc).isoformat().replace("+00:00", "Z")
            results = {}
            for kind, metric in (("gauge", gauge_metric), ("counter", counter_metric)):
                query = urlencode({"metric": metric, "device": "synthetic-raw-api", "from": from_time,
                                   "to": to_time, "width": "2", "kind": kind})
                body = request_bytes(api_url + "/api/v1/metrics?" + query)
                try:
                    results[kind] = validate_graph(body, kind)
                except ValueError as exc:
                    raise ValueError(f"{exc}; API range={from_time}..{to_time}") from exc

            fallback_from = datetime.fromtimestamp(end_seconds - 15 * 60, timezone.utc).isoformat().replace("+00:00", "Z")
            fallback_to = datetime.fromtimestamp(end_seconds, timezone.utc).isoformat().replace("+00:00", "Z")
            fallback_query = urlencode({
                "metric": fallback_metric, "device": fallback_device, "from": fallback_from,
                "to": fallback_to, "width": "4", "kind": "gauge",
            })
            try:
                rollup_fallback = validate_incomplete_rollup_fallback(
                    request_bytes(api_url + "/api/v1/metrics?" + fallback_query)
                )
            except ValueError as exc:
                raise ValueError(f"{exc}; fallback range={fallback_from}..{fallback_to}") from exc

            return {
                "status": "pass", "range": {"from": from_time, "to": to_time, "query_visibility_wait_seconds": 31},
                "samples_per_series": 4, "series": 2, "sample_offsets_seconds": SAMPLE_OFFSETS_SECONDS,
                "irregular_sampling": True, "leading_empty_window_preserved": True, "stream_aggregation": False,
                "expected_api_results": results,
                "incomplete_rollup_fallback": rollup_fallback,
                "victoria_metrics": {"version": vm_version.stdout.strip(), "sha256": vm_sha},
                "homemonitor": {"commit": source_commit.stdout.strip(), "binary_sha256": hm_sha,
                                "build_metadata": hm_build.stdout.strip()},
            }
        finally:
            stop_process(api)
            stop_process(vm)
            vm_log.close()
            if api_log is not None:
                api_log.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vm-binary", default="/usr/local/bin/victoria-metrics-prod")
    parser.add_argument("--repo-root", default=str(Path(__file__).resolve().parents[1]))
    parser.add_argument("--temp-root", default="/var/tmp")
    args = parser.parse_args()
    try:
        result = run(args)
    except Exception as exc:
        parser.exit(1, f"raw API probe failed: {exc}\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
