#!/usr/bin/env python3
"""Probe yearly graph behavior when daily rollups outlive raw samples."""

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time
from urllib.parse import urlencode
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

MIN_FREE_BYTES = 2 * 1024**3
METRIC = "hm_retention_probe_gauge"
DEVICE = "synthetic-retention"
UNIT = "units"
PINNED_VM_SHA256 = "5018ff8b29c76a9cb798ddee9d0e7f191679c2b41498973039252a10381e2737"
ROLLUP_VALUES = {"min": 1, "max": 9, "sum_samples": 7200, "count_samples": 1440}


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def local_request(url: str, data: bytes | None = None, limit: int = 8 << 20) -> tuple[int, bytes]:
    opener = build_opener(ProxyHandler({}), _NoRedirectHandler())
    headers = {"Content-Type": "text/plain; version=0.0.4"} if data is not None else {}
    try:
        response = opener.open(Request(url, data=data, headers=headers), timeout=15)
    except HTTPError as error:
        response = error
    with response:
        body = response.read(limit + 1)
        if len(body) > limit:
            raise RuntimeError("loopback response exceeded its byte limit")
        return response.code, body


def reserve_ports() -> tuple[int, int]:
    with socket.socket() as first, socket.socket() as second:
        first.bind(("127.0.0.1", 0))
        second.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1]


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def daily_rollup_rows(start: datetime, days: int) -> list[str]:
    rows = []
    for index in range(days + 1):
        timestamp_ms = int((start + timedelta(days=index)).timestamp() * 1000)
        labels = f'device="{DEVICE}",homemonitor_kind="gauge",homemonitor_unit="{UNIT}"'
        rows.extend(
            f"{METRIC}:24h_by_device_homemonitor_kind_homemonitor_unit_{output}{{{labels}}} {value} {timestamp_ms}"
            for output, value in ROLLUP_VALUES.items()
        )
    return rows


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def wait_ready(process: subprocess.Popen, url: str, timeout: int) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"disposable process exited before readiness: {url}")
        try:
            status, _ = local_request(url)
            if status == 200:
                return
        except Exception:
            time.sleep(0.2)
    raise TimeoutError(f"disposable process did not become ready: {url}")


def stop(process: subprocess.Popen | None) -> None:
    if process is not None and process.poll() is None:
        process.terminate()
        process.wait(timeout=10)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vm-binary", default="/usr/local/bin/victoria-metrics-prod")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--temp-root", type=Path, default=Path("/var/tmp/homemonitor-retained-rollup-probes"))
    parser.add_argument("--visibility-wait", type=int, default=31)
    args = parser.parse_args()
    if not 31 <= args.visibility_wait <= 120:
        parser.error("visibility wait must be 31..120 seconds")

    repo = args.repo_root.resolve(strict=True)
    vm_binary = Path(args.vm_binary).resolve(strict=True)
    temp_root = args.temp_root.resolve()
    if not vm_binary.is_file() or not os.access(vm_binary, os.X_OK):
        parser.error("VM binary must be an executable file")
    if sha256_file(vm_binary) != PINNED_VM_SHA256:
        parser.error("VictoriaMetrics binary SHA-256 does not match the recorded v1.158.0 release build")
    status = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=repo, capture_output=True, text=True, check=True)
    if status.stdout.strip():
        parser.error("run from a clean source tree so build metadata is reproducible")
    temp_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    filesystem = subprocess.run(["findmnt", "-n", "-o", "FSTYPE", "--target", str(temp_root)], capture_output=True, text=True, check=True).stdout.strip()
    if filesystem in {"tmpfs", "ramfs"}:
        parser.error("temporary root must be on a disk-backed filesystem")
    if shutil.disk_usage(temp_root).free < MIN_FREE_BYTES:
        parser.error("probe requires at least 2 GiB free space")

    run = Path(tempfile.mkdtemp(prefix="run-", dir=temp_root))
    run.chmod(0o700)
    vm_data = run / "vm-data"
    vm_data.mkdir(mode=0o700)
    vm_port, api_port = reserve_ports()
    vm_url = f"http://127.0.0.1:{vm_port}"
    api_url = f"http://127.0.0.1:{api_port}"
    go_environment = json.loads(subprocess.run(
        ["/usr/local/go/bin/go", "env", "-json", "GOPATH", "GOMODCACHE", "GOCACHE"],
        capture_output=True, text=True, check=True,
    ).stdout)
    environment = {"PATH": "/usr/local/go/bin:/usr/bin:/bin", "LANG": "C.UTF-8", **go_environment}
    vm_log = (run / "victoria-metrics.log").open("wb")
    vm = subprocess.Popen([
        str(vm_binary), f"-storageDataPath={vm_data}", f"-httpListenAddr=127.0.0.1:{vm_port}",
        "-retentionPeriod=400d", "-memory.allowedPercent=10",
    ], env=environment, stdout=vm_log, stderr=subprocess.STDOUT)
    api = None
    api_log = None
    try:
        wait_ready(vm, vm_url + "/health", 30)
        end = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
        start = end - timedelta(days=365)
        rows = daily_rollup_rows(start, 365)
        exposition = "\n".join(rows) + "\n"
        local_request(vm_url + "/api/v1/import/prometheus", exposition.encode())
        time.sleep(args.visibility_wait)
        visible_rollups = {}
        for output in ROLLUP_VALUES:
            metric_name = f"{METRIC}:24h_by_device_homemonitor_kind_homemonitor_unit_{output}"
            verify_query = urlencode({
                "query": f'count_over_time({{__name__="{metric_name}",device="{DEVICE}"}}[400d])',
            })
            _, verify_body = local_request(vm_url + "/api/v1/query?" + verify_query)
            verify_response = json.loads(verify_body)
            verify_rows = verify_response.get("data", {}).get("result", [])
            if verify_response.get("status") != "success" or not verify_rows:
                raise RuntimeError(f"VictoriaMetrics did not expose synthetic {output} rollups")
            count = float(verify_rows[0]["value"][1])
            if count != 366:
                raise RuntimeError(f"VictoriaMetrics exposed {count} {output} rollups; expected 366")
            visible_rollups[output] = int(count)

        hm_binary = run / "homemonitor"
        build = subprocess.run(["go", "build", "-o", str(hm_binary), "./cmd/homemonitor"], cwd=repo, env=environment, capture_output=True, text=True, timeout=120)
        if build.returncode:
            raise RuntimeError(f"HomeMonitor API build failed: {build.stderr[-2000:]}")
        build_info = subprocess.run(["go", "version", "-m", str(hm_binary)], capture_output=True, text=True, check=True).stdout
        git_commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True).stdout.strip()
        api_env = dict(environment)
        api_env.update({
            "HOMEMONITOR_PROCESS_MODE": "api",
            "HOMEMONITOR_LISTEN_ADDR": f"127.0.0.1:{api_port}",
            "HOMEMONITOR_VICTORIA_URL": vm_url,
            "HOMEMONITOR_WEB_DIR": str(run),
        })
        api_log = (run / "homemonitor-api.log").open("wb")
        api = subprocess.Popen([str(hm_binary)], cwd=repo, env=api_env, stdout=api_log, stderr=subprocess.STDOUT)
        wait_ready(api, api_url + "/healthz", 20)
        query = urlencode({
            "metric": METRIC, "device": DEVICE,
            "from": start.isoformat().replace("+00:00", "Z"),
            "to": end.isoformat().replace("+00:00", "Z"),
            "width": "2", "kind": "gauge",
        })
        http_status, response_body = local_request(api_url + "/api/v1/metrics?" + query)
        try:
            response = json.loads(response_body)
        except json.JSONDecodeError:
            response = {"status": "error", "error": response_body.decode("utf-8", errors="replace")}
        result = response.get("data", {}).get("result", [])
        non_null_points = sum(
            point[1] is not None
            for row in result
            for field in ("min", "avg", "max")
            for point in row.get(field, [])
        )
        vm_version = subprocess.run([str(vm_binary), "-version"], capture_output=True, text=True, check=True).stdout.strip()
        explicit_unavailable = (
            http_status == 503
            and "raw samples unavailable to verify retained rollups" in response.get("error", "")
            and not result
        )
        report = {
            "status": "explicitly_unavailable" if explicit_unavailable else "unexpected_result",
            "scenario": "yearly HomeMonitor graph with retained daily rollups and expired raw data",
            "window": {"from_utc": start.isoformat(), "to_utc": end.isoformat(), "days": 365, "requested_width": 2},
            "fixture": {
                "device": DEVICE, "metric": METRIC, "kind": "gauge", "unit": UNIT,
                "daily_buckets_inserted": 366, "raw_samples_inserted": 0,
                "rollup_rows_inserted": len(rows),
                "raw_absence_simulation": "rollups are retained by a 400d disposable instance; raw samples are omitted to simulate post-raw-retention history",
                "each_bucket": {"min": 1, "max": 9, "sum_samples": 7200, "count_samples": 1440},
                "exposition_sha256": sha256_text(exposition),
            },
            "victoria_metrics": {
                "version": vm_version, "sha256": sha256_file(vm_binary), "retention_period": "400d",
                "stream_aggregation": False, "storage_data_path": str(vm_data),
            },
            "homemonitor": {
                "source_commit": git_commit, "binary_sha256": sha256_file(hm_binary),
                "build_metadata": build_info.strip(), "mode": "api", "listen_address": "loopback",
            },
            "result": {
                "http_status": http_status, "api_status": response.get("status"),
                "result_series": len(result), "non_null_graph_points_across_min_avg_max": non_null_points,
                "victoria_metrics_daily_rollups_visible_by_output": visible_rollups,
                "observed_behavior": response.get("error", "API returned graph data"),
            },
            "query_visibility_wait_seconds": args.visibility_wait,
            "probe_script_sha256": sha256_file(Path(__file__).resolve()),
            "synthetic_only": True, "production_or_active_dev_data_used": False,
            "physical_io_measured": False, "run_directory": str(run),
        }
        report_path = run / "report.json"
        report_path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps({"report": str(report_path), **report}, sort_keys=True))
        return 0 if report["status"] == "explicitly_unavailable" else 1
    finally:
        stop(api)
        stop(vm)
        vm_log.close()
        if api_log is not None:
            api_log.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, TimeoutError, ValueError, subprocess.SubprocessError) as error:
        raise SystemExit(str(error))
