#!/usr/bin/env python3
"""Verify a full synthetic raw scrape through VictoriaMetrics native scraping."""

import argparse
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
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
EXPORT_LIMIT_BYTES = 128 << 20
EXPECTED_SCRAPE_SAMPLES = 24 * 400
MAX_SHORT_SCRAPES = 6
MAX_SOAK_SCRAPES = 76
PINNED_VM_SHA256 = "5018ff8b29c76a9cb798ddee9d0e7f191679c2b41498973039252a10381e2737"
PARITY_SPEC = importlib.util.spec_from_file_location(
    "parity_victoriametrics", Path(__file__).with_name("parity-victoriametrics.py")
)
parity = importlib.util.module_from_spec(PARITY_SPEC)
PARITY_SPEC.loader.exec_module(parity)


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def request_bytes(url: str, params: dict[str, str] | None = None, limit: int = EXPORT_LIMIT_BYTES) -> bytes:
    if params:
        url += "?" + urlencode(params)
    opener = build_opener(ProxyHandler({}), _NoRedirectHandler())
    with opener.open(Request(url), timeout=15) as response:
        if response.status != 200:
            raise RuntimeError(f"disposable loopback endpoint returned HTTP {response.status}")
        body = response.read(limit + 1)
    if len(body) > limit:
        raise RuntimeError("VictoriaMetrics raw export exceeded its 128 MiB limit")
    return body


def reserve_loopback_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def process_env() -> dict[str, str]:
    return {"PATH": "/usr/local/go/bin:/usr/bin:/bin", "LANG": "C.UTF-8"}


def stop(process: subprocess.Popen | None) -> None:
    if process is not None and process.poll() is None:
        process.terminate()
        process.wait(timeout=10)


def start_vm(vm_binary: Path, vm_data: Path, vm_port: int, config: Path, environment: dict[str, str], log) -> subprocess.Popen:
    return subprocess.Popen([
        str(vm_binary), f"-storageDataPath={vm_data}", f"-httpListenAddr=127.0.0.1:{vm_port}",
        "-retentionPeriod=30d", "-memory.allowedPercent=10", "-dedup.minScrapeInterval=1ms",
        f"-promscrape.config={config}",
    ], env=environment, stdout=log, stderr=subprocess.STDOUT)


def fixture_scrape_timestamps(log_path: Path) -> list[int]:
    timestamps = []
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        marker = "sample_timestamp_ms="
        if "fixture request path=/metrics " not in line or marker not in line:
            continue
        suffix = line.split(marker, 1)[1]
        raw = suffix.split(None, 1)[0]
        samples = suffix.split("samples=", 1)[1].split(None, 1)[0]
        burst = suffix.split("burst_samples=", 1)[1].split(None, 1)[0]
        if int(samples) != EXPECTED_SCRAPE_SAMPLES or int(burst) != 1:
            raise RuntimeError("fixture scrape did not emit the expected 9,600-sample profile")
        timestamps.append(int(raw))
    return sorted(set(timestamps))


def queue_report_from_timestamps(timestamps_ms: list[int]) -> dict:
    if not timestamps_ms:
        raise ValueError("synthetic fixture has not received a native scrape")
    times = [datetime.fromtimestamp(value / 1000, timezone.utc).isoformat().replace("+00:00", "Z") for value in timestamps_ms]
    devices = [f"synthetic-{index:02d}" for index in range(1, 25)]
    return {
        "samples_collected": len(timestamps_ms) * EXPECTED_SCRAPE_SAMPLES,
        "first_collection_times_utc": {device: times[0] for device in devices},
        "last_collection_times_utc": {device: times[-1] for device in devices},
        "collection_calls_by_device": {device: len(times) for device in devices},
    }


def validate_scrapes(scrapes: int, allow_long_soak: bool = False) -> None:
    if scrapes < 1 or scrapes > MAX_SOAK_SCRAPES:
        raise ValueError(f"scrapes must be between 1 and {MAX_SOAK_SCRAPES}")
    if scrapes > MAX_SHORT_SCRAPES and not allow_long_soak:
        raise ValueError("scrapes above 6 require --allow-long-soak and systemd supervision")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--vm-binary", default="/usr/local/bin/victoria-metrics-prod")
    parser.add_argument("--fixture-binary", type=Path, help="prebuilt homemonitor-benchmark-fixture executable")
    parser.add_argument("--repo-root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--temp-root", type=Path, default=Path("/var/tmp/homemonitor-native-scrape-probes"))
    parser.add_argument("--visibility-wait", type=int, default=31)
    parser.add_argument("--scrapes", type=int, default=1, help="expected complete native scrapes (up to 6 short, up to 76 with --allow-long-soak)")
    parser.add_argument("--allow-long-soak", action="store_true", help="allow more than 6 scrapes; run under systemd resource and time limits")
    parser.add_argument("--check-restart", action="store_true", help="restart VictoriaMetrics after the first scrape and verify persisted raw samples plus a new scrape")
    args = parser.parse_args()
    if not 31 <= args.visibility_wait <= 120:
        parser.error("visibility wait must be 31..120 seconds")
    try:
        validate_scrapes(args.scrapes, args.allow_long_soak)
    except ValueError as error:
        parser.error(str(error))
    if args.scrapes > MAX_SHORT_SCRAPES:
        cgroups = Path("/proc/self/cgroup").read_text(encoding="utf-8", errors="replace")
        if not any(".service" in line.split(":", 2)[-1] for line in cgroups.splitlines()):
            parser.error("long native scrape runs must execute inside a systemd service unit")
    if args.check_restart and args.scrapes != 1:
        parser.error("--check-restart is a separate short check and cannot be combined with --scrapes")

    repo = args.repo_root.resolve(strict=True)
    vm_binary = Path(args.vm_binary).resolve(strict=True)
    config = repo / "configs" / "benchmark" / "victoriametrics-scrape.yml"
    if not config.is_file() or sha256_file(vm_binary) != PINNED_VM_SHA256:
        parser.error("expected repository scrape config and pinned VictoriaMetrics v1.158.0 binary")
    if subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=repo, capture_output=True, text=True, check=True).stdout.strip():
        parser.error("run from a clean source tree so build metadata is reproducible")

    temp_root = args.temp_root.resolve()
    temp_root.mkdir(mode=0o700, parents=True, exist_ok=True)
    filesystem = subprocess.run(["findmnt", "-n", "-o", "FSTYPE", "--target", str(temp_root)], capture_output=True, text=True, check=True).stdout.strip()
    free_before = shutil.disk_usage(temp_root).free
    if filesystem in {"tmpfs", "ramfs"} or free_before < MIN_FREE_BYTES:
        parser.error("temporary root must be disk-backed and leave at least 2 GiB free")

    run = Path(tempfile.mkdtemp(prefix="run-", dir=temp_root))
    run.chmod(0o700)
    fixture_binary = args.fixture_binary.resolve(strict=True) if args.fixture_binary else run / "homemonitor-benchmark-fixture"
    environment = process_env()
    if args.fixture_binary is None:
        go_env = json.loads(subprocess.run(
            ["/usr/local/go/bin/go", "env", "-json", "GOPATH", "GOMODCACHE", "GOCACHE"],
            capture_output=True, text=True, check=True,
        ).stdout)
        build_env = {**environment, **go_env}
        build = subprocess.run(
            ["go", "build", "-o", str(fixture_binary), "./cmd/homemonitor-benchmark-fixture"],
            cwd=repo, env=build_env, capture_output=True, text=True, timeout=120,
        )
        if build.returncode:
            raise RuntimeError(f"synthetic fixture build failed: {build.stderr[-2000:]}")
    if not fixture_binary.is_file() or not os.access(fixture_binary, os.X_OK):
        parser.error("fixture binary must be executable")

    fixture_port = 19090
    try:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", fixture_port))
    except OSError as error:
        parser.error(f"fixture loopback port 19090 is unavailable: {error}")
    vm_port = reserve_loopback_port()
    vm_data = run / "vm-data"
    vm_data.mkdir(mode=0o700)
    fixture_log_path, vm_log_path = run / "fixture.log", run / "victoria-metrics.log"
    fixture_log = fixture_log_path.open("wb")
    vm_log = vm_log_path.open("wb")
    fixture = subprocess.Popen([
        str(fixture_binary), "serve", "--listen=127.0.0.1:19090", "--devices=24",
        "--gauges=200", "--counters=200", "--interval=60s",
    ], env=environment, stdout=fixture_log, stderr=subprocess.STDOUT)
    vm = None
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline:
            if fixture.poll() is not None:
                raise RuntimeError("synthetic fixture exited before readiness")
            try:
                request_bytes("http://127.0.0.1:19090/healthz", limit=1024)
                break
            except Exception:
                time.sleep(0.2)
        else:
            raise TimeoutError("synthetic fixture did not become ready")

        vm = start_vm(vm_binary, vm_data, vm_port, config, environment, vm_log)
        vm_url = f"http://127.0.0.1:{vm_port}"
        deadline = time.monotonic() + 100
        timestamps = []
        while time.monotonic() < deadline:
            if vm.poll() is not None:
                raise RuntimeError("VictoriaMetrics exited before the native scrape completed")
            try:
                request_bytes(vm_url + "/health", limit=1024)
                timestamps = fixture_scrape_timestamps(fixture_log_path)
                if timestamps:
                    break
            except Exception:
                pass
            time.sleep(0.5)
        else:
            raise TimeoutError("VictoriaMetrics did not scrape the synthetic target within 100 seconds")

        # Allow any scrape scheduled at the 60-second boundary to finish, then
        # wait through VictoriaMetrics' normal query visibility delay.
        last_seen = timestamps[-1]
        scrape_deadline = time.monotonic() + 75
        while time.monotonic() < scrape_deadline:
            time.sleep(1)
            current = fixture_scrape_timestamps(fixture_log_path)
            if current and current[-1] != last_seen:
                last_seen = current[-1]
                continue
            if current == timestamps:
                break
            timestamps = current
        if args.scrapes > 1:
            target_scrape_count = args.scrapes
            scrape_deadline = time.monotonic() + (target_scrape_count - len(timestamps)) * 60 + 100
            next_disk_check = time.monotonic()
            while time.monotonic() < scrape_deadline:
                if vm.poll() is not None:
                    raise RuntimeError("VictoriaMetrics exited during the native scrape run")
                if time.monotonic() >= next_disk_check:
                    if shutil.disk_usage(temp_root).free < MIN_FREE_BYTES:
                        raise RuntimeError("native scrape run stopped to preserve the 2 GiB free-space reserve")
                    next_disk_check = time.monotonic() + 5
                timestamps = fixture_scrape_timestamps(fixture_log_path)
                if len(timestamps) >= target_scrape_count:
                    break
                time.sleep(0.5)
            if len(timestamps) < target_scrape_count:
                raise TimeoutError(f"native scraper completed only {len(timestamps)} of {target_scrape_count} expected cycles")
        restart_result = {"performed": False}
        if args.check_restart:
            before_restart = fixture_scrape_timestamps(fixture_log_path)
            if not before_restart:
                raise ValueError("native scrape disappeared before the restart check")
            stop(vm)
            vm = None
            vm = start_vm(vm_binary, vm_data, vm_port, config, environment, vm_log)
            restart_deadline = time.monotonic() + 100
            after_restart = before_restart
            while time.monotonic() < restart_deadline:
                if vm.poll() is not None:
                    raise RuntimeError("VictoriaMetrics exited during the restart check")
                current = fixture_scrape_timestamps(fixture_log_path)
                if len(current) > len(before_restart):
                    after_restart = current
                    break
                time.sleep(0.5)
            else:
                raise TimeoutError("VictoriaMetrics did not resume native scraping within 100 seconds")
            restart_result = {
                "performed": True,
                "scrapes_before_restart": len(before_restart),
                "scrapes_after_restart": len(after_restart) - len(before_restart),
                "gap_between_scrapes_seconds": (after_restart[len(before_restart)] - before_restart[-1]) / 1000,
                "persistent_queue": False,
            }
        time.sleep(args.visibility_wait)
        timestamps = fixture_scrape_timestamps(fixture_log_path)
        report_basis = queue_report_from_timestamps(timestamps)
        start = min(timestamps) / 1000 - 1
        end = max(timestamps) / 1000 + 1
        export = request_bytes(vm_url + "/api/v1/export", {
            "match[]": '{__name__=~"hm_bench_.*"}', "start": f"{start:.3f}", "end": f"{end:.3f}",
        })
        parity_result = parity.parse_and_verify_export(export, report_basis)
        expected_samples = len(timestamps) * EXPECTED_SCRAPE_SAMPLES
        if parity_result["samples"] != expected_samples:
            raise ValueError("native scrape raw export sample count differs from fixture scrape count")

        build_info = subprocess.run(["/usr/local/go/bin/go", "version", "-m", str(fixture_binary)], capture_output=True, text=True, timeout=15, check=True).stdout.strip()
        source_commit = subprocess.run(["git", "rev-parse", "HEAD"], cwd=repo, capture_output=True, text=True, check=True).stdout.strip()
        vm_version = subprocess.run([str(vm_binary), "-version"], capture_output=True, text=True, check=True).stdout.strip()
        free_after = shutil.disk_usage(temp_root).free
        if free_after < MIN_FREE_BYTES:
            raise RuntimeError("native scrape run finished below the 2 GiB free-space reserve")
        result = {
            "status": "pass",
            "candidate": "C-native-scrape",
            "profile": {"devices": 24, "gauges_per_device": 200, "counters_per_device": 200, "active_series": EXPECTED_SCRAPE_SAMPLES, "scrape_interval_seconds": 60},
            "scrapes_observed": len(timestamps),
            "requested_scrapes": args.scrapes,
            "long_soak_allowed": args.allow_long_soak,
            "free_bytes_before": free_before,
            "free_bytes_after": free_after,
            "samples_expected_and_observed": expected_samples,
            "raw_parity": parity_result,
            "fixture_sample_timestamps_ms": timestamps,
            "victoria_metrics": {"version": vm_version, "sha256": sha256_file(vm_binary)},
            "fixture": {"source_commit": source_commit, "binary_sha256": sha256_file(fixture_binary), "build_metadata": build_info},
            "config_sha256": sha256_file(config),
            "probe_script_sha256": sha256_file(Path(__file__).resolve()),
            "query_visibility_wait_seconds": args.visibility_wait,
            "restart_check": restart_result,
            "stream_aggregation": False,
            "queue": "none in native scrape path",
            "production_or_active_dev_data_used": False,
            "physical_io_measured": False,
            "run_directory": str(run),
        }
        (run / "report.json").write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(json.dumps({"report": str(run / "report.json"), **result}, sort_keys=True))
        return 0
    finally:
        stop(vm)
        stop(fixture)
        fixture_log.close()
        vm_log.close()


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, RuntimeError, TimeoutError, ValueError, subprocess.SubprocessError) as error:
        raise SystemExit(str(error))
