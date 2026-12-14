"""Exercise the built HomeMonitor process under a temporary systemd unit."""

from collections import Counter
from datetime import datetime, timezone
import grp
import hashlib
import http.server
import io
import json
import os
from pathlib import Path
import pwd
import shutil
import socket
import subprocess
import tarfile
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
import uuid
from unittest import mock
import deploy_update


REPO = Path(__file__).resolve().parents[1]


def runtime_tests_enabled():
    return os.environ.get("HOMEMONITOR_REQUIRE_SYSTEMD_RUNTIME") == "1"


class SystemdRuntimeGateTest(unittest.TestCase):
    def test_systemd_runtime_requires_explicit_opt_in(self):
        with mock.patch.dict(os.environ):
            os.environ.pop("HOMEMONITOR_REQUIRE_SYSTEMD_RUNTIME", None)
            self.assertFalse(runtime_tests_enabled())
        with mock.patch.dict(os.environ, {"HOMEMONITOR_REQUIRE_SYSTEMD_RUNTIME": "1"}):
            self.assertTrue(runtime_tests_enabled())
        with mock.patch.dict(os.environ, {"HOMEMONITOR_REQUIRE_SYSTEMD_RUNTIME": "true"}):
            self.assertFalse(runtime_tests_enabled())


def _write_synthetic_update_release(releases, name, port, response_code, *, stop_marker=None):
    release = releases / name
    release.mkdir(mode=0o755)
    stop_handler = ""
    if stop_marker is not None:
        stop_handler = (
            "import signal, os\n"
            "def fail_stop(_signal, _frame):\n"
            f"    fd = os.open({str(stop_marker)!r}, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)\n"
            "    os.write(fd, b'failed\\n')\n"
            "    os.fsync(fd)\n"
            "    os.close(fd)\n"
            "    os._exit(23)\n"
            "signal.signal(signal.SIGTERM, fail_stop)\n"
        )
    program = (
        "from http.server import BaseHTTPRequestHandler, HTTPServer\n"
        "import signal, os\n"
        f"CODE = {response_code}\n"
        + stop_handler
        + "class Handler(BaseHTTPRequestHandler):\n"
        "    def do_GET(self):\n"
        "        body = b'ok\\n' if CODE == 200 else b'unhealthy candidate\\n'\n"
        "        self.send_response(CODE)\n"
        "        self.send_header('Content-Length', str(len(body)))\n"
        "        self.end_headers()\n"
        "        self.wfile.write(body)\n"
        "    def log_message(self, *_args):\n"
        "        pass\n"
        f"HTTPServer(('127.0.0.1', {port}), Handler).serve_forever()\n"
    )
    binary = release / "homemonitor"
    binary.write_text(program, encoding="utf-8")
    binary.chmod(0o755)
    web = release / "web"
    web.mkdir(mode=0o755)
    (web / "index.html").write_text("synthetic\n", encoding="utf-8")
    (release / "COMPATIBILITY.json").write_text(
        json.dumps({"incident_journal": 1, "metric_queue": 1, "scheduler_state": 1}, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    manifest = {}
    for path in sorted(item for item in release.rglob("*") if item.is_file()):
        manifest[path.relative_to(release).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    (release / "SHA256SUMS.json").write_text(json.dumps(manifest, sort_keys=True) + "\n", encoding="utf-8")
    return release


def _start_synthetic_victoria_sink():
    class SinkHandler(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            self.rfile.read(int(self.headers.get("Content-Length", "0")))
            self.send_response(204)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, _format, *_args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SinkHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def close():
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)

    return f"http://127.0.0.1:{server.server_address[1]}", close


def _install_persistent_test_unit(unit, service_lines):
    unit_file = Path("/run/systemd/system") / unit
    if unit_file.exists():
        raise RuntimeError("randomized systemd test unit already exists")
    lines = [
        "[Unit]",
        "Description=Isolated HomeMonitor runtime test",
        "[Service]",
        *service_lines,
        "",
    ]
    unit_file.write_text("\n".join(lines), encoding="utf-8")
    unit_file.chmod(0o644)
    subprocess.run(["systemctl", "daemon-reload"], check=True, timeout=15)
    return unit_file


def _poller_control_status(socket_path):
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(1)
        connection.connect(str(socket_path))
        connection.sendall(b"GET /v1/status HTTP/1.1\r\nHost: homemonitor\r\nConnection: close\r\n\r\n")
        response = bytearray()
        content_length = None
        body_start = None
        while len(response) < 2 << 20:
            chunk = connection.recv(65536)
            if not chunk:
                break
            response.extend(chunk)
            if body_start is None and b"\r\n\r\n" in response:
                header, _, _ = response.partition(b"\r\n\r\n")
                body_start = len(header) + 4
                for line in header.split(b"\r\n"):
                    if line.lower().startswith(b"content-length:"):
                        content_length = int(line.split(b":", 1)[1].strip())
                if content_length is None:
                    raise RuntimeError("poller control response did not include Content-Length")
            if body_start is not None and len(response) >= body_start + content_length:
                break
        if body_start is None or content_length is None:
            raise RuntimeError("poller control response was incomplete")
        return json.loads(response[body_start:body_start + content_length])


class SystemdRuntimeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not runtime_tests_enabled():
            raise unittest.SkipTest("set HOMEMONITOR_REQUIRE_SYSTEMD_RUNTIME=1 to run transient systemd integration tests")
        if os.geteuid() != 0:
            raise RuntimeError("the required transient systemd test must run as root")
        cls.privileged = []
        missing = [name for name in ("systemd-run", "systemctl", "go") if shutil.which(name) is None]
        if missing:
            cls._unavailable("missing required tools: " + ", ".join(missing))
        manager = subprocess.run(
            cls.privileged + ["systemctl", "is-system-running"],
            text=True,
            capture_output=True,
            check=False,
        )
        manager_state = manager.stdout.strip()
        manager_is_usable = (
            manager_state == "running" and manager.returncode == 0
        ) or (
            manager_state == "degraded" and manager.returncode == 1
        )
        if not manager_is_usable:
            cls._unavailable("systemd system manager is not running")

    @classmethod
    def _unavailable(cls, reason):
        if runtime_tests_enabled():
            raise RuntimeError(reason)
        raise unittest.SkipTest(reason)

    def run_system(self, *args, check=True, **kwargs):
        return subprocess.run(self.privileged + list(args), check=check, **kwargs)

    def show(self, unit, prop):
        return subprocess.check_output(
            self.privileged + ["systemctl", "show", "--value", f"--property={prop}", unit],
            text=True,
        ).strip()

    def read_cgroup_file(self, path):
        try:
            return path.read_text().strip()
        except PermissionError:
            return subprocess.check_output(self.privileged + ["cat", str(path)], text=True).strip()

    def wait_ready(self, unit, url):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(url, timeout=0.5) as response:
                    if response.status == 200 and response.read().strip() == b"ok":
                        return
            except (OSError, TimeoutError):
                pass
            state = self.show(unit, "ActiveState")
            if state in ("failed", "inactive"):
                self.fail(f"transient HomeMonitor unit became {state} before readiness")
            time.sleep(0.1)
        self.fail("transient HomeMonitor unit did not serve /healthz")

    def wait_split_status(self, api_unit, poller_unit, url):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                with urllib.request.urlopen(url, timeout=0.5) as response:
                    status = json.loads(response.read())
                if (
                    response.status == 200
                    and isinstance(status, dict)
                    and isinstance(status.get("collectors"), dict)
                    and status.get("metric_queue") is not None
                ):
                    return status
            except (OSError, TimeoutError, ValueError):
                pass
            for unit in (api_unit, poller_unit):
                if self.show(unit, "ActiveState") in ("failed", "inactive"):
                    self.fail(f"split HomeMonitor unit {unit} stopped before status readiness")
            time.sleep(0.1)
        self.fail("split API did not return status from the poller control socket")

    def test_admin_config_save_works_in_hardened_service_state_directory(self):
        try:
            service_user = pwd.getpwnam("homemonitor")
        except KeyError:
            self.skipTest("the standard homemonitor service account is required")
        service_group = grp.getgrgid(service_user.pw_gid)
        with tempfile.TemporaryDirectory(prefix="homemonitor-admin-migration-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            legacy = root / "legacy-collectors.yaml"
            initial = (
                "collectors:\n"
                "  - id: self-process\n"
                "    module: self\n"
                "    target: home-monitor\n"
                "    interval: 30s\n"
                "    timeout: 5s\n"
            ).encode()
            legacy.write_bytes(initial)
            legacy.chmod(0o600)

            state_name = f"homemonitor-admin-{uuid.uuid4().hex}"
            state_dir = Path("/var/lib") / state_name
            state_dir.mkdir(mode=0o700)
            os.chown(state_dir, service_user.pw_uid, service_group.gr_gid)
            config_path = state_dir / "collectors.yaml"
            shutil.copyfile(legacy, config_path)
            os.chown(config_path, service_user.pw_uid, service_group.gr_gid)
            config_path.chmod(0o600)

            binary = root / "homemonitor"
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/homemonitor"], cwd=REPO, check=True)
            binary.chmod(0o755)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]
            victoria_url, close_victoria = _start_synthetic_victoria_sink()
            self.addCleanup(close_victoria)
            token = "synthetic-systemd-admin-token-0123456789"
            unit = f"homemonitor-admin-save-{uuid.uuid4().hex}.service"
            command = [
                "systemd-run", "--quiet", f"--unit={unit}", "--collect",
                "--setenv=HOMEMONITOR_PROCESS_MODE=all",
                f"--setenv=HOMEMONITOR_CONFIG={config_path}",
                f"--setenv=HOMEMONITOR_DATA_DIR={state_dir}",
                f"--setenv=HOMEMONITOR_VICTORIA_URL={victoria_url}",
                f"--setenv=HOMEMONITOR_LISTEN_ADDR=127.0.0.1:{port}",
                f"--setenv=HOMEMONITOR_ADMIN_TOKEN={token}",
                "--property=Type=simple", f"--property=User={service_user.pw_name}",
                f"--property=Group={service_group.gr_name}", "--property=Restart=no",
                "--property=TimeoutStopSec=15s", f"--property=StateDirectory={state_name}",
                "--property=StateDirectoryMode=0700", f"--property=ReadWritePaths={state_dir}",
                "--property=MemoryMax=256M", "--property=CPUQuota=50%",
                "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes",
                "--property=PrivateDevices=yes", "--property=ProtectSystem=strict",
                "--property=ProtectHome=yes", "--property=ProtectKernelTunables=yes",
                "--property=ProtectKernelModules=yes", "--property=ProtectControlGroups=yes",
                "--property=LockPersonality=yes", "--property=RestrictSUIDSGID=yes",
                "--property=RestrictRealtime=yes", "--property=CapabilityBoundingSet=",
                "--property=UMask=0077", str(binary),
            ]
            base_url = f"http://127.0.0.1:{port}"

            def request(path, method="GET", body=None):
                headers = {"Authorization": f"Bearer {token}"}
                if body is not None:
                    headers.update({
                        "Content-Type": "application/json",
                        "Origin": base_url,
                        "X-HomeMonitor-Request": "1",
                    })
                req = urllib.request.Request(
                    base_url + path,
                    data=json.dumps(body).encode() if body is not None else None,
                    headers=headers,
                    method=method,
                )
                with urllib.request.urlopen(req, timeout=2) as response:
                    self.assertEqual(response.status, 200)
                    return json.loads(response.read())

            try:
                self.run_system(*command)
                self.wait_ready(unit, base_url + "/healthz")
                self.assertEqual(self.show(unit, "ProtectSystem"), "strict")
                current = request("/api/v1/admin/config")
                changed = current["yaml"].replace("interval: 30s", "interval: 60s")
                self.assertNotEqual(changed, current["yaml"], "migration fixture inventory was not loaded")
                original_inode = config_path.stat().st_ino
                request("/api/v1/admin/config", method="PUT", body={"yaml": changed, "version": current["version"]})
                saved = config_path.read_text(encoding="utf-8")
                self.assertIn("interval: 1m0s", saved)
                info = config_path.stat()
                self.assertEqual(info.st_uid, service_user.pw_uid)
                self.assertEqual(info.st_gid, service_group.gr_gid)
                self.assertEqual(info.st_mode & 0o777, 0o600)
                self.assertNotEqual(info.st_ino, original_inode, "configuration was not atomically replaced")
                self.assertEqual(legacy.read_bytes(), initial, "legacy inventory was modified during migration")
            finally:
                self.run_system("systemctl", "stop", unit, check=False, capture_output=True, timeout=15)
                self.run_system("systemctl", "reset-failed", unit, check=False, capture_output=True)
                shutil.rmtree(state_dir, ignore_errors=True)
                self.assertFalse(state_dir.exists(), "temporary migration StateDirectory was not cleaned")

    def test_update_helper_rolls_back_unhealthy_release_under_transient_systemd(self):
        with tempfile.TemporaryDirectory(prefix="homemonitor-update-runtime-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            releases = root / "releases"
            releases.mkdir(mode=0o755)
            data_dir = root / "data"
            data_dir.mkdir(mode=0o700)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]

            unit = f"homemonitor-update-runtime-{uuid.uuid4().hex}.service"
            health_url = f"http://127.0.0.1:{port}/healthz"
            status_url = f"http://127.0.0.1:{port}/api/v1/status"

            previous = _write_synthetic_update_release(releases, "previous", port, 200)
            candidate = _write_synthetic_update_release(releases, "candidate", port, 503)
            (root / "current").symlink_to("releases/previous")
            unit_file = _install_persistent_test_unit(
                unit,
                [
                    "Type=simple", "User=nobody", "Group=nogroup", "Restart=no",
                    "TimeoutStopSec=5s", "MemoryMax=128M", "CPUQuota=25%",
                    "NoNewPrivileges=yes", "PrivateTmp=yes", "ProtectSystem=strict",
                    "ProtectHome=yes", "RuntimeMaxSec=120s",
                    f"ExecStart=/usr/bin/python3 {root / 'current' / 'homemonitor'}",
                ],
            )
            candidate_seen = threading.Event()

            def healthy(url):
                try:
                    with urllib.request.urlopen(url, timeout=0.5) as response:
                        return response.status == 200 and response.read(64).strip() == b"ok"
                except urllib.error.HTTPError as exc:
                    if exc.code == 503 and (root / "current").resolve() == candidate:
                        candidate_seen.set()
                    return False
                except (OSError, TimeoutError):
                    return False

            try:
                self.run_system("systemctl", "start", unit, timeout=15)
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline and not healthy(health_url):
                    if self.show(unit, "ActiveState") in ("failed", "inactive"):
                        self.fail("previous synthetic release stopped before initial readiness")
                    time.sleep(0.1)
                self.assertTrue(healthy(health_url), "previous synthetic release did not become ready")

                with mock.patch.object(deploy_update, "HOME_MONITOR_SERVICES", frozenset({unit})):
                    with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
                        deploy_update.update_release(
                            root, candidate, unit, health_url, status_url, timeout=1,
                            config_path="synthetic-config.yaml", data_dir=str(data_dir), minimum_free_bytes=0,
                            health_check=healthy, status_check=healthy,
                            candidate_check=lambda *_args: True,
                        )
                self.assertTrue(candidate_seen.is_set(), "candidate release was not observed before rollback")
                self.assertEqual((root / "current").resolve(), previous)
                self.assertTrue(healthy(health_url), "previous synthetic release did not recover after rollback")
            finally:
                try:
                    self.run_system("systemctl", "stop", unit, check=False, capture_output=True, timeout=15)
                except (OSError, subprocess.TimeoutExpired):
                    pass
                try:
                    state = self.show(unit, "ActiveState")
                except (OSError, subprocess.CalledProcessError):
                    state = "unknown"
                if state not in ("", "inactive", "failed"):
                    preserved = root.with_name(root.name + "-preserved")
                    root.rename(preserved)
                    self.fail(f"synthetic update unit state={state}; preserved its install directory")
                self.run_system("systemctl", "reset-failed", unit, check=False, capture_output=True)
                unit_file.unlink(missing_ok=True)
                self.run_system("systemctl", "daemon-reload", check=False, capture_output=True)

    def test_update_helper_rolls_back_when_old_process_fails_during_restart(self):
        with tempfile.TemporaryDirectory(prefix="homemonitor-update-stop-runtime-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            releases = root / "releases"
            releases.mkdir(mode=0o755)
            data_dir = root / "data"
            data_dir.mkdir(mode=0o700)
            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]

            unit = f"homemonitor-update-stop-runtime-{uuid.uuid4().hex}.service"
            state_name = f"homemonitor-update-stop-{uuid.uuid4().hex}"
            state_dir = Path("/var/lib") / state_name
            stop_marker = state_dir / "failed-stop.log"
            self.assertFalse(state_dir.exists(), "randomized transient StateDirectory already exists")
            health_url = f"http://127.0.0.1:{port}/healthz"
            status_url = f"http://127.0.0.1:{port}/api/v1/status"
            previous = _write_synthetic_update_release(releases, "previous", port, 200, stop_marker=stop_marker)
            candidate = _write_synthetic_update_release(releases, "candidate", port, 200)
            (root / "current").symlink_to("releases/previous")
            unit_file = _install_persistent_test_unit(
                unit,
                [
                    "Type=simple", "User=nobody", "Group=nogroup", "Restart=no",
                    "TimeoutStopSec=5s", "MemoryMax=128M", "CPUQuota=25%",
                    "NoNewPrivileges=yes", "PrivateTmp=yes", "ProtectSystem=strict",
                    "ProtectHome=yes", "RuntimeMaxSec=120s",
                    f"StateDirectory={state_name}", "StateDirectoryMode=0700", f"ReadWritePaths={state_dir}",
                    f"ExecStart=/usr/bin/python3 {root / 'current' / 'homemonitor'}",
                ],
            )
            restart_results = []

            def runner(args, **kwargs):
                result = subprocess.run(args, **kwargs)
                restart_results.append(result.returncode)
                return result

            def healthy(url):
                try:
                    with urllib.request.urlopen(url, timeout=0.5) as response:
                        return response.status == 200 and response.read(64).strip() == b"ok"
                except (OSError, TimeoutError):
                    return False

            try:
                self.run_system("systemctl", "start", unit, timeout=15)
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline and not healthy(health_url):
                    if self.show(unit, "ActiveState") in ("failed", "inactive"):
                        self.fail("previous synthetic release stopped before initial readiness")
                    time.sleep(0.1)
                self.assertTrue(healthy(health_url), "previous synthetic release did not become ready")

                with mock.patch.object(deploy_update, "HOME_MONITOR_SERVICES", frozenset({unit})):
                    with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
                        deploy_update.update_release(
                            root, candidate, unit, health_url, status_url, timeout=1,
                            config_path="synthetic-config.yaml", data_dir=str(data_dir), minimum_free_bytes=0,
                            runner=runner, health_check=healthy, status_check=healthy,
                            candidate_check=lambda *_args: True,
                        )
                self.assertTrue(stop_marker.is_file(), "previous process did not execute its failing stop handler")
                self.assertEqual(stop_marker.read_text(encoding="ascii"), "failed\n")
                self.assertEqual(
                    restart_results[0], 0,
                    "systemctl stop should complete even when the process exits unsuccessfully; updater must inspect Result",
                )
                self.assertGreaterEqual(len(restart_results), 2, "updater did not restart the previous release")
                self.assertEqual(restart_results[1], 0, f"previous release restart failed: {restart_results}")
                self.assertEqual((root / "current").resolve(), previous)
                self.assertTrue(healthy(health_url), "previous synthetic release did not recover after rollback")
            finally:
                try:
                    self.run_system("systemctl", "stop", unit, check=False, capture_output=True, timeout=15)
                except (OSError, subprocess.TimeoutExpired):
                    pass
                try:
                    state = self.show(unit, "ActiveState")
                except (OSError, subprocess.CalledProcessError):
                    state = "unknown"
                if state not in ("", "inactive", "failed"):
                    preserved = root.with_name(root.name + "-preserved")
                    root.rename(preserved)
                    self.fail(f"synthetic update unit state={state}; preserved its install directory")
                self.run_system("systemctl", "reset-failed", unit, check=False, capture_output=True)
                unit_file.unlink(missing_ok=True)
                self.run_system("systemctl", "daemon-reload", check=False, capture_output=True)
                if state_dir.exists():
                    shutil.rmtree(state_dir)

    def test_api_and_poller_restart_independently(self):
        with tempfile.TemporaryDirectory(prefix="homemonitor-split-runtime-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            web_dir = root / "web"
            web_dir.mkdir(mode=0o755)
            binary = root / "homemonitor"
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/homemonitor"], cwd=REPO, check=True)
            binary.chmod(0o755)

            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]

            try:
                poller_user = pwd.getpwnam("nobody")
                api_user = pwd.getpwnam("daemon")
            except KeyError:
                self.skipTest("distinct nobody and daemon service accounts are required")
            if poller_user.pw_uid == api_user.pw_uid:
                self.skipTest("poller and API runtime accounts must be distinct")
            poller_group = grp.getgrgid(poller_user.pw_gid)
            api_group = grp.getgrgid(api_user.pw_gid)
            poller_group_name = poller_group.gr_name
            api_group_name = api_group.gr_name
            if poller_group.gr_gid == api_group.gr_gid:
                self.skipTest("distinct poller and API primary groups are required")
            state_name = f"homemonitor-split-{uuid.uuid4().hex}"
            runtime_name = f"homemonitor-control-{uuid.uuid4().hex}"
            state_dir = Path("/var/lib") / state_name
            runtime_dir = Path("/run") / runtime_name
            socket_path = runtime_dir / "control.sock"
            self.assertFalse(state_dir.exists(), "randomized transient StateDirectory already exists")
            self.assertFalse(runtime_dir.exists(), "randomized transient RuntimeDirectory already exists")

            poller = f"homemonitor-poller-runtime-{uuid.uuid4().hex}.service"
            api_unit = f"homemonitor-api-runtime-{uuid.uuid4().hex}.service"
            status_url = f"http://127.0.0.1:{port}/api/v1/status"
            victoria_url, close_victoria = _start_synthetic_victoria_sink()
            self.addCleanup(close_victoria)
            hardening = [
                "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes", "--property=PrivateDevices=yes",
                "--property=ProtectSystem=strict", "--property=ProtectHome=yes",
                "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
                "--property=ProtectControlGroups=yes", "--property=LockPersonality=yes",
                "--property=RestrictSUIDSGID=yes", "--property=RestrictRealtime=yes",
                "--property=CapabilityBoundingSet=", "--property=UMask=0077",
            ]
            poller_command = [
                "systemd-run", "--quiet", f"--unit={poller}", "--collect",
                "--setenv=HOMEMONITOR_PROCESS_MODE=poller", "--setenv=HOMEMONITOR_CONFIG=",
                f"--setenv=HOMEMONITOR_DATA_DIR={state_dir}",
                f"--setenv=HOMEMONITOR_VICTORIA_URL={victoria_url}",
                f"--setenv=HOMEMONITOR_CONTROL_SOCKET={socket_path}",
                "--property=Type=simple", f"--property=User={poller_user.pw_name}", f"--property=Group={poller_group_name}",
                "--property=Restart=on-failure", "--property=RestartSec=1s", "--property=TimeoutStopSec=15s",
                f"--property=StateDirectory={state_name}", "--property=StateDirectoryMode=0700",
                f"--property=RuntimeDirectory={runtime_name}", "--property=RuntimeDirectoryMode=0750",
                f"--property=ReadWritePaths={state_dir}", "--property=MemoryMax=256M", "--property=CPUQuota=50%",
                *hardening, str(binary),
            ]
            api_command = [
                "systemd-run", "--quiet", f"--unit={api_unit}", "--collect",
                "--setenv=HOMEMONITOR_PROCESS_MODE=api", "--setenv=HOMEMONITOR_CONFIG=",
                f"--setenv=HOMEMONITOR_VICTORIA_URL={victoria_url}",
                f"--setenv=HOMEMONITOR_CONTROL_SOCKET={socket_path}",
                f"--setenv=HOMEMONITOR_LISTEN_ADDR=127.0.0.1:{port}",
                f"--setenv=HOMEMONITOR_WEB_DIR={web_dir}",
                "--property=Type=simple", f"--property=User={api_user.pw_name}", f"--property=Group={api_group_name}",
                f"--property=SupplementaryGroups={poller_group_name}",
                "--property=Restart=on-failure", "--property=RestartSec=1s", "--property=TimeoutStopSec=15s",
                "--property=MemoryMax=128M", "--property=CPUQuota=25%", *hardening, str(binary),
            ]
            try:
                self.run_system(*poller_command)
                deadline = time.monotonic() + 10
                while time.monotonic() < deadline and not socket_path.exists():
                    if self.show(poller, "ActiveState") in ("failed", "inactive"):
                        self.fail("poller stopped before creating its control socket")
                    time.sleep(0.1)
                self.assertTrue(socket_path.exists(), "poller control socket was not created")
                socket_info = socket_path.stat()
                self.assertEqual(socket_info.st_mode & 0o777, 0o660)
                self.assertEqual(socket_info.st_gid, poller_group.gr_gid)
                self.run_system(*api_command)
                self.wait_split_status(api_unit, poller, status_url)
                poller_invocation = self.show(poller, "InvocationID")
                api_invocation = self.show(api_unit, "InvocationID")

                self.run_system("systemctl", "restart", poller)
                self.wait_split_status(api_unit, poller, status_url)
                self.assertNotEqual(poller_invocation, self.show(poller, "InvocationID"))
                self.assertEqual(api_invocation, self.show(api_unit, "InvocationID"))

                poller_invocation = self.show(poller, "InvocationID")
                self.run_system("systemctl", "restart", api_unit)
                self.wait_split_status(api_unit, poller, status_url)
                self.assertEqual(poller_invocation, self.show(poller, "InvocationID"))
                self.assertNotEqual(api_invocation, self.show(api_unit, "InvocationID"))
            finally:
                self.run_system("systemctl", "stop", api_unit, check=False, capture_output=True)
                self.run_system("systemctl", "stop", poller, check=False, capture_output=True)
                self.run_system("systemctl", "reset-failed", api_unit, check=False, capture_output=True)
                self.run_system("systemctl", "reset-failed", poller, check=False, capture_output=True)
                if state_dir.exists():
                    shutil.rmtree(state_dir)
                if runtime_dir.exists():
                    shutil.rmtree(runtime_dir)
                self.assertFalse(state_dir.exists(), "temporary poller StateDirectory was not cleaned")
                self.assertFalse(runtime_dir.exists(), "temporary poller RuntimeDirectory was not cleaned")

    def test_atomic_inventory_reload_keeps_collection_running(self):
        with tempfile.TemporaryDirectory(prefix="homemonitor-reload-runtime-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            config_path = root / "collectors.yaml"
            binary = root / "homemonitor"
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/homemonitor"], cwd=REPO, check=True)
            binary.chmod(0o755)

            try:
                service_user = pwd.getpwnam("nobody")
                service_group = grp.getgrgid(service_user.pw_gid)
            except KeyError:
                self.skipTest("the nobody service account is required")

            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]

            request_counts = Counter()
            request_lock = threading.Lock()

            class SourceHandler(http.server.BaseHTTPRequestHandler):
                def do_GET(self):
                    with request_lock:
                        request_counts[self.path] += 1
                    body = b'{"data":{"value":7}}\n'
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

                def log_message(self, *_args):
                    pass

            source = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SourceHandler)
            source_thread = threading.Thread(target=source.serve_forever, daemon=True)
            source_thread.start()
            self.addCleanup(source.server_close)
            self.addCleanup(source.shutdown)
            self.addCleanup(source_thread.join, 2)

            def inventory(endpoint):
                return (
                    "collectors:\n"
                    "  - id: reload-probe\n"
                    "    module: http_json\n"
                    "    target: synthetic-reload-source\n"
                    f"    endpoint: http://127.0.0.1:{source.server_address[1]}{endpoint}\n"
                    "    metrics:\n"
                    "      - name: synthetic_reload_value\n"
                    "        unit: count\n"
                    "        kind: gauge\n"
                    "        path: data.value\n"
                    "    interval: 5s\n"
                    "    timeout: 2s\n"
                ).encode()

            def atomic_replace(payload):
                candidate = root / f"collectors-{uuid.uuid4().hex}.yaml"
                fd = os.open(candidate, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                try:
                    os.write(fd, payload)
                    os.fchown(fd, service_user.pw_uid, service_user.pw_gid)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                os.replace(candidate, config_path)
                directory_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)

            atomic_replace(inventory("/first"))
            state_name = f"homemonitor-reload-{uuid.uuid4().hex}"
            state_dir = Path("/var/lib") / state_name
            unit = f"homemonitor-reload-{uuid.uuid4().hex}.service"
            self.assertFalse(state_dir.exists(), "randomized reload StateDirectory already exists")
            status_url = f"http://127.0.0.1:{port}/api/v1/status"
            victoria_url, close_victoria = _start_synthetic_victoria_sink()
            self.addCleanup(close_victoria)
            hardening = [
                "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes", "--property=PrivateDevices=yes",
                "--property=ProtectSystem=strict", "--property=ProtectHome=yes",
                "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
                "--property=ProtectControlGroups=yes", "--property=LockPersonality=yes",
                "--property=RestrictSUIDSGID=yes", "--property=RestrictRealtime=yes",
                "--property=CapabilityBoundingSet=", "--property=UMask=0077",
            ]
            command = [
                "systemd-run", "--quiet", f"--unit={unit}", "--collect",
                "--setenv=HOMEMONITOR_PROCESS_MODE=all",
                f"--setenv=HOMEMONITOR_CONFIG={config_path}",
                f"--setenv=HOMEMONITOR_DATA_DIR={state_dir}",
                f"--setenv=HOMEMONITOR_VICTORIA_URL={victoria_url}",
                f"--setenv=HOMEMONITOR_LISTEN_ADDR=127.0.0.1:{port}",
                "--property=Type=simple", f"--property=User={service_user.pw_name}",
                f"--property=Group={service_group.gr_name}", "--property=Restart=on-failure",
                "--property=RestartSec=1s", "--property=TimeoutStopSec=15s",
                f"--property=StateDirectory={state_name}", "--property=StateDirectoryMode=0700",
                f"--property=ReadWritePaths={state_dir}", "--property=MemoryMax=256M", "--property=CPUQuota=50%",
                *hardening, str(binary),
            ]

            def read_status():
                with urllib.request.urlopen(status_url, timeout=1) as response:
                    self.assertEqual(response.status, 200)
                    return json.loads(response.read())

            def wait_for_count(path, minimum, timeout=15):
                deadline = time.monotonic() + timeout
                while time.monotonic() < deadline:
                    with request_lock:
                        count = request_counts[path]
                    if count >= minimum:
                        return count
                    if self.show(unit, "ActiveState") in ("failed", "inactive"):
                        self.fail(f"reload probe service stopped before collecting {path}")
                    time.sleep(0.1)
                self.fail(f"reload probe did not collect {path} {minimum} times")

            try:
                self.run_system(*command)
                self.wait_ready(unit, f"http://127.0.0.1:{port}/healthz")
                wait_for_count("/first", 2)
                first_status = read_status()["collectors"]["reload-probe"]
                self.assertEqual(first_status["failures"], 0)
                self.assertGreater(first_status["sample_count"], 0)

                atomic_replace(inventory("/second"))
                wait_for_count("/second", 2, timeout=20)
                time.sleep(1)
                second_status = read_status()["collectors"]["reload-probe"]
                self.assertEqual(second_status["failures"], 0)
                self.assertEqual(second_status["missed_runs"], 0)
                with request_lock:
                    old_count = request_counts["/first"]
                    second_count = request_counts["/second"]

                atomic_replace(b"collectors: [invalid\n")
                wait_for_count("/second", second_count + 2, timeout=30)
                self.assertEqual(read_status()["collectors"]["reload-probe"]["failures"], 0)
                with request_lock:
                    self.assertEqual(request_counts["/first"], old_count, "old inventory kept collecting after reload")
                    self.assertGreaterEqual(request_counts["/second"], second_count + 2)

                atomic_replace(inventory("/third"))
                wait_for_count("/third", 2, timeout=20)
                final = read_status()
                collector = final["collectors"]["reload-probe"]
                self.assertEqual(collector["failures"], 0)
                self.assertEqual(collector["missed_runs"], 0)
                queue = final["metric_queue"]
                self.assertEqual(queue["dropped_batches"], 0)
                self.assertFalse(queue["uncertain"])
                self.assertFalse(collector["storage_error"])
                drain_deadline = time.monotonic() + 10
                while (queue["pending_batches"] != 0 or queue["pending_bytes"] != 0) and time.monotonic() < drain_deadline:
                    time.sleep(0.1)
                    queue = read_status()["metric_queue"]
                self.assertEqual(queue["pending_batches"], 0)
                self.assertEqual(queue["pending_bytes"], 0)
                self.assertFalse(queue["last_delivery_error"])
            finally:
                self.run_system("systemctl", "stop", unit, check=False, capture_output=True, timeout=15)
                self.run_system("systemctl", "reset-failed", unit, check=False, capture_output=True)
                if state_dir.exists():
                    shutil.rmtree(state_dir)
                self.assertFalse(state_dir.exists(), "temporary reload StateDirectory was not cleaned")

    def test_poller_replays_persisted_metric_batch_after_restart(self):
        try:
            outage_seconds = int(os.environ.get("HOMEMONITOR_TEST_VM_OUTAGE_SECONDS", "0"))
        except ValueError:
            self.fail("HOMEMONITOR_TEST_VM_OUTAGE_SECONDS must be an integer")
        if not 0 <= outage_seconds <= 300:
            self.fail("HOMEMONITOR_TEST_VM_OUTAGE_SECONDS must be between 0 and 300")
        state = {"accept": True, "attempts": [], "successes": []}
        state_lock = threading.Lock()

        class FakeVictoriaHandler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path != "/source":
                    self.send_error(404)
                    return
                body = b'{"data":{"value":17}}'
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                with state_lock:
                    accepts = state["accept"]
                    state["attempts"].append(body)
                    if accepts:
                        state["successes"].append(body)
                self.send_response(204 if accepts else 503)
                self.send_header("Content-Length", "0")
                self.end_headers()

            def log_message(self, _format, *_args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), FakeVictoriaHandler)
        server_thread = threading.Thread(target=server.serve_forever, daemon=True)
        server_thread.start()

        def close_server():
            server.shutdown()
            server.server_close()
            server_thread.join(timeout=2)

        self.addCleanup(close_server)
        port = server.server_address[1]
        try:
            poller_user = pwd.getpwnam("nobody")
        except KeyError:
            self.skipTest("the nobody service account is required")
        poller_group = grp.getgrgid(poller_user.pw_gid).gr_name

        with tempfile.TemporaryDirectory(prefix="homemonitor-queue-replay-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            config = root / "collectors.yaml"
            config.write_text(
                "collectors:\n"
                "  - id: synthetic-http\n"
                "    module: http_json\n"
                "    target: synthetic-device\n"
                f"    endpoint: http://127.0.0.1:{port}/source\n"
                "    metrics:\n"
                "      - name: synthetic_queue_replay_value\n"
                "        unit: count\n"
                "        kind: gauge\n"
                "        path: data.value\n"
                "    interval: 5s\n"
                "    timeout: 2s\n",
                encoding="utf-8",
            )
            os.chown(config, poller_user.pw_uid, poller_user.pw_gid)
            config.chmod(0o600)
            binary = root / "homemonitor"
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/homemonitor"], cwd=REPO, check=True)
            binary.chmod(0o755)

            state_name = f"homemonitor-queue-replay-{uuid.uuid4().hex}"
            runtime_name = f"homemonitor-queue-runtime-{uuid.uuid4().hex}"
            unit = f"homemonitor-queue-replay-{uuid.uuid4().hex}.service"
            data_dir = Path("/var/lib") / state_name
            runtime_dir = Path("/run") / runtime_name
            control_socket = runtime_dir / "control.sock"
            self.assertFalse(data_dir.exists(), "randomized queue replay StateDirectory already exists")
            self.assertFalse(runtime_dir.exists(), "randomized queue replay RuntimeDirectory already exists")

            unit_file = _install_persistent_test_unit(
                unit,
                [
                    "Type=simple", f"User={poller_user.pw_name}", f"Group={poller_group}",
                    "Restart=no", "TimeoutStartSec=30s", "TimeoutStopSec=15s",
                    f"StateDirectory={state_name}", "StateDirectoryMode=0700",
                    f"RuntimeDirectory={runtime_name}", "RuntimeDirectoryMode=0750",
                    f"ReadWritePaths={data_dir}", "MemoryMax=256M", "CPUQuota=50%",
                    "NoNewPrivileges=yes", "PrivateTmp=yes", "PrivateDevices=yes",
                    "ProtectSystem=strict", "ProtectHome=yes", "ProtectKernelTunables=yes",
                    "ProtectKernelModules=yes", "ProtectControlGroups=yes", "LockPersonality=yes",
                    "RestrictSUIDSGID=yes", "RestrictRealtime=yes", "CapabilityBoundingSet=", "UMask=0077",
                    "Environment=HOMEMONITOR_PROCESS_MODE=poller",
                    f"Environment=HOMEMONITOR_CONFIG={config}",
                    f"Environment=HOMEMONITOR_DATA_DIR={data_dir}",
                    f"Environment=HOMEMONITOR_VICTORIA_URL=http://127.0.0.1:{port}",
                    f"Environment=HOMEMONITOR_CONTROL_SOCKET={control_socket}",
                    f"ExecStart={binary}",
                ],
            )

            def requests_snapshot():
                with state_lock:
                    return list(state["attempts"]), list(state["successes"])

            queue_dir = data_dir / "metric-queue"

            def wait_for(predicate, message, timeout=20):
                deadline = time.monotonic() + timeout
                while time.monotonic() < deadline:
                    attempts, successes = requests_snapshot()
                    if predicate(attempts, successes):
                        return attempts, successes
                    if self.show(unit, "ActiveState") in ("failed", "inactive"):
                        self.fail(f"queue replay poller stopped before {message}")
                    time.sleep(0.1)
                try:
                    status = _poller_control_status(control_socket)
                except (OSError, RuntimeError, ValueError) as exc:
                    status = {"error": str(exc)}
                logs = self.run_system(
                    "journalctl", "--unit", unit, "--no-pager", "--output=cat",
                    check=False, capture_output=True, text=True,
                )
                attempts, successes = requests_snapshot()
                previews = [body[:256].decode("utf-8", errors="replace") for body in attempts[:3]]
                queued_metrics = []
                for batch_file in queue_dir.glob("*.batch"):
                    try:
                        record = json.loads(batch_file.read_text(encoding="utf-8"))
                        queued_metrics.extend(
                            sample.get("metric") for sample in record.get("samples", [])
                            if sample.get("metric")
                        )
                    except (OSError, ValueError):
                        queued_metrics.append("invalid-batch")
                self.fail(
                    f"timed out waiting for {message}; status={status}; "
                    f"attempts={len(attempts)} successes={len(successes)} previews={previews}; "
                    f"queued_metrics={queued_metrics[:20]}; journal={logs.stdout}{logs.stderr}"
                )

            try:
                self.run_system("systemctl", "start", unit, timeout=35)
                wait_for(
                    lambda _attempts, successes: any(b"synthetic_queue_replay_value" in body for body in successes),
                    "an initial synthetic metric batch before simulating the VictoriaMetrics outage",
                )
                with state_lock:
                    state["accept"] = False
                attempts, _ = wait_for(
                    lambda failed, _successes: any(b"synthetic_queue_replay_value" in body for body in failed),
                    "a synthetic metric batch while VictoriaMetrics is unavailable",
                    timeout=60,
                )
                original_batch = next(body for body in attempts if b"synthetic_queue_replay_value" in body)
                persist_deadline = time.monotonic() + 5
                persisted_batches = list(queue_dir.glob("*.batch"))
                while not persisted_batches and time.monotonic() < persist_deadline:
                    time.sleep(0.05)
                    persisted_batches = list(queue_dir.glob("*.batch"))
                self.assertTrue(persisted_batches, "failed delivery was not persisted to the queue")
                synthetic_batch_file = None
                for batch_file in persisted_batches:
                    record = json.loads(batch_file.read_text(encoding="utf-8"))
                    if any(sample.get("metric") == "synthetic_queue_replay_value" for sample in record.get("samples", [])):
                        synthetic_batch_file = batch_file
                        break
                self.assertIsNotNone(synthetic_batch_file, "synthetic metric was missing from persisted queue records")
                outage_deadline = time.monotonic() + outage_seconds
                while time.monotonic() < outage_deadline:
                    if self.show(unit, "ActiveState") != "active":
                        self.fail("poller stopped during the synthetic VictoriaMetrics outage")
                    time.sleep(min(5, outage_deadline - time.monotonic()))
                queued_while_active = {batch.name for batch in queue_dir.glob("*.batch")}
                self.assertTrue(queued_while_active, "synthetic outage produced no persisted queue backlog")
                self.run_system("systemctl", "stop", unit, timeout=20)
                queued_before_restart = list(queue_dir.glob("*.batch"))
                self.assertTrue(queued_before_restart, "synthetic outage produced no persisted queue backlog")
                self.assertTrue(
                    queued_while_active.issubset({batch.name for batch in queued_before_restart}),
                    "poller stop discarded a queue batch that existed before shutdown",
                )
                self.assertFalse(
                    (queue_dir / ".dropped").exists(), "queue dropped synthetic batches during the outage",
                )
                self.assertFalse(
                    (queue_dir / ".uncertain").exists(), "queue durability became uncertain during the outage",
                )
                expected_timestamps = []
                for batch_file in queued_before_restart:
                    record = json.loads(batch_file.read_text(encoding="utf-8"))
                    for sample in record.get("samples", []):
                        if sample.get("metric") != "synthetic_queue_replay_value":
                            continue
                        timestamp = datetime.fromisoformat(
                            sample["time"].replace("Z", "+00:00"),
                        ).astimezone(timezone.utc)
                        delta = timestamp - datetime(1970, 1, 1, tzinfo=timezone.utc)
                        expected_timestamps.append(
                            delta.days * 86_400_000 + delta.seconds * 1000 + delta.microseconds // 1000,
                        )
                self.assertTrue(expected_timestamps, "queue backlog contained no synthetic metric timestamps")
                pre_restart_attempts, _ = requests_snapshot()

                self.run_system("systemctl", "start", unit, timeout=35)
                replay_start = len(pre_restart_attempts)
                wait_for(
                    lambda attempts, _successes: any(body in pre_restart_attempts for body in attempts[replay_start:]),
                    "a persisted batch to be retried after restart while VictoriaMetrics remains unavailable",
                )
                replay_status_deadline = time.monotonic() + 0.4
                while time.monotonic() < replay_status_deadline:
                    status = _poller_control_status(control_socket)
                    self.assertEqual(status["collectors"], {}, "systemd poller started collectors before queue replay completed")
                    self.assertGreaterEqual(
                        status["metric_queue"]["pending_batches"], 1,
                        "systemd poller lost its persisted backlog while delivery was blocked",
                    )
                    time.sleep(0.02)
                with state_lock:
                    state["accept"] = True
                _, successes = wait_for(
                    lambda _attempts, delivered: original_batch in delivered
                    and not synthetic_batch_file.exists()
                    and not any(batch.exists() for batch in queued_before_restart),
                    "all pre-restart queue batches, including the original timestamped sample, to be delivered",
                )
                self.assertEqual(successes.count(original_batch), 1, "original metric batch was delivered more than once")
                delivered_timestamps = []
                for body in successes:
                    for line in body.decode("utf-8").splitlines():
                        if line.startswith("synthetic_queue_replay_value{"):
                            delivered_timestamps.append(int(line.rsplit(" ", 1)[1]))
                delivered_counts = Counter(delivered_timestamps)
                for timestamp in expected_timestamps:
                    self.assertEqual(
                        delivered_counts[timestamp], 1,
                        f"pre-restart metric timestamp {timestamp} was missing or duplicated after replay",
                    )
                self.run_system("systemctl", "stop", unit, timeout=20)
                checkpoint = json.loads((data_dir / "scheduler-state.json").read_text(encoding="utf-8"))
                synthetic_status = next(task["status"] for task in checkpoint["tasks"] if task["id"] == "synthetic-http")
                self.assertGreaterEqual(synthetic_status["sample_count"], 1, "synthetic collector produced no accepted sample")
                self.assertEqual(synthetic_status["missed_runs"], 0, "poller restart skipped a scheduled synthetic interval")
            finally:
                self.run_system("systemctl", "stop", unit, check=False, capture_output=True, timeout=20)
                if self.show(unit, "ActiveState") not in ("", "inactive", "failed"):
                    self.fail("queue replay poller remained active; preserving its StateDirectory")
                self.run_system("systemctl", "reset-failed", unit, check=False, capture_output=True)
                unit_file.unlink(missing_ok=True)
                self.run_system("systemctl", "daemon-reload", check=False, capture_output=True)
                if data_dir.exists():
                    shutil.rmtree(data_dir)
                self.assertFalse(data_dir.exists(), "temporary queue replay StateDirectory was not cleaned")
                self.assertFalse(runtime_dir.exists(), "temporary queue replay RuntimeDirectory was not cleaned")

    def test_homemonitor_restarts_and_stops_under_transient_systemd_unit(self):
        with tempfile.TemporaryDirectory(prefix="homemonitor-systemd-runtime-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            binary = root / "homemonitor"
            subprocess.run(["go", "build", "-o", str(binary), "./cmd/homemonitor"], cwd=REPO, check=True)
            binary.chmod(0o755)

            with socket.socket() as listener:
                listener.bind(("127.0.0.1", 0))
                port = listener.getsockname()[1]

            unit = f"homemonitor-runtime-{uuid.uuid4().hex}.service"
            competitor = f"homemonitor-poller-conflict-{uuid.uuid4().hex}.service"
            state_name = f"homemonitor-runtime-{uuid.uuid4().hex}"
            state_dir = Path("/var/lib") / state_name
            self.assertFalse(state_dir.exists(), "randomized transient StateDirectory already exists")
            url = f"http://127.0.0.1:{port}/healthz"
            victoria_url, close_victoria = _start_synthetic_victoria_sink()
            self.addCleanup(close_victoria)
            command = [
                "systemd-run", "--quiet", f"--unit={unit}", "--collect",
                f"--setenv=HOMEMONITOR_LISTEN_ADDR=127.0.0.1:{port}",
                "--setenv=HOMEMONITOR_CONFIG=", f"--setenv=HOMEMONITOR_DATA_DIR={state_dir}",
                f"--setenv=HOMEMONITOR_VICTORIA_URL={victoria_url}",
                f"--setenv=HOMEMONITOR_WEB_DIR={root / 'web'}",
                "--property=Type=simple", "--property=User=nobody", "--property=Group=nogroup",
                "--property=MemoryMax=256M", "--property=CPUQuota=50%",
                f"--property=StateDirectory={state_name}", "--property=StateDirectoryMode=0700",
                f"--property=ReadWritePaths={state_dir}",
                "--property=Restart=on-failure", "--property=RestartSec=1s", "--property=TimeoutStopSec=15s",
                "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes", "--property=PrivateDevices=yes",
                "--property=ProtectSystem=strict", "--property=ProtectHome=yes",
                "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
                "--property=ProtectControlGroups=yes", "--property=LockPersonality=yes",
                "--property=RestrictSUIDSGID=yes", "--property=RestrictRealtime=yes",
                "--property=CapabilityBoundingSet=", "--property=UMask=0077", str(binary),
            ]
            try:
                self.run_system(*command)
                self.wait_ready(unit, url)
                state = state_dir.stat()
                self.assertEqual(state.st_uid, pwd.getpwnam("nobody").pw_uid)
                self.assertEqual(state.st_mode & 0o777, 0o700)
                first_invocation = self.show(unit, "InvocationID")
                cgroup = self.show(unit, "ControlGroup")
                cgroup_root = Path("/sys/fs/cgroup") / cgroup.lstrip("/")
                self.assertEqual(self.read_cgroup_file(cgroup_root / "memory.max"), "268435456")
                self.assertEqual(self.read_cgroup_file(cgroup_root / "cpu.max"), "50000 100000")

                competitor_command = [
                    "systemd-run", "--quiet", "--wait", f"--unit={competitor}",
                    "--setenv=HOMEMONITOR_PROCESS_MODE=poller",
                    "--setenv=HOMEMONITOR_CONFIG=", f"--setenv=HOMEMONITOR_DATA_DIR={state_dir}",
                    f"--setenv=HOMEMONITOR_VICTORIA_URL={victoria_url}",
                    "--property=Type=exec", "--property=User=nobody", "--property=Group=nogroup",
                    "--property=Restart=no", "--property=MemoryMax=256M", "--property=CPUQuota=50%",
                    "--property=TimeoutStopSec=15s", f"--property=StateDirectory={state_name}",
                    "--property=StateDirectoryMode=0700", f"--property=ReadWritePaths={state_dir}",
                    "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes", "--property=PrivateDevices=yes",
                    "--property=ProtectSystem=strict", "--property=ProtectHome=yes",
                    "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
                    "--property=ProtectControlGroups=yes", "--property=LockPersonality=yes",
                    "--property=RestrictSUIDSGID=yes", "--property=RestrictRealtime=yes",
                    "--property=CapabilityBoundingSet=", "--property=UMask=0077", str(binary),
                ]
                conflict = self.run_system(*competitor_command, check=False, capture_output=True, text=True, timeout=15)
                self.assertNotEqual(conflict.returncode, 0, "second poller unexpectedly shared persistent state")
                self.assertEqual(self.show(unit, "ActiveState"), "active")
                logs = self.run_system(
                    "journalctl", "--unit", competitor, "--no-pager", "--output=cat",
                    check=False, capture_output=True, text=True,
                )
                self.assertIn("another poller already owns the persistent data directory", logs.stdout + logs.stderr)
                self.run_system("systemctl", "reset-failed", competitor, check=False, capture_output=True)

                self.run_system("systemctl", "restart", unit)
                self.wait_ready(unit, url)
                self.assertNotEqual(first_invocation, self.show(unit, "InvocationID"))
                self.assertEqual(self.show(unit, "ActiveState"), "active")

                self.run_system("systemctl", "stop", unit)
                self.assertEqual(self.show(unit, "ActiveState"), "inactive")
                with self.assertRaises(urllib.error.URLError):
                    urllib.request.urlopen(url, timeout=0.5)
                self.assertEqual(self.show(unit, "Result"), "success")
                self.assertEqual(self.show(unit, "ExecMainStatus"), "0")
            finally:
                self.run_system("systemctl", "stop", unit, check=False, capture_output=True)
                self.run_system("systemctl", "stop", competitor, check=False, capture_output=True)
                self.run_system("systemctl", "reset-failed", competitor, check=False, capture_output=True)
                if state_dir.exists():
                    shutil.rmtree(state_dir)
                self.assertFalse(state_dir.exists(), "temporary systemd StateDirectory was not cleaned")

    def test_backup_restore_runs_as_unprivileged_transient_service(self):
        with tempfile.TemporaryDirectory(prefix="homemonitor-restore-runtime-", dir="/run") as temp:
            root = Path(temp)
            root.chmod(0o755)
            archive = root / "synthetic-backup.tar.gz"
            files = {
                "data/state.txt": b"synthetic state\n",
                "victoriametrics/series.db": b"synthetic VictoriaMetrics data\n",
                "config/example.yaml": b"key: synthetic\n",
            }
            manifest = {
                "version": 1,
                "files": [
                    {"path": name, "size": len(content), "sha256": hashlib.sha256(content).hexdigest()}
                    for name, content in sorted(files.items())
                ],
            }
            with tarfile.open(archive, "w:gz") as output:
                for name in ("data", "victoriametrics", "config"):
                    directory = tarfile.TarInfo(name)
                    directory.type = tarfile.DIRTYPE
                    directory.mode = 0o755
                    output.addfile(directory)
                for name, content in sorted(files.items()):
                    member = tarfile.TarInfo(name)
                    member.size = len(content)
                    member.mode = 0o644
                    output.addfile(member, io.BytesIO(content))
                payload = json.dumps(manifest, sort_keys=True).encode()
                member = tarfile.TarInfo("manifest.json")
                member.size = len(payload)
                member.mode = 0o600
                output.addfile(member, io.BytesIO(payload))
            archive.chmod(0o644)
            restore_script = root / "backup-dev.py"
            shutil.copyfile(REPO / "scripts/backup-dev.py", restore_script)
            restore_script.chmod(0o644)

            state_name = f"homemonitor-restore-{uuid.uuid4().hex}"
            state_dir = Path("/var/lib") / state_name
            destination = state_dir / "restored"
            self.assertFalse(state_dir.exists(), "randomized transient restore StateDirectory already exists")
            unit = f"homemonitor-restore-runtime-{uuid.uuid4().hex}.service"
            command = [
                "systemd-run", "--quiet", "--wait", "--collect", f"--unit={unit}",
                "--property=Type=oneshot", "--property=User=nobody", "--property=Group=nogroup",
                f"--property=StateDirectory={state_name}", "--property=StateDirectoryMode=0700",
                f"--property=ReadWritePaths={state_dir}", "--property=MemoryMax=128M", "--property=CPUQuota=50%",
                "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes", "--property=PrivateDevices=yes",
                "--property=ProtectSystem=strict", "--property=ProtectHome=yes",
                "--property=ProtectKernelTunables=yes", "--property=ProtectKernelModules=yes",
                "--property=ProtectControlGroups=yes", "--property=LockPersonality=yes",
                "--property=RestrictSUIDSGID=yes", "--property=RestrictRealtime=yes",
                "--property=CapabilityBoundingSet=", "--property=UMask=0077",
                "/usr/bin/python3", str(restore_script), "restore",
                "--archive", str(archive), "--destination", str(destination),
            ]
            try:
                self.run_system(*command, timeout=30)
                self.assertEqual(state_dir.stat().st_uid, pwd.getpwnam("nobody").pw_uid)
                self.assertEqual(state_dir.stat().st_mode & 0o777, 0o700)
                for name, content in files.items():
                    self.assertEqual((destination / name).read_bytes(), content)
                    self.assertEqual((destination / name).stat().st_mode & 0o777, 0o600)
                self.assertEqual(list(state_dir.glob(".homemonitor-restore-*")), [])
            finally:
                self.run_system("systemctl", "stop", unit, check=False, capture_output=True)
                if state_dir.exists():
                    shutil.rmtree(state_dir)
                self.assertFalse(state_dir.exists(), "temporary restore StateDirectory was not cleaned")

    def test_memory_max_kills_process_over_transient_unit_limit(self):
        unit = f"homemonitor-memory-cap-{uuid.uuid4().hex}.service"
        allocation = "data=bytearray(64*1024*1024)\nfor i in range(0,len(data),4096): data[i]=1\nimport time; time.sleep(20)"
        command = [
            "systemd-run", "--quiet", "--wait", f"--unit={unit}",
            "--property=Type=oneshot", "--property=User=nobody", "--property=Group=nogroup",
            "--property=MemoryMax=32M", "--property=RuntimeMaxSec=10s",
            "--property=NoNewPrivileges=yes", "--property=PrivateTmp=yes", "--property=ProtectSystem=strict",
            "/usr/bin/python3", "-c", allocation,
        ]
        try:
            result = self.run_system(*command, check=False, text=True, capture_output=True, timeout=15)
            self.assertNotEqual(result.returncode, 0, "process exceeding MemoryMax unexpectedly completed")
            self.assertEqual(self.show(unit, "Result"), "oom-kill")
            self.assertEqual(self.show(unit, "ExecMainCode"), "2")
            self.assertEqual(self.show(unit, "ExecMainStatus"), "9")
        finally:
            self.run_system("systemctl", "stop", unit, check=False, capture_output=True)
            self.run_system("systemctl", "reset-failed", unit, check=False, capture_output=True)


if __name__ == "__main__":
    unittest.main()
