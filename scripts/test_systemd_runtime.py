"""Exercise the built HomeMonitor process under a temporary systemd unit."""

import grp
import hashlib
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
import time
import unittest
import urllib.error
import urllib.request
import uuid


REPO = Path(__file__).resolve().parents[1]
REQUIRED = os.environ.get("HOMEMONITOR_REQUIRE_SYSTEMD_RUNTIME") == "1"


class SystemdRuntimeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if os.geteuid() != 0:
            if REQUIRED:
                raise RuntimeError("the required transient systemd test must run as root")
            raise unittest.SkipTest("transient systemd integration test requires root")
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
        if manager.returncode != 0 or manager.stdout.strip() not in ("running", "degraded"):
            cls._unavailable("systemd system manager is not running")

    @classmethod
    def _unavailable(cls, reason):
        if REQUIRED:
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
                "--setenv=HOMEMONITOR_VICTORIA_URL=http://127.0.0.1:8428",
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
                "--setenv=HOMEMONITOR_VICTORIA_URL=http://127.0.0.1:8428",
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
            command = [
                "systemd-run", "--quiet", f"--unit={unit}", "--collect",
                f"--setenv=HOMEMONITOR_LISTEN_ADDR=127.0.0.1:{port}",
                "--setenv=HOMEMONITOR_CONFIG=", f"--setenv=HOMEMONITOR_DATA_DIR={state_dir}",
                "--setenv=HOMEMONITOR_VICTORIA_URL=http://127.0.0.1:8428",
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
                    "--setenv=HOMEMONITOR_VICTORIA_URL=http://127.0.0.1:8428",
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
