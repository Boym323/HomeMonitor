"""Exercise the built HomeMonitor process under a temporary systemd unit."""

import os
from pathlib import Path
import pwd
import shutil
import socket
import subprocess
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
                if state_dir.exists():
                    shutil.rmtree(state_dir)
                self.assertFalse(state_dir.exists(), "temporary systemd StateDirectory was not cleaned")


if __name__ == "__main__":
    unittest.main()
