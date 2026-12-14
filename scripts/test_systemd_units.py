import shutil
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


REPO = Path(__file__).resolve().parents[1]
UNITS = {
    "homemonitor.service": {
        "path": REPO / "deploy/homemonitor.service.example",
        "user": "homemonitor",
        "state": "homemonitor",
        "memory": "256M",
        "readwrite": "/var/lib/homemonitor",
    },
    "homemonitor-poller.service": {
        "path": REPO / "deploy/homemonitor-poller.service.example",
        "user": "homemonitor",
        "group": "homemonitor-control",
        "state": "homemonitor",
        "memory": "256M",
        "readwrite": "/var/lib/homemonitor",
        "cpu": "50%",
    },
    "homemonitor-api.service": {
        "path": REPO / "deploy/homemonitor-api.service.example",
        "user": "homemonitor-api",
        "group": "homemonitor-api",
        "memory": "128M",
        "cpu": "25%",
    },
    "victoriametrics.service": {
        "path": REPO / "deploy/victoriametrics.service.example",
        "user": "victoriametrics",
        "state": "victoria-metrics",
        "memory": "512M",
        "readwrite": "/var/lib/victoria-metrics",
    },
}
HARDENING = (
    "NoNewPrivileges=true",
    "PrivateTmp=true",
    "PrivateDevices=true",
    "ProtectSystem=strict",
    "ProtectHome=true",
    "ProtectKernelTunables=true",
    "ProtectKernelModules=true",
    "ProtectControlGroups=true",
    "LockPersonality=true",
    "RestrictSUIDSGID=true",
    "RestrictRealtime=true",
    "CapabilityBoundingSet=",
)


class SystemdUnitTemplateTest(unittest.TestCase):
    def test_service_templates_keep_hardening_resource_limits_and_separation(self):
        for unit_name, expected in UNITS.items():
            with self.subTest(unit=unit_name):
                content = expected["path"].read_text()
                for directive in HARDENING:
                    self.assertIn(directive, content)
                self.assertIn("Slice=homemonitor.slice", content)
                self.assertIn(f"User={expected['user']}", content)
                self.assertIn(f"Group={expected.get('group', expected['user'])}", content)
                if expected.get("state"):
                    self.assertIn(f"StateDirectory={expected['state']}", content)
                    self.assertIn("StateDirectoryMode=0700", content)
                if expected.get("memory"):
                    self.assertIn(f"MemoryMax={expected['memory']}", content)
                self.assertIn(f"CPUQuota={expected.get('cpu', '50%')}", content)
                if expected.get("readwrite"):
                    self.assertIn(f"ReadWritePaths={expected['readwrite']}", content)
                self.assertIn("UMask=0077", content)

    def test_systemd_analyzer_accepts_templates_in_temporary_directory(self):
        analyzer = shutil.which("systemd-analyze")
        self.assertIsNotNone(analyzer, "systemd-analyze is required by the Linux deployment-check job")
        with tempfile.TemporaryDirectory(prefix="homemonitor-systemd-check-") as temp:
            temp_root = Path(temp)
            unit_paths = []
            for name, expected in UNITS.items():
                content = expected["path"].read_text()
                content = re.sub(r"EnvironmentFile=/etc/homemonitor/[^\n]+", "EnvironmentFile=/dev/null", content)
                content = content.replace("WorkingDirectory=/opt/homemonitor/current", f"WorkingDirectory={temp_root}")
                content = content.replace("ExecStart=/opt/homemonitor/current/homemonitor", "ExecStart=/usr/bin/true")
                content = re.sub(
                    r"^ExecStart=/usr/local/bin/victoria-metrics-prod\s+.*$",
                    "ExecStart=/usr/bin/true",
                    content,
                    flags=re.MULTILINE,
                )
                content = content.replace("ReadWritePaths=/var/lib/homemonitor", f"ReadWritePaths={temp_root}")
                content = content.replace("ReadWritePaths=/var/lib/victoria-metrics", f"ReadWritePaths={temp_root}")
                path = temp_root / name
                path.write_text(content)
                unit_paths.append(str(path))

            slice_path = temp_root / "homemonitor.slice"
            slice_path.write_text((REPO / "deploy/homemonitor.slice.example").read_text())
            unit_paths.append(str(slice_path))

            result = subprocess.run([analyzer, "verify", *unit_paths], text=True, capture_output=True, check=False)
            self.assertEqual(result.returncode, 0, f"systemd-analyze verify failed:\n{result.stdout}{result.stderr}")

    def test_victoriametrics_query_memory_has_a_separate_bounded_budget(self):
        env = (REPO / "deploy/victoriametrics.env.example").read_text().strip()
        self.assertTrue(env.startswith("VM_ARGS="))
        flags = {}
        for item in env.split("=", 1)[1].split():
            key, separator, value = item[1:].partition("=")
            flags[key] = value if separator else ""
        self.assertEqual(flags.get("search.maxMemoryPerQuery"), "64MiB")
        self.assertEqual(flags.get("search.maxConcurrentRequests"), "4")
        self.assertEqual(flags.get("memory.allowedPercent"), "20")
        service = (REPO / "deploy/victoriametrics.service.example").read_text()
        self.assertIn("MemoryMax=512M", service)
        cache_budget_mib = 512 * 20 // 100
        self.assertLess(64 * 4 + cache_budget_mib, 512 * 3 // 4)

    def test_monitoring_slice_enforces_combined_cpu_and_memory_budgets(self):
        slice_content = (REPO / "deploy/homemonitor.slice.example").read_text()
        self.assertIn("[Slice]", slice_content)
        self.assertIn("CPUQuota=50%", slice_content)
        self.assertIn("MemoryMax=512M", slice_content)

    def test_api_and_poller_units_have_independent_lifecycles(self):
        poller = (REPO / "deploy/homemonitor-poller.service.example").read_text()
        api = (REPO / "deploy/homemonitor-api.service.example").read_text()
        self.assertIn("HOMEMONITOR_PROCESS_MODE=poller", poller)
        self.assertIn("RuntimeDirectory=homemonitor-control", poller)
        self.assertIn("RuntimeDirectoryMode=0750", poller)
        self.assertIn("SupplementaryGroups=homemonitor-control", api)
        poller_user = re.search(r"^User=(.+)$", poller, re.MULTILINE).group(1)
        api_user = re.search(r"^User=(.+)$", api, re.MULTILINE).group(1)
        self.assertNotEqual(poller_user, api_user)
        self.assertIn("HOMEMONITOR_PROCESS_MODE=api", api)
        self.assertIn("homemonitor-poller.service", api.partition("Wants=")[2].splitlines()[0])
        self.assertIn("After=network.target victoriametrics.service homemonitor-poller.service", api)
        self.assertNotIn("HOMEMONITOR_CONFIG", api)
        self.assertNotIn("HOMEMONITOR_DATA_DIR", api)

    def test_writable_inventory_is_inside_the_private_state_directory(self):
        for name in ("homemonitor.env.example", "homemonitor-poller.env.example"):
            content = (REPO / "deploy" / name).read_text()
            self.assertIn("HOMEMONITOR_CONFIG=/var/lib/homemonitor/collectors.yaml", content)
            self.assertNotIn("HOMEMONITOR_CONFIG=/etc/", content)
        for name in ("homemonitor.service.example", "homemonitor-poller.service.example"):
            content = (REPO / "deploy" / name).read_text()
            self.assertIn("StateDirectory=homemonitor", content)
            self.assertIn("ReadWritePaths=/var/lib/homemonitor", content)

    def test_homemonitor_units_use_stable_release_link_and_graceful_stop_budget(self):
        for unit_name in ("homemonitor.service", "homemonitor-poller.service", "homemonitor-api.service"):
            content = UNITS[unit_name]["path"].read_text()
            self.assertIn("WorkingDirectory=/opt/homemonitor/current", content)
            self.assertIn("ExecStart=/opt/homemonitor/current/homemonitor", content)
            self.assertIn("TimeoutStopSec=30s", content)


if __name__ == "__main__":
    unittest.main()
