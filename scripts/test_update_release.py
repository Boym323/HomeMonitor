"""Tests for the offline, symlink-based update and rollback helper."""

import hashlib
import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call, patch

import deploy_update
from deploy_update import update_release


def queue_status(last_success=None, **overrides):
    status = {
        "pending_batches": 0,
        "pending_bytes": 0,
        "capacity_bytes": 64 << 20,
        "dropped_batches": 0,
        "retries": 0,
        "oldest_age_ms": 0,
        "last_delivery_error": False,
        "uncertain": False,
    }
    if last_success is not None:
        status["last_success"] = last_success
    status.update(overrides)
    return status


class UpdateReleaseTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "install"
        self.releases = self.root / "releases"
        self.releases.mkdir(parents=True)
        self.previous = self.make_release("previous")
        self.candidate = self.make_release("candidate")
        (self.root / "current").symlink_to("releases/previous")
        self.data_dir = self.root / "data"
        self.data_dir.mkdir(mode=0o700)
        self.systemd_active = True
        self.systemd_result = "success"
        self.start_returncode = 0
        self.restart_returncode = 0
        self.start_exception = None
        self.runner = Mock(side_effect=self.fake_systemctl)
        self.health = Mock(side_effect=lambda _url: (self.root / "current").resolve() == self.candidate)
        self.status_check = Mock(side_effect=lambda _url: (self.root / "current").resolve() == self.candidate)
        self.candidate_check = Mock(return_value=True)
        self.checkpoint_check = Mock(return_value=True)
        self.collection_check = Mock(return_value=True)
        self.runtime_status_reader = Mock(return_value={
            "collectors": {"synthetic": {
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 0, "missed_runs": 0, "queue_saturated": 0,
            }},
            "metric_queue": queue_status(),
            "incident_journal_error": False,
        })

    def fake_systemctl(self, args, **_kwargs):
        command = args[1]
        if command == "show":
            prop = next(arg.split("=", 1)[1] for arg in args if arg.startswith("--property="))
            value = ("active" if self.systemd_active else "inactive") if prop == "ActiveState" else self.systemd_result
            return SimpleNamespace(returncode=0, stdout=value + "\n")
        if command == "stop":
            self.systemd_active = False
            return SimpleNamespace(returncode=0)
        if command == "start":
            if self.start_exception is not None:
                raise self.start_exception
            self.systemd_active = self.start_returncode == 0
            return SimpleNamespace(returncode=self.start_returncode)
        if command == "restart":
            self.systemd_active = self.restart_returncode == 0
            return SimpleNamespace(returncode=self.restart_returncode)
        raise AssertionError(f"unexpected systemctl command: {command}")

    def make_release(self, name):
        release = self.releases / name
        release.mkdir()
        binary = release / "homemonitor"
        binary.write_text("synthetic executable\n")
        binary.chmod(0o755)
        (release / "web").mkdir()
        (release / "web" / "index.html").write_text("synthetic\n")
        (release / "COMPATIBILITY.json").write_text(json.dumps({
            "incident_journal": 1, "metric_queue": 1, "scheduler_state": 1,
        }, sort_keys=True) + "\n")
        self.write_manifest(release)
        return release

    def write_manifest(self, release):
        files = [path for path in release.rglob("*") if path.is_file() and path.name != "SHA256SUMS.json"]
        manifest = {file.relative_to(release).as_posix(): hashlib.sha256(file.read_bytes()).hexdigest() for file in files}
        (release / "SHA256SUMS.json").write_text(json.dumps(manifest, sort_keys=True) + "\n")

    def update(self, service="homemonitor.service", timeout=0.01):
        return update_release(
            self.root, self.candidate, service,
            "http://127.0.0.1:8080/healthz", "http://127.0.0.1:8080/api/v1/status", timeout=timeout,
            config_path="synthetic-config.yaml", data_dir=str(self.data_dir), minimum_free_bytes=0,
            runner=self.runner, health_check=self.health, status_check=self.status_check, candidate_check=self.candidate_check,
            checkpoint_check=self.checkpoint_check, collection_check=self.collection_check,
            runtime_status_reader=self.runtime_status_reader,
        )

    def test_success_stops_checks_and_starts_candidate_once(self):
        self.assertEqual(self.update(), self.candidate)
        self.assertEqual((self.root / "current").resolve(), self.candidate)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands, ["show", "stop", "show", "show", "start"])
        self.assertEqual(self.candidate_check.call_args_list, [
            call(self.previous / "homemonitor", "synthetic-config.yaml", str(self.data_dir)),
            call(self.candidate / "homemonitor", "synthetic-config.yaml", str(self.data_dir)),
        ])
        self.status_check.assert_called_with("http://127.0.0.1:8080/api/v1/status")
        self.checkpoint_check.assert_called_once()
        self.collection_check.assert_called_once()

    def test_candidate_systemd_restart_loop_triggers_prompt_rollback(self):
        # The candidate process has exited but systemd is waiting to restart
        # it. The updater should roll back without consuming its full timeout.
        states = iter(("active", "inactive", "success", "activating", "exit-code"))

        def systemd_value(_runner, _service, _property):
            return next(states)

        self.health.side_effect = (False, True)
        self.status_check.side_effect = None
        self.status_check.return_value = True
        with patch.object(deploy_update, "_systemctl_value", side_effect=systemd_value):
            with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
                self.update("homemonitor-api.service", timeout=1)

        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertIn("stop", commands)
        self.assertEqual(commands.count("restart"), 1)

    def test_cli_default_readiness_budget_exceeds_common_poll_intervals(self):
        with patch.object(sys, "argv", [
            "deploy_update.py", "--root", "/synthetic/install", "--candidate", "/synthetic/release",
            "--service", "homemonitor-poller.service", "--health-url", "http://127.0.0.1/healthz",
            "--status-url", "http://127.0.0.1/status", "--config", "/synthetic/config.yaml",
            "--data-dir", "/synthetic/data",
        ]), patch.object(deploy_update, "update_release") as update:
            deploy_update.main()
        self.assertEqual(update.call_args.args[5], 120)

    def test_api_update_does_not_require_poller_handoff_checkpoint(self):
        self.checkpoint_check.return_value = False
        self.assertEqual(self.update("homemonitor-api.service"), self.candidate)
        self.checkpoint_check.assert_not_called()
        self.collection_check.assert_not_called()

    def test_poller_update_rolls_back_without_post_handoff_collection(self):
        self.health.side_effect = lambda _url: True
        self.status_check.side_effect = lambda _url: True
        self.collection_check.side_effect = lambda _url, _started_at: (self.root / "current").resolve() == self.previous
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update("homemonitor-poller.service")
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_poller_update_rolls_back_when_a_due_collector_has_not_resumed(self):
        now = datetime.now(timezone.utc)
        previous_time = now - timedelta(minutes=2)

        def collector(last_run, last_success):
            return {
                "last_run": last_run.isoformat(), "last_success": last_success.isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 1, "missed_runs": 0, "queue_saturated": 0,
            }

        baseline = {
            "collectors": {
                "first": collector(previous_time, previous_time),
                "second": collector(previous_time, previous_time),
            },
            "metric_queue": queue_status(previous_time.isoformat()),
            "incident_journal_error": False,
        }
        checkpoint = {
            "saved_at": previous_time.isoformat(),
            "tasks": [
                {"id": task_id, "next_run": (now - timedelta(seconds=30)).isoformat(), "status": {
                    "failures": 0, "missed_runs": 0, "queue_saturated": 0,
                    "collector_error": False, "storage_error": False,
                }}
                for task_id in ("first", "second")
            ],
        }
        self.health.side_effect = lambda _url: True
        self.status_check.side_effect = lambda _url: True
        self.runtime_status_reader.return_value = baseline
        self.checkpoint_check.return_value = checkpoint

        def live_status(_url):
            completed = datetime.now(timezone.utc)
            second = collector(previous_time, previous_time)
            if (self.root / "current").resolve() == self.previous:
                second = collector(completed, completed)
            return {
                "collectors": {
                    "first": collector(completed, completed),
                    "second": second,
                },
                "metric_queue": queue_status(completed.isoformat()),
                "incident_journal_error": False,
            }

        with patch.object(deploy_update, "_read_runtime_status", side_effect=live_status):
            with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
                update_release(
                    self.root, self.candidate, "homemonitor-poller.service",
                    "http://127.0.0.1:8080/healthz", "http://127.0.0.1:8080/api/v1/status",
                    timeout=0.01, config_path="synthetic-config.yaml", data_dir=str(self.data_dir),
                    minimum_free_bytes=0, runner=self.runner, health_check=self.health,
                    status_check=self.status_check, candidate_check=self.candidate_check,
                    checkpoint_check=self.checkpoint_check, collection_check=None,
                    runtime_status_reader=self.runtime_status_reader,
                )
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_poller_readiness_receives_pre_handoff_schedule_baseline(self):
        checkpoint = {"tasks": [{
            "id": "synthetic", "status": {"missed_runs": 2, "queue_saturated": 0},
        }]}
        with patch.object(deploy_update, "_runtime_status", return_value=True) as runtime_status:
            update_release(
                self.root, self.candidate, "homemonitor-poller.service",
                "http://127.0.0.1:8080/healthz", "http://127.0.0.1:8080/api/v1/status", timeout=0.01,
                config_path="synthetic-config.yaml", data_dir=str(self.data_dir), minimum_free_bytes=0,
                runner=self.runner, health_check=self.health, status_check=self.status_check,
                candidate_check=self.candidate_check, checkpoint_check=Mock(return_value=checkpoint),
                runtime_status_reader=Mock(return_value={
                    **self.runtime_status_reader.return_value,
                    "collectors": {"synthetic": {**self.runtime_status_reader.return_value["collectors"]["synthetic"], "missed_runs": 2}},
                }),
            )
        self.assertEqual(runtime_status.call_count, 1)
        self.assertEqual(runtime_status.call_args.args[2], checkpoint)

    def test_poller_update_rolls_back_when_handoff_misses_a_scheduled_run(self):
        checkpoint = {"tasks": [{
            "id": "synthetic", "status": {"missed_runs": 2, "queue_saturated": 0},
        }]}
        self.health.side_effect = None
        self.health.return_value = True
        self.status_check.side_effect = None
        self.status_check.return_value = True

        def runtime_status(_url, _not_before, baseline, **_kwargs):
            self.assertEqual(baseline, checkpoint)
            return (self.root / "current").resolve() == self.previous

        with patch.object(deploy_update, "_runtime_status", side_effect=runtime_status):
            with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
                update_release(
                    self.root, self.candidate, "homemonitor-poller.service",
                    "http://127.0.0.1:8080/healthz", "http://127.0.0.1:8080/api/v1/status", timeout=0.01,
                    config_path="synthetic-config.yaml", data_dir=str(self.data_dir), minimum_free_bytes=0,
                    runner=self.runner, health_check=self.health, status_check=self.status_check,
                    candidate_check=self.candidate_check, checkpoint_check=Mock(return_value=checkpoint),
                    runtime_status_reader=Mock(return_value={
                        **self.runtime_status_reader.return_value,
                        "collectors": {"synthetic": {**self.runtime_status_reader.return_value["collectors"]["synthetic"], "missed_runs": 2}},
                    }),
                )
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_rollback_requires_collection_after_rollback_restart(self):
        self.health.side_effect = lambda _url: True
        self.status_check.side_effect = lambda _url: True
        observations = []

        def collection_check(_url, not_before):
            release = (self.root / "current").resolve()
            observations.append((release, not_before))
            return release == self.previous

        self.collection_check.side_effect = collection_check
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update("homemonitor-poller.service")
        candidate_checks = [at for release, at in observations if release == self.candidate]
        rollback_checks = [at for release, at in observations if release == self.previous]
        self.assertTrue(candidate_checks, "candidate readiness was not checked")
        self.assertTrue(rollback_checks, "rollback readiness was not checked")
        self.assertGreater(rollback_checks[0], candidate_checks[0])

    def test_poller_rollback_reuses_checkpoint_saved_before_failed_candidate_start(self):
        self.start_returncode = 1
        self.health.side_effect = lambda _url: True
        self.status_check.side_effect = lambda _url: True
        checkpoint_saved_at = None
        checkpoint_status = {
            "failures": 0, "missed_runs": 0, "queue_saturated": 0,
            "collector_error": False, "storage_error": False,
        }

        def runner(args, **kwargs):
            nonlocal checkpoint_saved_at
            if args[1] == "stop":
                checkpoint_saved_at = datetime.now(timezone.utc)
            return self.fake_systemctl(args, **kwargs)

        def checkpoint_check(_data_dir, not_before):
            if checkpoint_saved_at is None or checkpoint_saved_at < not_before:
                return False
            return {"tasks": [{"id": "synthetic", "status": checkpoint_status}]}

        self.runner.side_effect = runner
        self.checkpoint_check.side_effect = checkpoint_check
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update("homemonitor-poller.service")
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_stale_scheduler_checkpoint_rolls_back_poller_update(self):
        self.health.side_effect = lambda _url: True
        self.status_check.side_effect = lambda _url: True
        self.checkpoint_check.side_effect = lambda _data_dir, _started_at: (self.root / "current").resolve() == self.previous
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update("homemonitor-poller.service")
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_scheduler_checkpoint_freshness_is_bounded_and_validated(self):
        now = datetime.now(timezone.utc)
        checkpoint = self.data_dir / "scheduler-state.json"
        task = {
            "id": "self",
            "config_fingerprint": "synthetic-fingerprint",
            "next_run": (now + timedelta(seconds=30)).isoformat(),
            "backoff_ns": 30_000_000_000,
            "status": {},
        }
        checkpoint.write_text(json.dumps({"version": 1, "saved_at": now.isoformat(), "tasks": [task]}))
        checkpoint.chmod(0o600)
        self.assertTrue(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        self.assertEqual(
            deploy_update._fresh_scheduler_checkpoint(
                str(self.data_dir), now - timedelta(seconds=1), include_data=True
            )["tasks"][0]["id"],
            "self",
        )
        checkpoint.write_text(json.dumps({"version": 1, "saved_at": now.isoformat(), "tasks": []}))
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        checkpoint.write_text(json.dumps({"version": 1, "saved_at": now.isoformat(), "tasks": [{}]}))
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        checkpoint.write_text(json.dumps({"version": 1, "saved_at": now.isoformat(), "tasks": [task], "unexpected": True}))
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        invalid_tasks = [
            [task, task],
            [{**task, "backoff_ns": True}],
            [{**task, "unexpected": True}],
            [{**task, "status": {"unexpected": 1}}],
            [{**task, "status": {"queue_lag_ms": 1 << 63}}],
            [{**task, "status": {"failures": 1 << 64}}],
        ]
        for tasks in invalid_tasks:
            checkpoint.write_text(json.dumps({"version": 1, "saved_at": now.isoformat(), "tasks": tasks}))
            self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now + timedelta(seconds=1)))
        checkpoint.write_text(json.dumps({"version": 2, "saved_at": now.isoformat(), "tasks": [task]}))
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        checkpoint.write_text("not-json")
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        checkpoint.write_text(json.dumps({"version": True, "saved_at": now.isoformat(), "tasks": []}))
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))
        target = self.data_dir / "checkpoint-target.json"
        target.write_text(json.dumps({"version": 1, "saved_at": now.isoformat(), "tasks": []}))
        target.chmod(0o600)
        checkpoint.unlink()
        checkpoint.symlink_to(target.name)
        self.assertFalse(deploy_update._fresh_scheduler_checkpoint(str(self.data_dir), now - timedelta(seconds=1)))

    def test_requires_explicit_active_config_and_data_directory(self):
        for config_path, data_dir in (("", str(self.data_dir)), ("synthetic-config.yaml", "")):
            with self.subTest(config_path=config_path, data_dir=data_dir):
                with self.assertRaisesRegex(ValueError, "config and data directory are required"):
                    update_release(
                        self.root, self.candidate, "homemonitor.service",
                        "http://127.0.0.1:8080/healthz", "http://127.0.0.1:8080/api/v1/status",
                        config_path=config_path, data_dir=data_dir,
                        runner=self.runner, health_check=self.health, status_check=self.status_check,
                        candidate_check=self.candidate_check,
                    )
                self.assertEqual((self.root / "current").resolve(), self.previous)
                self.runner.assert_not_called()
                self.candidate_check.assert_not_called()

    def test_rejects_services_outside_home_monitor(self):
        with self.assertRaisesRegex(ValueError, "service must be a HomeMonitor unit"):
            update_release(
                self.root, self.candidate, "victoriametrics.service",
                "http://127.0.0.1:8080/healthz", "http://127.0.0.1:8080/api/v1/status",
                config_path="synthetic-config.yaml", data_dir=str(self.data_dir),
                runner=self.runner, health_check=self.health, status_check=self.status_check,
                candidate_check=self.candidate_check,
            )
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.runner.assert_not_called()

    def test_unhealthy_candidate_restores_previous_release(self):
        self.health.side_effect = lambda _url: (self.root / "current").resolve() == self.previous
        self.status_check.side_effect = lambda _url: (self.root / "current").resolve() == self.previous
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_unavailable_runtime_status_restores_previous_release(self):
        self.health.side_effect = lambda _url: True
        self.status_check.side_effect = lambda _url: (self.root / "current").resolve() == self.previous
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_runtime_status_requires_poller_and_certain_queue(self):
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        response.read.return_value = json.dumps({
            "collectors": {"synthetic": {
                "queue_lag_ms": 0, "failures": 2, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 0, "missed_runs": 0, "queue_saturated": 0,
            }},
            "metric_queue": queue_status(),
            "incident_journal_error": False,
        }).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertTrue(deploy_update._runtime_status("http://127.0.0.1/api/v1/status"))
        response.read.return_value = json.dumps({
            "collectors": {"synthetic": {}},
            "metric_queue": queue_status(uncertain=True),
            "incident_journal_error": False,
        }).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertFalse(deploy_update._runtime_status("http://127.0.0.1/api/v1/status"))

    def test_runtime_status_rejects_malformed_collector_entries(self):
        invalid_entries = [None, {}, {"running": "false"}]
        for entry in invalid_entries:
            with self.subTest(entry=entry):
                response = MagicMock(status=200)
                response.__enter__.return_value = response
                response.read.return_value = json.dumps({
                    "collectors": {"synthetic": entry},
                    "metric_queue": queue_status(),
                    "incident_journal_error": False,
                }).encode()
                with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
                    self.assertFalse(deploy_update._runtime_status("http://127.0.0.1/api/v1/status"))

    def test_runtime_status_requires_new_successful_collection_after_handoff(self):
        started = datetime.now(timezone.utc)
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        status = {
            "collectors": {"synthetic": {
                "last_run": (started + timedelta(seconds=1)).isoformat(),
                "last_success": (started + timedelta(seconds=1)).isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 1, "missed_runs": 0, "queue_saturated": 0,
            }},
            "metric_queue": queue_status((started + timedelta(seconds=2)).isoformat()),
            "incident_journal_error": False,
        }
        response.read.return_value = json.dumps(status).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertTrue(deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started))
            status["collectors"]["synthetic"]["sample_count"] = 0
            response.read.return_value = json.dumps(status).encode()
            self.assertFalse(
                deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started),
                "an empty post-handoff collection must not satisfy metric readiness",
            )
            status["collectors"]["synthetic"]["sample_count"] = 1
            status["collectors"]["synthetic"]["last_success"] = (started - timedelta(seconds=1)).isoformat()
            response.read.return_value = json.dumps(status).encode()
            self.assertFalse(deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started))

    def test_runtime_status_requires_success_for_every_collector_due_at_handoff(self):
        started = datetime.now(timezone.utc)
        first_success = started + timedelta(seconds=1)
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        def collector(last_run, last_success, sample_count=1):
            return {
                "last_run": last_run.isoformat(), "last_success": last_success.isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": sample_count, "missed_runs": 0, "queue_saturated": 0,
            }
        status = {
            "collectors": {
                "first": collector(first_success, first_success),
                "second": collector(started - timedelta(seconds=5), started - timedelta(seconds=5)),
            },
            "metric_queue": queue_status((started + timedelta(seconds=2)).isoformat()),
            "incident_journal_error": False,
        }
        checkpoint = {
            "saved_at": started.isoformat(),
            "tasks": [
                {"id": "first", "next_run": (started - timedelta(seconds=1)).isoformat(), "status": {}},
                {"id": "second", "next_run": (started - timedelta(seconds=1)).isoformat(), "status": {}},
            ],
        }
        response.read.return_value = json.dumps(status).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertFalse(
                deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started, checkpoint),
                "one successful collector must not hide another due collector that has not resumed",
            )
            status["collectors"]["second"] = collector(first_success, first_success)
            response.read.return_value = json.dumps(status).encode()
            self.assertTrue(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, checkpoint
            ))
            status["collectors"]["second"] = collector(
                started - timedelta(seconds=5), started - timedelta(seconds=5)
            )
            checkpoint["tasks"][1]["next_run"] = (started + timedelta(minutes=5)).isoformat()
            response.read.return_value = json.dumps(status).encode()
            self.assertTrue(
                deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started, checkpoint),
                "a collector whose preserved schedule is still in the future need not run for readiness",
            )

    def test_runtime_status_requires_collector_that_becomes_due_during_wait(self):
        started = datetime(2026, 12, 12, 12, 0, tzinfo=timezone.utc)
        first_success = started + timedelta(seconds=1)

        class FrozenDateTime(datetime):
            current = started + timedelta(seconds=2)

            @classmethod
            def now(cls, tz=None):
                if tz is None:
                    return cls.current.replace(tzinfo=None)
                return cls.current.astimezone(tz)

        def collector(last_run, last_success):
            return {
                "last_run": last_run.isoformat(), "last_success": last_success.isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 1, "missed_runs": 0, "queue_saturated": 0,
            }

        response = MagicMock(status=200)
        response.__enter__.return_value = response
        status = {
            "collectors": {
                "fast": collector(first_success, first_success),
                "slow": collector(started - timedelta(seconds=1), started - timedelta(seconds=1)),
            },
            "metric_queue": queue_status(first_success.isoformat()),
            "incident_journal_error": False,
        }
        checkpoint = {
            "saved_at": started.isoformat(),
            "tasks": [
                {"id": "fast", "next_run": (started - timedelta(seconds=1)).isoformat(), "status": {}},
                {"id": "slow", "next_run": (started + timedelta(seconds=5)).isoformat(), "status": {}},
            ],
        }
        response.read.return_value = json.dumps(status).encode()
        with patch.object(deploy_update, "datetime", FrozenDateTime), patch.object(
            deploy_update, "_loopback_urlopen", return_value=response,
        ):
            self.assertTrue(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, checkpoint,
            ))
            FrozenDateTime.current = started + timedelta(seconds=6)
            self.assertFalse(
                deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started, checkpoint),
                "a collector becoming due during readiness must not be skipped",
            )
            status["collectors"]["slow"] = collector(FrozenDateTime.current, FrozenDateTime.current)
            status["metric_queue"] = queue_status(FrozenDateTime.current.isoformat())
            response.read.return_value = json.dumps(status).encode()
            self.assertTrue(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, checkpoint,
            ))

    def test_runtime_status_rejects_missed_schedule_after_handoff(self):
        started = datetime.now(timezone.utc)
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        status = {
            "collectors": {"synthetic": {
                "last_run": (started + timedelta(seconds=1)).isoformat(),
                "last_success": (started + timedelta(seconds=1)).isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 1, "missed_runs": 3, "queue_saturated": 0,
            }},
            "metric_queue": queue_status((started + timedelta(seconds=2)).isoformat()),
            "incident_journal_error": False,
        }
        checkpoint = {"tasks": [{
            "id": "synthetic", "status": {"missed_runs": 2, "queue_saturated": 0},
        }]}
        response.read.return_value = json.dumps(status).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertFalse(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, checkpoint
            ))
            status["collectors"]["synthetic"]["missed_runs"] = 2
            status["collectors"]["synthetic"]["queue_saturated"] = 1
            response.read.return_value = json.dumps(status).encode()
            self.assertFalse(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, checkpoint
            ))
            status["collectors"]["synthetic"]["queue_saturated"] = 0
            response.read.return_value = json.dumps(status).encode()
            self.assertTrue(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, checkpoint
            ))

    def test_runtime_status_rejects_missing_checkpoint_collectors(self):
        started = datetime.now(timezone.utc)
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        status = {
            "collectors": {"synthetic": {
                "last_run": (started + timedelta(seconds=1)).isoformat(),
                "last_success": (started + timedelta(seconds=1)).isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 1, "missed_runs": 0, "queue_saturated": 0,
            }},
            "metric_queue": queue_status((started + timedelta(seconds=2)).isoformat()),
            "incident_journal_error": False,
        }
        checkpoint = {"tasks": [
            {"id": "synthetic", "status": {"missed_runs": 0, "queue_saturated": 0}},
            {"id": "previously_configured", "status": {"missed_runs": 0, "queue_saturated": 0}},
        ]}
        response.read.return_value = json.dumps(status).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertFalse(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, checkpoint
            ))

    def test_runtime_status_rejects_new_collector_failure_when_another_succeeds(self):
        started = datetime.now(timezone.utc)
        for error_field in ("collector_error", "storage_error"):
            with self.subTest(error_field=error_field):
                response = MagicMock(status=200)
                response.__enter__.return_value = response
                successful = {
                    "last_run": (started + timedelta(seconds=1)).isoformat(),
                    "last_success": (started + timedelta(seconds=1)).isoformat(),
                    "queue_lag_ms": 0, "failures": 0, "running": False,
                    "collector_error": False, "storage_error": False,
                    "sample_count": 1, "missed_runs": 0, "queue_saturated": 0,
                }
                failed = {
                    "last_run": (started + timedelta(seconds=1)).isoformat(),
                    "last_success": (started - timedelta(seconds=1)).isoformat(),
                    "queue_lag_ms": 0, "failures": 1, "running": False,
                    "collector_error": error_field == "collector_error",
                    "storage_error": error_field == "storage_error",
                    "sample_count": 0 if error_field == "collector_error" else 1,
                    "missed_runs": 0, "queue_saturated": 0,
                }
                status = {
                    "collectors": {"successful": successful, "failed": failed},
                    "metric_queue": queue_status((started + timedelta(seconds=2)).isoformat()),
                    "incident_journal_error": False,
                }
                previous = {"missed_runs": 0, "queue_saturated": 0, "failures": 0,
                            "collector_error": False, "storage_error": False}
                checkpoint = {"tasks": [
                    {"id": "successful", "status": dict(previous)},
                    {"id": "failed", "status": dict(previous)},
                ]}
                response.read.return_value = json.dumps(status).encode()
                with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
                    self.assertFalse(deploy_update._runtime_status(
                        "http://127.0.0.1/api/v1/status", started, checkpoint
                    ))

    def test_runtime_status_requires_post_handoff_queue_delivery_and_empty_backlog(self):
        started = datetime.now(timezone.utc)
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        status = {
            "collectors": {"synthetic": {
                "last_run": (started + timedelta(seconds=2)).isoformat(),
                "last_success": (started + timedelta(seconds=2)).isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 1, "missed_runs": 0, "queue_saturated": 0,
            }},
            "metric_queue": queue_status(
                (started + timedelta(seconds=1)).isoformat(),
                pending_batches=1, pending_bytes=128,
            ),
            "incident_journal_error": False,
        }
        response.read.return_value = json.dumps(status).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertFalse(deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started))

    def test_runtime_status_compares_persisted_drops_to_pre_handoff_baseline(self):
        started = datetime.now(timezone.utc)
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        status = {
            "collectors": {"synthetic": {
                "last_run": (started + timedelta(seconds=1)).isoformat(),
                "last_success": (started + timedelta(seconds=1)).isoformat(),
                "queue_lag_ms": 0, "failures": 0, "running": False,
                "collector_error": False, "storage_error": False,
                "sample_count": 1, "missed_runs": 0, "queue_saturated": 0,
            }},
            "metric_queue": queue_status(
                (started + timedelta(seconds=2)).isoformat(), dropped_batches=5,
            ),
            "incident_journal_error": False,
        }
        response.read.return_value = json.dumps(status).encode()
        with patch.object(deploy_update, "_loopback_urlopen", return_value=response):
            self.assertTrue(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, dropped_baseline=5,
            ))
            self.assertFalse(deploy_update._runtime_status(
                "http://127.0.0.1/api/v1/status", started, dropped_baseline=4,
            ))

            status["metric_queue"] = queue_status((started - timedelta(seconds=1)).isoformat())
            response.read.return_value = json.dumps(status).encode()
            self.assertFalse(deploy_update._runtime_status("http://127.0.0.1/api/v1/status", started))

    def test_restart_failure_restores_previous_release(self):
        self.start_exception = RuntimeError("synthetic start failure")
        self.health.side_effect = lambda _url: (self.root / "current").resolve() == self.previous
        self.status_check.side_effect = lambda _url: (self.root / "current").resolve() == self.previous
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_nonzero_restart_status_restores_previous_release(self):
        self.start_returncode = 1
        self.health.side_effect = lambda _url: (self.root / "current").resolve() == self.previous
        self.status_check.side_effect = lambda _url: (self.root / "current").resolve() == self.previous
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_stop_exit_failure_prevents_candidate_start_even_when_systemctl_restart_would_succeed(self):
        stopped = False
        commands = []

        def runner(args, **_kwargs):
            nonlocal stopped
            command = args[1]
            commands.append(command)
            if command == "show":
                prop = next(arg.split("=", 1)[1] for arg in args if arg.startswith("--property="))
                if prop == "ActiveState":
                    return SimpleNamespace(returncode=0, stdout="inactive" if stopped else "active\n")
                if prop == "Result":
                    return SimpleNamespace(returncode=0, stdout="exit-code" if stopped else "success\n")
                self.fail(f"unexpected systemd property: {prop}")
            if command == "stop":
                stopped = True
                return SimpleNamespace(returncode=0)
            if command == "restart":
                return SimpleNamespace(returncode=0)
            if command == "start":
                return SimpleNamespace(returncode=0)
            self.fail(f"unexpected systemctl command: {command}")

        self.runner.side_effect = runner
        self.health.side_effect = None
        self.health.return_value = True
        self.status_check.side_effect = None
        self.status_check.return_value = True
        with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.assertIn("stop", commands)
        self.assertEqual(commands.count("start"), 0, "candidate started after previous process failed to stop cleanly")
        self.assertEqual(commands.count("restart"), 1, "updater did not restart the previous release")

    def test_failed_rollback_restart_reports_required_operator_attention(self):
        self.restart_returncode = 1
        self.health.side_effect = lambda _url: False
        self.status_check.side_effect = lambda _url: False
        with self.assertRaisesRegex(RuntimeError, "rollback requires attention"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        commands = [call.args[0][1] for call in self.runner.call_args_list]
        self.assertEqual(commands.count("start"), 1)
        self.assertEqual(commands.count("restart"), 1)

    def test_candidate_switch_directory_sync_failure_restores_previous_before_restart(self):
        self.health.side_effect = lambda _url: True
        self.status_check.side_effect = lambda _url: True
        with patch.object(deploy_update.os, "fsync", side_effect=[OSError("synthetic directory sync failure"), None]) as sync:
            with self.assertRaisesRegex(RuntimeError, "previous release was restored"):
                self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.assertEqual(sync.call_count, 2)
        self.runner.assert_called_once_with(
            ["/usr/bin/systemctl", "restart", "homemonitor.service"], check=False, timeout=30,
        )

    def test_candidate_switch_failure_before_replace_does_not_restart_previous(self):
        def fail_before_replace(current, release):
            if release == self.candidate:
                raise OSError("synthetic temporary symlink creation failure")

        with patch.object(deploy_update, "_switch", side_effect=fail_before_replace):
            with self.assertRaisesRegex(RuntimeError, "update failed"):
                self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.runner.assert_not_called()

    def test_rejects_candidate_outside_release_store(self):
        outside = Path(self.temp.name) / "outside"
        outside.mkdir()
        with self.assertRaisesRegex(ValueError, "candidate"):
            update_release(self.root, outside, "homemonitor.service", "http://127.0.0.1/healthz", "http://127.0.0.1/api/v1/status", runner=self.runner, health_check=self.health)
        self.runner.assert_not_called()

    def test_rejects_install_root_beneath_symlinked_ancestor_before_restart(self):
        alias = Path(self.temp.name) / "linked-root"
        alias.symlink_to(self.temp.name, target_is_directory=True)
        aliased_root = alias / "install"
        aliased_candidate = aliased_root / "releases" / "candidate"
        with self.assertRaisesRegex(ValueError, "installation root"):
            deploy_update._validated_paths(aliased_root, aliased_candidate)
        self.runner.assert_not_called()

    def test_rejects_remote_health_endpoint(self):
        with self.assertRaisesRegex(ValueError, "loopback"):
            update_release(self.root, self.candidate, "homemonitor.service", "https://example.com/healthz", "http://127.0.0.1/api/v1/status", runner=self.runner, health_check=self.health)
        self.runner.assert_not_called()

    def test_rejects_remote_status_endpoint(self):
        with self.assertRaisesRegex(ValueError, "status endpoint"):
            update_release(self.root, self.candidate, "homemonitor.service", "http://127.0.0.1/healthz", "https://example.com/api/v1/status", runner=self.runner, health_check=self.health)
        self.runner.assert_not_called()

    def test_loopback_urls_require_literal_loopback_addresses(self):
        self.assertTrue(deploy_update._loopback_http_url("http://127.0.0.1:8080/healthz"))
        self.assertTrue(deploy_update._loopback_http_url("http://[::1]:8080/healthz"))
        self.assertFalse(deploy_update._loopback_http_url("http://localhost:8080/healthz"))
        self.assertFalse(deploy_update._loopback_http_url("http://rebindable.example/healthz"))

    def test_health_probe_uses_proxy_free_opener(self):
        response = MagicMock(status=200)
        response.__enter__.return_value = response
        response.read.return_value = b"ok\n"
        proxy_handler = Mock()
        with (
            patch.object(deploy_update, "ProxyHandler", return_value=proxy_handler) as make_proxy,
            patch.object(deploy_update, "build_opener") as make_opener,
        ):
            make_opener.return_value.open.return_value = response
            self.assertTrue(deploy_update._health("http://127.0.0.1/healthz"))
        make_proxy.assert_called_once_with({})
        make_opener.assert_called_once()
        self.assertEqual(make_opener.call_args.args[0], proxy_handler)
        self.assertIsInstance(make_opener.call_args.args[1], deploy_update._NoRedirectHandler)

    def test_readiness_probe_rejects_redirects(self):
        response = MagicMock()
        proxy_handler = Mock()
        opener = Mock()
        opener.open.return_value = response
        with (
            patch.object(deploy_update, "ProxyHandler", return_value=proxy_handler),
            patch.object(deploy_update, "build_opener", return_value=opener) as make_opener,
        ):
            deploy_update._loopback_urlopen("http://127.0.0.1/healthz", timeout=1)
        redirect_handlers = [
            handler for handler in make_opener.call_args.args
            if isinstance(handler, deploy_update.HTTPRedirectHandler)
        ]
        self.assertEqual(len(redirect_handlers), 1)
        request = Mock()
        self.assertIsNone(redirect_handlers[0].redirect_request(request, response, 302, "Found", {}, "https://example.com/"))

    def test_rejects_release_with_changed_file_after_manifest_creation(self):
        (self.candidate / "web" / "index.html").write_text("changed\n")
        with self.assertRaisesRegex(ValueError, "candidate"):
            self.update()
        self.runner.assert_not_called()

    def test_preflight_failure_leaves_previous_release_running(self):
        self.candidate_check.side_effect = [True, False]
        with self.assertRaisesRegex(RuntimeError, "preflight"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.runner.assert_not_called()

    def test_previous_release_config_incompatibility_prevents_update(self):
        self.candidate_check.return_value = False
        with self.assertRaisesRegex(RuntimeError, "previous release"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.candidate_check.assert_called_once_with(self.previous / "homemonitor", "synthetic-config.yaml", str(self.data_dir))
        self.runner.assert_not_called()

    def test_insufficient_free_space_leaves_previous_release_running(self):
        with patch.object(deploy_update.shutil, "disk_usage", return_value=SimpleNamespace(free=10)):
            with self.assertRaisesRegex(RuntimeError, "free space"):
                update_release(
                    self.root, self.candidate, "homemonitor.service", "http://127.0.0.1:8080/healthz", "http://127.0.0.1:8080/api/v1/status",
                    config_path="synthetic-config.yaml", data_dir=str(self.data_dir), minimum_free_bytes=100,
                    runner=self.runner, health_check=self.health, status_check=self.status_check, candidate_check=self.candidate_check,
                )
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.runner.assert_not_called()

    def test_symlinked_update_lock_is_rejected_before_restart(self):
        target = Path(self.temp.name) / "unrelated-lock-target"
        target.write_text("synthetic\n")
        target.chmod(0o600)
        (self.root / ".update.lock").symlink_to(target)
        with self.assertRaisesRegex(RuntimeError, "update lock"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.runner.assert_not_called()

    def test_group_readable_update_lock_is_rejected_before_restart(self):
        lock = self.root / ".update.lock"
        lock.write_text("")
        lock.chmod(0o640)
        with self.assertRaisesRegex(RuntimeError, "update lock"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.runner.assert_not_called()

    def test_group_writable_release_binary_is_rejected_before_preflight(self):
        (self.candidate / "homemonitor").chmod(0o775)
        with self.assertRaisesRegex(ValueError, "candidate"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.candidate_check.assert_not_called()
        self.runner.assert_not_called()

    def test_group_writable_release_store_is_rejected_before_preflight(self):
        self.releases.chmod(0o775)
        with self.assertRaisesRegex(ValueError, "release store"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.candidate_check.assert_not_called()
        self.runner.assert_not_called()

    def test_world_writable_install_root_is_rejected_before_preflight(self):
        self.root.chmod(0o777)
        with self.assertRaisesRegex(ValueError, "installation root"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.candidate_check.assert_not_called()
        self.runner.assert_not_called()

    def test_insecure_data_directory_is_rejected_before_restart(self):
        self.data_dir.chmod(0o755)
        with self.assertRaisesRegex(RuntimeError, "not private"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.candidate_check.assert_not_called()
        self.runner.assert_not_called()

    def test_private_data_directory_rejects_symlinked_ancestor(self):
        alias = Path(self.temp.name) / "linked-data-root"
        alias.symlink_to(self.root, target_is_directory=True)
        self.assertFalse(deploy_update._private_data_directory(alias / "data"))

    def test_incompatible_persistent_schema_is_rejected_before_restart(self):
        compatibility = self.candidate / "COMPATIBILITY.json"
        data = json.loads(compatibility.read_text())
        data["metric_queue"] += 1
        compatibility.write_text(json.dumps(data, sort_keys=True) + "\n")
        self.write_manifest(self.candidate)
        with self.assertRaisesRegex(RuntimeError, "schemas are incompatible"):
            self.update()
        self.assertEqual((self.root / "current").resolve(), self.previous)
        self.candidate_check.assert_not_called()
        self.runner.assert_not_called()

    def test_rejects_special_file_in_release(self):
        fifo = self.candidate / "web" / "unexpected-pipe"
        fifo.parent.mkdir(exist_ok=True)
        os.mkfifo(fifo)
        with self.assertRaisesRegex(ValueError, "candidate"):
            self.update()
        self.runner.assert_not_called()


if __name__ == "__main__":
    unittest.main()
