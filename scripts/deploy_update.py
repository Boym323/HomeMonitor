#!/usr/bin/env python3
"""Switch a prepared release and roll back automatically if readiness fails."""

import argparse
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import tempfile
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, ProxyHandler, build_opener


SERVICE_NAME = re.compile(r"^[A-Za-z0-9_.@-]+\.service$")
TASK_ID = re.compile(r"^[a-z][a-z0-9_-]{0,62}$")
HOME_MONITOR_SERVICES = frozenset({
    "homemonitor.service",
    "homemonitor-poller.service",
    "homemonitor-api.service",
})
MAX_SCHEDULER_CHECKPOINT_BYTES = 256 << 10
SCHEDULER_CHECKPOINT_VERSION = 1
MAX_CHECKPOINT_INT = (1 << 63) - 1
MAX_CHECKPOINT_UINT = (1 << 64) - 1
SYSTEMCTL_PATH = "/usr/bin/systemctl"


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def _secure_directory(path):
    try:
        for component in (path, *path.parents):
            component_info = component.lstat()
            if stat.S_ISLNK(component_info.st_mode):
                return False
        info = path.lstat()
    except OSError:
        return False
    return stat.S_ISDIR(info.st_mode) and info.st_uid == os.geteuid() and (info.st_mode & 0o022) == 0


def _secure_regular_file(path):
    try:
        info = path.lstat()
    except OSError:
        return False
    return (
        stat.S_ISREG(info.st_mode)
        and info.st_uid == os.geteuid()
        and (info.st_mode & 0o022) == 0
        and (info.st_mode & 0o6000) == 0
    )


def _sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _valid_release(path):
    binary = path / "homemonitor"
    web = path / "web"
    if not (
        _secure_directory(path)
        and _secure_regular_file(binary)
        and os.access(binary, os.X_OK)
        and _secure_directory(web)
    ):
        return False
    manifest_path = path / "SHA256SUMS.json"
    if not _secure_regular_file(manifest_path) or manifest_path.stat().st_size > 1024 * 1024:
        return False
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict) or not manifest or len(manifest) > 10000:
            return False
        actual = set()
        for directory, dirnames, filenames in os.walk(path, followlinks=False):
            parent = Path(directory)
            if any(not _secure_directory(parent / name) for name in dirnames):
                return False
            for name in filenames:
                file_path = parent / name
                if not _secure_regular_file(file_path):
                    return False
                relative = file_path.relative_to(path).as_posix()
                if relative != "SHA256SUMS.json":
                    actual.add(relative)
        if actual != set(manifest):
            return False
        for relative, expected in manifest.items():
            if not isinstance(relative, str) or relative.startswith("/") or ".." in Path(relative).parts:
                return False
            if not isinstance(expected, str) or not re.fullmatch(r"[0-9a-f]{64}", expected):
                return False
            digest = _sha256(path / relative)
            if digest != expected:
                return False
        return True
    except (OSError, ValueError, TypeError):
        return False


def _schemas_compatible(previous, candidate):
    expected = {"incident_journal", "metric_queue", "scheduler_state"}
    versions = []
    for release in (previous, candidate):
        path = release / "COMPATIBILITY.json"
        try:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 4096:
                return False
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return False
        if not isinstance(data, dict) or set(data) != expected or any(type(value) is not int or value < 1 for value in data.values()):
            return False
        versions.append(data)
    return versions[0] == versions[1]


def _health(url):
    try:
        with _loopback_urlopen(url, timeout=1) as response:
            return response.status == 200 and response.read(64).strip() == b"ok"
    except Exception:
        return False


def _valid_collector_status(status):
    integer_fields = ("queue_lag_ms", "failures", "sample_count", "missed_runs", "queue_saturated")
    boolean_fields = ("running", "collector_error", "storage_error")
    if not isinstance(status, dict):
        return False
    if any(type(status.get(key)) is not int or status[key] < 0 for key in integer_fields):
        return False
    if any(type(status.get(key)) is not bool for key in boolean_fields):
        return False
    for key in ("last_run", "last_success"):
        value = status.get(key)
        if value is None:
            continue
        if not isinstance(value, str):
            return False
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return False
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return False
    return True


def _valid_metric_queue_status(status):
    integer_fields = (
        "pending_batches", "pending_bytes", "capacity_bytes", "dropped_batches", "retries", "oldest_age_ms",
    )
    boolean_fields = ("last_delivery_error", "uncertain")
    required = set(integer_fields) | set(boolean_fields)
    allowed = required | {"last_success"}
    if not isinstance(status, dict) or not required.issubset(status) or set(status) - allowed:
        return False
    if any(type(status.get(key)) is not int or status[key] < 0 for key in integer_fields):
        return False
    if any(type(status.get(key)) is not bool for key in boolean_fields):
        return False
    if (
        status["pending_batches"] > 4096
        or status["pending_bytes"] > status["capacity_bytes"]
        or status["capacity_bytes"] == 0
        or status["capacity_bytes"] > MAX_CHECKPOINT_INT
        or status["pending_bytes"] > MAX_CHECKPOINT_INT
        or status["oldest_age_ms"] > MAX_CHECKPOINT_INT
        or status["dropped_batches"] > MAX_CHECKPOINT_UINT
        or status["retries"] > MAX_CHECKPOINT_UINT
    ):
        return False
    if status["pending_batches"] == 0 and status["pending_bytes"] != 0:
        return False
    if status["pending_bytes"] == 0 and status["pending_batches"] != 0:
        return False
    if "last_success" in status:
        value = status["last_success"]
        if not isinstance(value, str):
            return False
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return False
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return False
    return True


def _read_runtime_status(url):
    try:
        with _loopback_urlopen(url, timeout=1) as response:
            if response.status != 200:
                return None
            data = response.read((1 << 20) + 1)
        if len(data) > 1 << 20:
            return None
        status = json.loads(data)
        return status if isinstance(status, dict) else None
    except Exception:
        return None


def _valid_runtime_status(status):
    return (
        isinstance(status, dict)
        and isinstance(status.get("collectors"), dict)
        and bool(status["collectors"])
        and all(_valid_collector_status(collector) for collector in status["collectors"].values())
        and status.get("incident_journal_error") is False
        and _valid_metric_queue_status(status.get("metric_queue"))
        and status["metric_queue"].get("uncertain") is False
    )


def _checkpoint_matches_runtime_baseline(checkpoint, baseline):
    if (
        not isinstance(checkpoint, dict)
        or not isinstance(checkpoint.get("tasks"), list)
        or not _valid_runtime_status(baseline)
    ):
        return False
    tasks = {}
    for task in checkpoint["tasks"]:
        if not isinstance(task, dict) or not isinstance(task.get("id"), str) or not isinstance(task.get("status"), dict):
            return False
        if task["id"] in tasks:
            return False
        tasks[task["id"]] = task["status"]
    if set(tasks) != set(baseline["collectors"]):
        return False
    for task_id, current in tasks.items():
        previous = baseline["collectors"][task_id]
        if any(current.get(field, 0) > previous[field] for field in (
            "failures", "missed_runs", "queue_saturated",
        )):
            return False
        if any(current.get(field, False) and not previous[field] for field in (
            "collector_error", "storage_error",
        )):
            return False
    return True


def _runtime_status(url, collection_not_before=None, scheduler_checkpoint=None, dropped_baseline=None):
    try:
        status = _read_runtime_status(url)
        if not _valid_runtime_status(status):
            return False
        if collection_not_before is None:
            return True
        if collection_not_before.tzinfo is None or collection_not_before.utcoffset() is None:
            return False
        checkpoint_tasks = {}
        due_collectors = set()
        if scheduler_checkpoint is not None:
            if not isinstance(scheduler_checkpoint, dict) or not isinstance(scheduler_checkpoint.get("tasks"), list):
                return False
            checkpoint_saved_at = scheduler_checkpoint.get("saved_at")
            if checkpoint_saved_at is not None:
                try:
                    saved_at = datetime.fromisoformat(checkpoint_saved_at.replace("Z", "+00:00"))
                except (AttributeError, ValueError):
                    return False
                if saved_at.tzinfo is None or saved_at.utcoffset() is None:
                    return False
            for task in scheduler_checkpoint["tasks"]:
                if not isinstance(task, dict) or not isinstance(task.get("id"), str) or not isinstance(task.get("status"), dict):
                    return False
                if checkpoint_saved_at is not None:
                    try:
                        next_run = datetime.fromisoformat(task["next_run"].replace("Z", "+00:00"))
                    except (KeyError, AttributeError, ValueError):
                        return False
                    if next_run.tzinfo is None or next_run.utcoffset() is None:
                        return False
                    if next_run <= datetime.now(timezone.utc):
                        due_collectors.add(task["id"])
                checkpoint_tasks[task["id"]] = task["status"]
            if set(checkpoint_tasks) != set(status["collectors"]):
                return False
            for collector_id, collector in status["collectors"].items():
                previous = checkpoint_tasks.get(collector_id)
                if previous is None:
                    continue
                if any(collector[field] > previous.get(field, 0) for field in (
                    "failures", "missed_runs", "queue_saturated",
                )):
                    return False
                if any(collector[field] and not previous.get(field, False) for field in (
                    "collector_error", "storage_error",
                )):
                    return False
        queue = status["metric_queue"]
        if (
            queue["pending_batches"] != 0 or queue["pending_bytes"] != 0
            or queue["dropped_batches"] > (0 if dropped_baseline is None else dropped_baseline)
            or queue["last_delivery_error"]
        ):
            return False
        queue_last_success = queue.get("last_success")
        if not queue_last_success:
            return False
        queue_success_at = datetime.fromisoformat(queue_last_success.replace("Z", "+00:00"))
        if queue_success_at < collection_not_before or queue_success_at > datetime.now(timezone.utc) + timedelta(seconds=5):
            return False
        successful_collectors = set()
        for collector_id, collector in status["collectors"].items():
            last_run = collector.get("last_run")
            last_success = collector.get("last_success")
            if not last_run or not last_success or collector["sample_count"] < 1:
                continue
            if collector["collector_error"] or collector["storage_error"]:
                continue
            collector_success_at = datetime.fromisoformat(last_success.replace("Z", "+00:00"))
            if (
                datetime.fromisoformat(last_run.replace("Z", "+00:00")) >= collection_not_before
                and collector_success_at >= collection_not_before
                and queue_success_at >= collector_success_at
            ):
                successful_collectors.add(collector_id)
        return bool(successful_collectors) and due_collectors.issubset(successful_collectors)
    except Exception:
        return False


def _loopback_urlopen(url, timeout):
    # Keep readiness requests on loopback; ignore proxy settings and redirects.
    return build_opener(ProxyHandler({}), _NoRedirectHandler()).open(url, timeout=timeout)


def _fresh_scheduler_checkpoint(data_dir, not_before, *, include_data=False):
    if not_before.tzinfo is None or not_before.utcoffset() != timedelta(0):
        return False
    path = Path(data_dir) / "scheduler-state.json"
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_mode & 0o077
                or info.st_size > MAX_SCHEDULER_CHECKPOINT_BYTES
            ):
                return False
            data = stream.read(MAX_SCHEDULER_CHECKPOINT_BYTES + 1)
        if len(data) > MAX_SCHEDULER_CHECKPOINT_BYTES:
            return False
        checkpoint = json.loads(data)
        if (
            not isinstance(checkpoint, dict)
            or set(checkpoint) != {"version", "saved_at", "tasks"}
            or type(checkpoint.get("version")) is not int
            or checkpoint.get("version") != SCHEDULER_CHECKPOINT_VERSION
            or not isinstance(checkpoint.get("tasks"), list)
            or not checkpoint["tasks"]
            or len(checkpoint["tasks"]) > 512
            or not isinstance(checkpoint.get("saved_at"), str)
        ):
            return False
        saved_at = datetime.fromisoformat(checkpoint["saved_at"].replace("Z", "+00:00"))
        if saved_at.tzinfo is None or saved_at.utcoffset() is None:
            return False
        saved_at = saved_at.astimezone(timezone.utc)
        seen = set()
        for task in checkpoint["tasks"]:
            if not isinstance(task, dict) or set(task) != {"id", "config_fingerprint", "next_run", "backoff_ns", "status"}:
                return False
            task_id = task.get("id")
            fingerprint = task.get("config_fingerprint", "")
            next_run_raw = task.get("next_run")
            backoff = task.get("backoff_ns")
            status = task.get("status", {})
            if (
                not isinstance(task_id, str)
                or not TASK_ID.fullmatch(task_id)
                or task_id in seen
                or not isinstance(fingerprint, str)
                or len(fingerprint) > 128
                or not isinstance(next_run_raw, str)
                or type(backoff) is not int
                or not 1_000_000_000 <= backoff <= 86_400_000_000_000
                or not isinstance(status, dict)
            ):
                return False
            seen.add(task_id)
            next_run = datetime.fromisoformat(next_run_raw.replace("Z", "+00:00"))
            if next_run.tzinfo is None or next_run.utcoffset() is None:
                return False
            delta = next_run.astimezone(timezone.utc) - saved_at
            if delta < -timedelta(hours=24) or delta > timedelta(hours=25):
                return False
            for key, value in status.items():
                if key in {"last_run", "last_success"}:
                    if not isinstance(value, str):
                        return False
                    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
                    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
                        return False
                elif key in {"queue_lag_ms", "failures", "sample_count", "missed_runs", "queue_saturated"}:
                    maximum = MAX_CHECKPOINT_INT if key in {"queue_lag_ms", "sample_count"} else MAX_CHECKPOINT_UINT
                    if type(value) is not int or value < 0 or value > maximum:
                        return False
                elif key in {"running", "collector_error", "storage_error"}:
                    if type(value) is not bool:
                        return False
                else:
                    return False
        fresh = not_before <= saved_at <= datetime.now(timezone.utc) + timedelta(seconds=5)
        return checkpoint if fresh and include_data else fresh
    except (OSError, ValueError, TypeError, OverflowError):
        return False


def _loopback_http_url(url):
    parsed = urlparse(url)
    if parsed.scheme != "http" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        return False
    try:
        address = ipaddress.ip_address(parsed.hostname)
        _ = parsed.port
    except ValueError:
        return False
    return address.is_loopback


def _wait_ready(health_url, status_url, timeout, health_check, status_check, readiness_check=None, failure_check=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if health_check(health_url) and status_check(status_url) and (readiness_check is None or readiness_check()):
            return True
        if failure_check is not None and failure_check():
            return False
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))
    return False


def _preflight(binary, config_path, data_dir):
    command = [str(binary), "validate-config"]
    if config_path:
        command.extend(("--config", str(config_path)))
    if data_dir:
        command.extend(("--data-dir", str(data_dir)))
    try:
        result = subprocess.run(command, check=False, capture_output=True, timeout=10)
        return result.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


def _private_data_directory(path):
    if not path:
        return False
    directory = Path(path).absolute()
    try:
        for component in (directory, *directory.parents):
            component_info = component.lstat()
            if stat.S_ISLNK(component_info.st_mode):
                return False
        info = directory.lstat()
    except OSError:
        return False
    return stat.S_ISDIR(info.st_mode) and info.st_mode & 0o077 == 0


def _systemctl_value(runner, service, prop):
    try:
        result = runner(
            [SYSTEMCTL_PATH, "show", f"--property={prop}", "--value", service],
            check=False, capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError("could not inspect HomeMonitor service state") from exc
    if result.returncode != 0 or not isinstance(result.stdout, str):
        raise RuntimeError("could not inspect HomeMonitor service state")
    return result.stdout.strip()


def _start_candidate(runner, service):
    state = _systemctl_value(runner, service, "ActiveState")
    if state == "active":
        stopped = runner([SYSTEMCTL_PATH, "stop", service], check=False, timeout=30)
        if stopped.returncode != 0:
            raise RuntimeError("systemd stop returned failure")
        state = _systemctl_value(runner, service, "ActiveState")
        if state not in {"inactive", "failed"}:
            raise RuntimeError("previous service did not stop")
        if _systemctl_value(runner, service, "Result") != "success":
            raise RuntimeError("previous service exited unsuccessfully while stopping")
    elif state not in {"inactive", "failed"}:
        raise RuntimeError("HomeMonitor service is not in a stable state")

    started = runner([SYSTEMCTL_PATH, "start", service], check=False, timeout=30)
    if started.returncode != 0:
        raise RuntimeError("systemd start returned failure")


def _validated_paths(root, candidate):
    root = Path(root).absolute()
    releases = root / "releases"
    current = root / "current"
    if not _secure_directory(root):
        raise ValueError("installation root must be an owned real directory without group/world write access")
    if not _secure_directory(releases):
        raise ValueError("release store must be an owned real directory without group/world write access")
    candidate = Path(candidate).absolute()
    if candidate.parent != releases or not _valid_release(candidate):
        raise ValueError("candidate must be a real direct child of the release store")
    if not current.is_symlink():
        raise ValueError("current must already point to a known release")
    previous = (root / os.readlink(current)).absolute()
    if previous.parent != releases or previous == candidate or not _valid_release(previous):
        raise ValueError("current does not point to a distinct valid previous release")
    return root, releases, current, previous, candidate


def _switch(current, release):
    fd, temp_name = tempfile.mkstemp(prefix=".current-", dir=current.parent)
    os.close(fd)
    os.unlink(temp_name)
    try:
        os.symlink(os.path.relpath(release, current.parent), temp_name)
        os.replace(temp_name, current)
        dir_fd = os.open(current.parent, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    finally:
        if os.path.lexists(temp_name):
            os.unlink(temp_name)


def _open_update_lock(path):
    flags = os.O_CREAT | os.O_RDWR
    no_follow = getattr(os, "O_NOFOLLOW", None)
    if no_follow is not None:
        flags |= no_follow
    try:
        fd = os.open(path, flags, 0o600)
    except OSError as exc:
        raise RuntimeError("update lock is unavailable or unsafe") from exc
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077:
            raise RuntimeError("update lock is unavailable or unsafe")
        if no_follow is None:
            path_info = os.lstat(path)
            if (
                not stat.S_ISREG(path_info.st_mode)
                or path_info.st_mode & 0o077
                or not os.path.samestat(info, path_info)
            ):
                raise RuntimeError("update lock is unavailable or unsafe")
        return fd
    except Exception:
        os.close(fd)
        raise


def update_release(
    root, candidate, service, health_url, status_url, timeout=120, *, config_path="", data_dir="",
    minimum_free_bytes=2 << 30, runner=None, health_check=None, status_check=None,
    candidate_check=None, checkpoint_check=None, collection_check=None, runtime_status_reader=None,
):
    """Activate candidate, then restore and restart the previous release on failure."""
    if not SERVICE_NAME.fullmatch(service) or service not in HOME_MONITOR_SERVICES:
        raise ValueError("service must be a HomeMonitor unit")
    if timeout <= 0 or timeout > 300:
        raise ValueError("health-check timeout must be between 0 and 300 seconds")
    if minimum_free_bytes < 0:
        raise ValueError("minimum free space cannot be negative")
    if not _loopback_http_url(health_url):
        raise ValueError("health endpoint must use HTTP on loopback")
    if not _loopback_http_url(status_url):
        raise ValueError("status endpoint must use HTTP on loopback")
    root, _, current, previous, candidate = _validated_paths(root, candidate)
    if not config_path or not data_dir:
        raise ValueError("config and data directory are required for update preflight")
    runner = runner or subprocess.run
    health_check = health_check or _health
    status_check = status_check or _runtime_status
    runtime_status_reader = runtime_status_reader or _read_runtime_status
    candidate_check = candidate_check or _preflight
    if checkpoint_check is None:
        checkpoint_check = lambda path, not_before: _fresh_scheduler_checkpoint(path, not_before, include_data=True)
    handoff_required = service in {"homemonitor.service", "homemonitor-poller.service"}
    lock_path = root / ".update.lock"
    lock_fd = _open_update_lock(lock_path)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError as exc:
        os.close(lock_fd)
        raise RuntimeError("another HomeMonitor update is in progress") from exc
    try:
        # Revalidate under the lock in case another update completed meanwhile.
        _, _, current, previous, candidate = _validated_paths(root, candidate)
        if not _schemas_compatible(previous, candidate):
            raise RuntimeError("candidate persistent-data schemas are incompatible")
        if not _private_data_directory(data_dir):
            raise RuntimeError("persistent data directory is missing or not private")
        if not candidate_check(previous / "homemonitor", config_path, data_dir):
            raise RuntimeError("previous release cannot read the active collector configuration")
        if not candidate_check(candidate / "homemonitor", config_path, data_dir):
            raise RuntimeError("candidate binary, collector configuration, or data-directory preflight failed")
        if shutil.disk_usage(root).free < minimum_free_bytes:
            raise RuntimeError("filesystem free space is below the configured reserve")
        handoff_baseline = None
        if handoff_required:
            handoff_baseline = runtime_status_reader(status_url)
            if not _valid_runtime_status(handoff_baseline):
                raise RuntimeError("current poller status is unavailable for update baseline")
        handoff_started_at = datetime.now(timezone.utc)
        handoff_checkpoint = None

        def read_checkpoint(not_before):
            nonlocal handoff_checkpoint
            checkpoint = checkpoint_check(data_dir, not_before)
            if not checkpoint:
                return None
            if isinstance(checkpoint, dict):
                if not _checkpoint_matches_runtime_baseline(checkpoint, handoff_baseline):
                    return None
                handoff_checkpoint = checkpoint
            return checkpoint

        def readiness_check(not_before, *, use_handoff_checkpoint=False):
            if not handoff_required:
                return True
            checkpoint = read_checkpoint(not_before)
            if checkpoint is None and use_handoff_checkpoint:
                checkpoint = handoff_checkpoint
            if not checkpoint:
                return False
            if collection_check is None and not isinstance(checkpoint, dict):
                return False
            if collection_check is not None:
                return collection_check(status_url, not_before)
            baseline = checkpoint if isinstance(checkpoint, dict) else None
            return _runtime_status(
                status_url, not_before, baseline,
                dropped_baseline=handoff_baseline["metric_queue"]["dropped_batches"],
            )

        try:
            _switch(current, candidate)
            _start_candidate(runner, service)

            def candidate_failed():
                try:
                    state = _systemctl_value(runner, service, "ActiveState")
                    result = _systemctl_value(runner, service, "Result")
                except RuntimeError:
                    return False
                # Restart=on-failure can leave systemd in "activating" while
                # it retries a process that has already exited. Stop that loop
                # through the normal rollback restart as soon as the failure
                # result is visible.
                return state in {"activating", "failed"} and result != "success"

            if _wait_ready(
                health_url, status_url, timeout, health_check, status_check,
                lambda: readiness_check(handoff_started_at),
                candidate_failed,
            ):
                return candidate
            raise RuntimeError("candidate readiness check timed out")
        except Exception as update_error:
            try:
                activation_unchanged = current.is_symlink() and current.resolve(strict=True) == previous
            except OSError:
                activation_unchanged = False
            if activation_unchanged:
                raise RuntimeError(f"update failed before release activation: {update_error}") from update_error
            if handoff_required and handoff_checkpoint is None:
                # The candidate may fail before its first readiness probe. Its
                # predecessor's clean stop still wrote the handoff checkpoint.
                read_checkpoint(handoff_started_at)
            try:
                _switch(current, previous)
                rollback_started_at = datetime.now(timezone.utc)
                rollback = runner([SYSTEMCTL_PATH, "restart", service], check=False, timeout=30)
                if rollback.returncode != 0 or not _wait_ready(
                    health_url, status_url, timeout, health_check, status_check,
                    lambda: readiness_check(rollback_started_at, use_handoff_checkpoint=True),
                ):
                    raise RuntimeError("previous release did not pass rollback health check")
            except Exception as rollback_error:
                raise RuntimeError(f"update failed ({update_error}); rollback requires attention ({rollback_error})") from update_error
            raise RuntimeError(f"update failed and previous release was restored: {update_error}") from update_error
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", required=True, help="installation root with releases/ and current symlink")
    parser.add_argument("--candidate", required=True, help="prepared release directory under ROOT/releases")
    parser.add_argument(
        "--service", required=True, choices=sorted(HOME_MONITOR_SERVICES),
        help="HomeMonitor service unit to restart; VictoriaMetrics is upgraded separately",
    )
    parser.add_argument("--health-url", required=True, help="HTTP loopback /healthz endpoint")
    parser.add_argument("--status-url", required=True, help="HTTP loopback /api/v1/status endpoint")
    parser.add_argument("--config", required=True, help="external collector inventory for offline preflight")
    parser.add_argument("--data-dir", required=True, help="private persistent data directory for queue and scheduler state")
    parser.add_argument("--timeout", type=float, default=120, help="candidate readiness-check budget in seconds; maximum 300")
    parser.add_argument("--minimum-free-bytes", type=int, default=2 << 30, help="minimum free filesystem space required before activation")
    args = parser.parse_args()
    update_release(args.root, args.candidate, args.service, args.health_url, args.status_url, args.timeout, config_path=args.config, data_dir=args.data_dir, minimum_free_bytes=args.minimum_free_bytes)
    print(f"Activated {Path(args.candidate).name}; {args.service} passed health check")


if __name__ == "__main__":
    main()
