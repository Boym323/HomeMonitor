#!/usr/bin/env python3
"""Create or safely restore a consistent offline DEV backup."""

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import sys
import tarfile
import tempfile

MAX_ARCHIVE_BYTES = 1 * 1024**3
MIN_FREE_BYTES = 2 * 1024**3
MAX_MEMBERS = 100_000
MAX_MANIFEST_BYTES = 16 * 1024**2

if sys.version_info < (3, 12):
    raise SystemExit("backup tooling requires Python 3.12 or newer")


def reject_symlinks(root: Path) -> None:
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"backup input must be a real directory: {root.name}")
    for path in root.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"backup input contains a symlink: {path.name}")
        if not path.is_dir() and not path.is_file():
            raise ValueError(f"backup input contains a special file: {path.name}")


def has_symlink_component(path: Path) -> bool:
    absolute = Path(os.path.abspath(path))
    return any(component.is_symlink() for component in (absolute, *absolute.parents))


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def create(data: Path, config: Path, output: Path, victoria_data: Path | None = None) -> None:
    if data.is_symlink() or config.is_symlink() or (victoria_data is not None and victoria_data.is_symlink()):
        raise ValueError("backup input root cannot be a symlink")
    if victoria_data is None:
        raise ValueError("VictoriaMetrics data directory is required for a complete backup")
    output = Path(os.path.abspath(output))
    if output.exists() or has_symlink_component(output):
        raise ValueError("output must be a new file in a real directory")
    data, config, victoria_data = data.resolve(), config.resolve(), victoria_data.resolve()
    inputs = (data, config, victoria_data)
    if len(set(inputs)) != len(inputs):
        raise ValueError("backup inputs must be distinct directories")
    if any(output.is_relative_to(root) for root in inputs):
        raise ValueError("backup output cannot be inside its input directories")
    for root in inputs:
        reject_symlinks(root)
    output.parent.mkdir(parents=True, exist_ok=True)
    entries = [path for root in inputs for path in root.rglob("*")]
    files = [path for path in entries if path.is_file()]
    # tarfile recursively emits each input root and every descendant exactly once.
    if len(entries) + len(inputs) + 1 > MAX_MEMBERS:
        raise ValueError("backup member limit exceeded")
    source_bytes = sum(path.stat().st_size for path in files)
    if source_bytes > MAX_ARCHIVE_BYTES:
        raise ValueError("uncompressed backup size limit exceeded")
    disk = os.statvfs(output.parent)
    if source_bytes + MIN_FREE_BYTES > disk.f_bavail * disk.f_frsize:
        raise ValueError("insufficient free disk for backup while preserving a 2 GiB reserve")
    try:
        fd, tmp_name = tempfile.mkstemp(prefix=".homemonitor-backup-", dir=output.parent)
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "wb") as raw, tarfile.open(fileobj=raw, mode="w:gz") as archive:
            manifest = []
            for root_name, root in (("data", data), ("victoriametrics", victoria_data), ("config", config)):
                archive.add(root, arcname=root_name, recursive=True)
                for path in root.rglob("*"):
                    if path.is_file():
                        digest = sha256_file(path)
                        manifest.append({"path": f"{root_name}/{path.relative_to(root).as_posix()}", "size": path.stat().st_size, "sha256": digest})
            payload = json.dumps({"version": 1, "files": manifest}, sort_keys=True).encode()
            if len(payload) > MAX_MANIFEST_BYTES:
                raise ValueError("backup manifest size limit exceeded")
            info = tarfile.TarInfo("manifest.json")
            info.size = len(payload); info.mode = 0o600
            import io
            archive.addfile(info, io.BytesIO(payload))
        with tarfile.open(tmp_name, "r:gz") as check:
            checked_members = check.getmembers()
            if len(checked_members) > MAX_MEMBERS:
                raise ValueError("backup member limit exceeded")
            if sum(member.size for member in checked_members) > MAX_ARCHIVE_BYTES:
                raise ValueError("uncompressed backup size limit exceeded")
        if Path(tmp_name).stat().st_size > MAX_ARCHIVE_BYTES:
            raise ValueError("compressed backup size limit exceeded")
        os.link(tmp_name, output)
        os.unlink(tmp_name)
        dir_fd = os.open(output.parent, os.O_RDONLY)
        try: os.fsync(dir_fd)
        finally: os.close(dir_fd)
    except Exception:
        if "tmp_name" in locals(): Path(tmp_name).unlink(missing_ok=True)
        raise


def restore(archive_path: Path, destination: Path) -> None:
    if archive_path.is_symlink() or not archive_path.is_file():
        raise ValueError("archive must be a regular file")
    if archive_path.stat().st_size > MAX_ARCHIVE_BYTES:
        raise ValueError("archive size limit exceeded")
    destination = Path(os.path.abspath(destination))
    if destination.exists() or has_symlink_component(destination):
        raise ValueError("restore destination must not already exist")
    destination.parent.mkdir(parents=True, exist_ok=True)
    disk = os.statvfs(destination.parent)
    free_at_start = disk.f_bavail * disk.f_frsize
    staging = Path(tempfile.mkdtemp(prefix=".homemonitor-restore-", dir=destination.parent))
    manifest = None
    try:
        with tarfile.open(archive_path, "r|gz") as source:
            total, count = 0, 0
            names, roots = set(), {}
            for member in source:
                count += 1
                if count > MAX_MEMBERS:
                    raise ValueError("archive member limit exceeded")
                path = PurePosixPath(member.name)
                if path.is_absolute() or any(part in ("", ".", "..") for part in path.parts):
                    raise ValueError("archive contains an unsafe path")
                if len(member.name) > 4096:
                    raise ValueError("archive path limit exceeded")
                if member.name != path.as_posix():
                    raise ValueError("archive path is not canonical")
                if path.parts[0] not in ("data", "victoriametrics", "config", "manifest.json"):
                    raise ValueError("archive contains an unexpected root")
                if member.name in names:
                    raise ValueError("archive contains a duplicate path")
                names.add(member.name)
                if not (member.isdir() or member.isfile()):
                    raise ValueError("archive contains a link or special file")
                total += member.size
                if total > MAX_ARCHIVE_BYTES:
                    raise ValueError("uncompressed backup size limit exceeded")
                if total + MIN_FREE_BYTES > free_at_start:
                    raise ValueError("insufficient free disk for restore while preserving a 2 GiB reserve")
                if len(path.parts) == 1 and path.parts[0] != "manifest.json":
                    roots[path.parts[0]] = member.isdir()
                if member.name == "manifest.json":
                    if not member.isfile() or member.size > MAX_MANIFEST_BYTES:
                        raise ValueError("invalid or oversized backup manifest")
                    stream = source.extractfile(member)
                    if stream is None:
                        raise ValueError("backup manifest is unreadable")
                    manifest = json.loads(stream.read(member.size + 1))
                    continue
                source.extract(member, staging, filter="data")
        if roots != {"data": True, "victoriametrics": True, "config": True}:
            raise ValueError("archive must contain data/, victoriametrics/, and config/ directories")
        if manifest is None:
            raise ValueError("backup manifest is missing")
        if manifest.get("version") != 1 or not isinstance(manifest.get("files"), list):
            raise ValueError("invalid backup manifest")
        listed = {item.get("path"): item for item in manifest["files"] if isinstance(item, dict)}
        if len(listed) != len(manifest["files"]):
            raise ValueError("backup manifest contains duplicate or invalid entries")
        actual = {p.relative_to(staging).as_posix(): p for p in staging.rglob("*") if p.is_file()}
        if set(listed) != set(actual):
            raise ValueError("backup manifest file set does not match archive")
        for name, path in actual.items():
            item = listed[name]
            if item.get("size") != path.stat().st_size or item.get("sha256") != sha256_file(path):
                raise ValueError("backup manifest verification failed")
        for path in staging.rglob("*"):
            path.chmod(0o700 if path.is_dir() else 0o600)
        staging.chmod(0o700)
        os.rename(staging, destination)
    except Exception:
        import shutil
        shutil.rmtree(staging, ignore_errors=True)
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    backup = actions.add_parser("create")
    backup.add_argument("--data", type=Path, required=True)
    backup.add_argument("--victoria-data", type=Path, required=True)
    backup.add_argument("--config", type=Path, required=True)
    backup.add_argument("--output", type=Path, required=True)
    recovery = actions.add_parser("restore")
    recovery.add_argument("--archive", type=Path, required=True)
    recovery.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "create":
        create(args.data, args.config, args.output, args.victoria_data)
    else:
        restore(args.archive, args.destination)


if __name__ == "__main__":
    main()
