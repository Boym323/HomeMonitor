#!/usr/bin/env python3
"""Create or safely restore an offline DEV backup containing data/ and config/."""

import argparse
import os
from pathlib import Path, PurePosixPath
import sys
import tarfile

MAX_ARCHIVE_BYTES = 1 * 1024**3
MIN_FREE_BYTES = 2 * 1024**3
MAX_MEMBERS = 100_000

if sys.version_info < (3, 12):
    raise SystemExit("backup tooling requires Python 3.12 or newer")


def reject_symlinks(root: Path) -> None:
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"backup input must be a real directory: {root.name}")
    for path in root.rglob("*"):
        if path.is_symlink():
            raise ValueError(f"backup input contains a symlink: {path.name}")


def create(data: Path, config: Path, output: Path) -> None:
    if data.is_symlink() or config.is_symlink():
        raise ValueError("backup input root cannot be a symlink")
    data, config, output = data.resolve(), config.resolve(), output.resolve()
    if output.exists() or output.parent.is_symlink():
        raise ValueError("output must be a new file in a real directory")
    if output.is_relative_to(data) or output.is_relative_to(config):
        raise ValueError("backup output cannot be inside its input directories")
    reject_symlinks(data)
    reject_symlinks(config)
    output.parent.mkdir(parents=True, exist_ok=True)
    source_bytes = sum(path.stat().st_size for root in (data, config) for path in root.rglob("*") if path.is_file())
    disk = os.statvfs(output.parent)
    if source_bytes + MIN_FREE_BYTES > disk.f_bavail * disk.f_frsize:
        raise ValueError("insufficient free disk for backup while preserving a 2 GiB reserve")
    try:
        fd = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as raw, tarfile.open(fileobj=raw, mode="w:gz") as archive:
            archive.add(data, arcname="data", recursive=True)
            archive.add(config, arcname="config", recursive=True)
    except Exception:
        output.unlink(missing_ok=True)
        raise


def restore(archive_path: Path, destination: Path) -> None:
    if archive_path.is_symlink() or not archive_path.is_file():
        raise ValueError("archive must be a regular file")
    if archive_path.stat().st_size > MAX_ARCHIVE_BYTES:
        raise ValueError("archive size limit exceeded")
    destination.mkdir(parents=True, exist_ok=True)
    if destination.is_symlink() or any(destination.iterdir()):
        raise ValueError("restore destination must be an empty real directory")
    with tarfile.open(archive_path, "r:gz") as source:
        members = source.getmembers()
        if len(members) > MAX_MEMBERS:
            raise ValueError("archive member limit exceeded")
        total = 0
        names = set()
        roots = {}
        for member in members:
            path = PurePosixPath(member.name)
            if path.is_absolute() or any(part in ("", ".", "..") for part in path.parts):
                raise ValueError("archive contains an unsafe path")
            if len(member.name) > 4096:
                raise ValueError("archive path limit exceeded")
            if member.name != path.as_posix():
                raise ValueError("archive path is not canonical")
            if path.parts[0] not in ("data", "config"):
                raise ValueError("archive contains an unexpected root")
            if len(path.parts) == 1:
                roots[path.parts[0]] = member.isdir()
            if member.name in names:
                raise ValueError("archive contains a duplicate path")
            names.add(member.name)
            if not (member.isdir() or member.isfile()):
                raise ValueError("archive contains a link or special file")
            total += member.size
            if total > MAX_ARCHIVE_BYTES:
                raise ValueError("uncompressed backup size limit exceeded")
        if roots != {"data": True, "config": True}:
            raise ValueError("archive must contain data/ and config/ directories")
        disk = os.statvfs(destination)
        if total + MIN_FREE_BYTES > disk.f_bavail * disk.f_frsize:
            raise ValueError("insufficient free disk for restore while preserving a 2 GiB reserve")
        source.extractall(destination, members=members, filter="data")
    for path in destination.rglob("*"):
        path.chmod(0o700 if path.is_dir() else 0o600)
    destination.chmod(0o700)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_subparsers(dest="action", required=True)
    backup = actions.add_parser("create")
    backup.add_argument("--data", type=Path, required=True)
    backup.add_argument("--config", type=Path, required=True)
    backup.add_argument("--output", type=Path, required=True)
    recovery = actions.add_parser("restore")
    recovery.add_argument("--archive", type=Path, required=True)
    recovery.add_argument("--destination", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "create":
        create(args.data, args.config, args.output)
    else:
        restore(args.archive, args.destination)


if __name__ == "__main__":
    main()
