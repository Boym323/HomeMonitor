# DEV build, service template, and backup

This procedure describes a generic, loopback-only DEV deployment. The checked
in systemd unit is a template; it does not create accounts, install files, or
change the host. Review it and fill the example environment file outside Git
before use. Keep the actual inventory, service environment, VictoriaMetrics
data, and incident journal out of this public repository.

## Build

Run `scripts/build-release.sh /path/to/release` with Go, Node.js, npm, and
network access for the locked npm packages. It runs the web check/build and
produces a CGO-disabled Go binary, static assets under `web/`, a sanitized
collector template, and example unit/environment templates under `deploy/`.
Production execution needs neither Node.js nor npm. Copy the example units
and environment files to the locations named in the units only after a local
administrator review.

The unit expects the `homemonitor` service account to exist and uses
`StateDirectory=homemonitor` for `/var/lib/homemonitor`. It limits this process
to 256 MiB and 50% CPU, binds to loopback by default, denies privilege gain,
and only grants writes to its state directory. These are starting caps, not
measured production sizing. VictoriaMetrics has a separate example unit and
argument file. Its sample retention is one day for DEV only; set a deliberate
retention period after capacity planning. It binds to loopback, uses its own
state directory, and has independent 512 MiB/50% CPU caps.

## Offline DEV backup and restore

For a consistent archive, stop both HomeMonitor and VictoriaMetrics first.
Use Python 3.12 or newer, then run:

```sh
python3 scripts/backup-dev.py create --data /var/lib/homemonitor \
  --config /etc/homemonitor --output /secure/backup/homemonitor.tar.gz
```

The archive contains only `data/` and `config/`, rejects symlinks, is created
mode 0600, and is limited to 1 GiB uncompressed with a 2 GiB free-space
reserve. Use an encrypted, access-controlled backup
destination according to the host's security policy; this script does not
encrypt data. Check free disk before creating an archive because temporary
space is needed.

Restore only into a new empty isolated directory, for example:

```sh
python3 scripts/backup-dev.py restore \
  --archive /secure/backup/homemonitor.tar.gz \
  --destination /tmp/homemonitor-restore-check
```

The restore rejects links,
special files, path traversal, unexpected roots, too many files, and oversized
archives. Check
the restored files before copying them into their final locations; extracted
files are mode 0600 and directories 0700. Set ownership for the service user
only during a reviewed restore. Then start
services and verify health, a metric query, and incident history. Do not
restore over a live data directory. No host service or production system was
changed as part of this repository work.
