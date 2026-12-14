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
collector template, example unit/environment templates under `deploy/`,
`COMPATIBILITY.json` with persistent-data schema versions, and
`SHA256SUMS.json` covering the generated files.
Production execution needs neither Node.js nor npm. Copy the example units
and environment files to the locations named in the units only after a local
administrator review.

The base DEV example stores raw samples only and does not require a stream
aggregation configuration. `deploy/aggregation.yaml.example` is an optional
experiment, not part of pilot acceptance; leave it disabled until complete
gauge/counter parity and bounded replay behavior have been proven. If running
that isolated experiment, keep its config readable by the `victoriametrics`
account and unwritable by the HomeMonitor service account.

The unit expects the `homemonitor` service account to exist and uses
`StateDirectory=homemonitor` for `/var/lib/homemonitor`. It limits this process
to 256 MiB and 50% CPU, binds to loopback by default, denies privilege gain,
and only grants writes to its state directory. These are starting caps, not
measured production sizing. VictoriaMetrics has a separate example unit and
argument file. Its retention is 15 days, matching the current DEV baseline;
keep that value for the practical pilot. It binds to loopback, uses its own
state directory, and has independent 512 MiB/50% CPU caps.
Its example arguments also cap each query at 64 MiB with at most four
concurrent searches. The resulting 256 MiB aggregate query budget is separate
from the 20% cache allowance and leaves headroom under the service cgroup cap;
this guard does not replace workload measurements.

## 48-hour read-only DEV pilot

Run the pilot only in the isolated DEV environment, after the proposed sources
and credentials have been reviewed by their owners. Use the selected A path
with the current 15-day VictoriaMetrics retention, the shared 512 MiB memory
limit and a minimum 2 GiB free-space reserve. Keep source inventory, endpoint
addresses, credentials, raw reports and operational exports in the protected
operations documentation. Never reuse LibreNMS credentials or change its
polling, storage or configuration.

Before starting, record the deployed commit and binary hashes, service and
VictoriaMetrics versions, retention setting, starting free disk, queue state,
and the LibreNMS baseline for the same devices and metric intervals. Confirm
that each credential is read-only and limited to the required endpoint and
metrics. Configure only existing collectors; do not expose a loopback-only
service or enable a new management interface for collection. If a documented
read-only endpoint is not already reachable, defer that source.

Collect for 48 hours at the existing 60-second comparison interval where the
source supports it. Record cgroup CPU and memory at least once per minute,
VictoriaMetrics data-path size and filesystem free space at least every five
minutes, queue pending/dropped/retried counts, and each scheduled/observed
collection. Keep missing or stale samples missing; do not fill with zero.
Compare HomeMonitor with LibreNMS by device, metric, unit and time bucket.
Account for differing scrape timestamps and aggregation semantics; preserve
the original values and mark any unmatched or unavailable interval.

Acceptance for this bounded pilot: the combined memory cgroup stays at or
below 512 MiB; free disk never falls below 2 GiB; VictoriaMetrics remains
within the configured 15-day retention; the queue drains without unexplained
loss or duplicate samples; and metric identity, units, timestamps and values
match the source and LibreNMS within documented sampling tolerance. Report
CPU average and p95, peak RAM, database growth in bytes/hour and projected
15-day use, missing/duplicate/stale counts, and comparison discrepancies.
Stop collection and investigate if a hard resource floor is crossed or data
correctness fails. Mark the result partial if a required counter or comparison
is unavailable. This pilot does not repeat architecture benchmarks or close
the historical A4 755-insert discrepancy; it does not establish long-term
retention capacity or physical host writes.

All HomeMonitor and VictoriaMetrics service templates join the shared
`homemonitor.slice`. Install `deploy/homemonitor.slice.example` as
`/etc/systemd/system/homemonitor.slice` before starting those services. The
slice caps their combined CPU at 50% of one vCPU and combined memory at 512
MiB; each service keeps its own lower memory cap and CPU ceiling. Any additional
monitoring process included in the pilot must join this slice for the combined
limits to apply.

`python3 -m unittest discover -s scripts -p 'test_*.py'` checks both service
templates with `systemd-analyze verify` against temporary copies and asserts
their isolation and resource-limit directives. It does not install or start
systemd services or verify live cgroup enforcement; those remain DEV runtime
checks before accepting the service deployment.

The binary also supports separate `poller` and `api` process modes. The
`homemonitor-poller.service.example` owns collector configuration, incident
history, and the scheduler. Its service identity is `homemonitor` with the
dedicated `homemonitor-control` primary group; the state directory remains
owner-only. It exposes read-only status and incident history through a
mode-0660 Unix socket in a mode-0750 `/run/homemonitor-control/` directory.
The API uses the separate `homemonitor-api` account and only joins
`homemonitor-control` as a supplementary group to connect to that socket. It
does not share the poller's UID. Keep the external inventory and poller
environment owner-readable only (mode 0600 or stricter); the loader rejects
group/world permissions, symlinked/non-regular inventory files, and paths with
symlinked parent components. Keep the
poller state directory mode 0700, so
the API group cannot read credentials or incident history. The socket
directory must remain owner `rwx`, group `r-x`, and inaccessible to others;
the poller refuses less restrictive modes, including a group-writable
directory. Restarting the API unit therefore does not restart the poller.
Create the two service identities and control group during a separately
reviewed DEV setup; these templates do not create system users.
The existing `homemonitor.service` continues to use the combined process mode
by default for compatibility.
When the separate poller is unavailable, the API process still serves
`/healthz`; status and incident routes return `503 Service Unavailable` until
the poller control socket is available. The process-level behavior is covered
by a loopback subprocess test; it does not establish restart continuity.
An unexpected exit of the poller's control server is supervised like a collector
or queue worker failure: the poller attempts the normal scheduler
quiesce/checkpoint path, then exits with failure so systemd can restore the
status endpoint. A planned SIGTERM remains a clean shutdown.

The poller-to-API Unix socket uses the `/v1` JSON contract. New pollers may add
fields that older API clients ignore; existing field names and meanings must
remain compatible for the lifetime of `/v1`. A breaking wire change requires a
new endpoint version and a reviewed rollout plan so the API and poller can be
updated independently. Status requires the `collectors`, `devices`, `incidents`,
`metric_queue`, and boolean `incident_journal_error` fields with their expected
object/array types. Missing or mistyped required fields make API status return
503 instead of silently defaulting an absent journal-error flag to healthy.

In poller mode, the inventory watcher checks every two seconds and fingerprints
content and file metadata, including permissions. A permission-only change is
therefore processed as a reload attempt. Invalid or less-private configuration
is rejected while the last accepted scheduler configuration remains active;
restore a private regular file to resume updates. Alert-rule reload also uses a
nonblocking processor lock: if incident journal work is in progress, that
reload attempt is rejected and retried on the next watcher interval instead of
making the scheduler wait on journal I/O. An opt-in transient-systemd runtime
probe also verifies an atomic collector-inventory replacement, continued
scheduled collection after an invalid replacement is rejected, and successful
collection and queue delivery after the next valid replacement. The probe uses
only a synthetic loopback source and sink; it does not exercise production
inventory or notification endpoints.

The split is an initial process boundary, not yet an update-continuity
acceptance. Poller-mode handoff, poller-lock contention, and its combined update
with the API still require runtime DEV acceptance before replacing the running
combined unit. The existing transient tests separately cover persistent queue
replay, automated rollback, and process restart behavior.
Templates and sanitized environment examples are included in build artifacts;
review and install them only in a separately approved DEV change.

The privileged transient-systemd suite in `scripts/test_systemd_runtime.py` is
opt-in even when the caller is root. Normal `make check` skips it. To run it
deliberately on an isolated test host, use
`HOMEMONITOR_REQUIRE_SYSTEMD_RUNTIME=1 python3 -m unittest discover -s scripts -p 'test_systemd_runtime.py'`.
It builds the service and creates, starts, and removes uniquely named transient
units; runtime poller tests send metrics only to a temporary loopback sink, never
to a configured or host VictoriaMetrics service. Keep this suite pending while
the daily benchmark is active.

Combined and poller-only processes acquire a nonblocking exclusive lock at
`.poller.lock` in the private persistent data directory before opening the
incident journal, metric queue, or scheduler checkpoint. A second poller using
that directory exits instead of sharing writable state. The API-only process
does not acquire this lock. The lock file is owned by the service identity and
must remain a regular mode-0600 file in a mode-0700 data directory; the kernel
releases the lock when the process exits. Unit and CI coverage does not replace
checking the installed directory ownership and lock behavior during DEV runtime
acceptance. The persistent data directory and its existing ancestor components
must not use symlinks; the metric queue and scheduler checkpoint reject paths
that traverse symlinked ancestors before opening or creating persistent state.

## Explicit update with automatic rollback

Build each artifact into a new, immutable directory under
`/opt/homemonitor/releases/<release-id>` and verify it before activation. Keep
the previous release directory. The systemd examples use the stable
`/opt/homemonitor/current` symlink for the binary and web assets. After a
reviewed initial setup has created `current` pointing at the known-good
release, an administrator may explicitly activate a candidate with:

```sh
sudo python3 scripts/deploy_update.py \
  --root /opt/homemonitor \
  --candidate /opt/homemonitor/releases/<release-id> \
  --service homemonitor.service \
  --config /etc/homemonitor/collectors.yaml \
  --data-dir /var/lib/homemonitor \
  --health-url http://127.0.0.1:8080/healthz \
  --status-url http://127.0.0.1:8080/api/v1/status
```

The helper requires explicit `--config` and `--data-dir` paths so its offline
preflight checks the actual external inventory and persistent queue/checkpoint
directory instead of an empty default. Both are required even when updating
only the API service, because the poller continues to use that shared state.
It only accepts an existing direct child of `releases/` containing an
executable `homemonitor`, a `web/` directory, a valid `COMPATIBILITY.json`,
and a valid `SHA256SUMS.json`
whose file set and digests match the complete release, a valid previous `current`
symlink, one of the HomeMonitor service units (`homemonitor.service`,
`homemonitor-poller.service`, or `homemonitor-api.service`), and loopback HTTP
health/status URLs using numeric loopback addresses (`127.0.0.1` or `::1`).
The helper bypasses proxy environment variables for these probes and rejects
hostnames, avoiding proxy forwarding and DNS rebinding between validation and
connection. The install root, release store, and all release contents must be
owned by the identity running the helper, must not be writable by group or
others, and must not traverse symlinked path components; the candidate binary
is executed during offline configuration
preflight. Copy reviewed release artifacts into the protected store with the
correct ownership before running the helper. VictoriaMetrics must be upgraded
separately. It changes
the symlink only after the candidate binary successfully runs
`validate-config` against the supplied external inventory and at least 2 GiB
remain free on the filesystem. Configuration preflight constructs collectors
for both the previous and candidate binary, preserving rollback compatibility,
without connecting to their endpoints or printing secret values. A supplied
persistent data directory must already exist with private permissions; the
helper does not create it or alter its contents. Candidate and previous
releases must declare matching metric-queue, scheduler-checkpoint, and
incident-journal schema versions; incompatible data changes need a separately
reviewed migration. The symlink is changed atomically and only the named
service is changed. If that service is active, the helper stops it, verifies
that systemd reports a completed stop and a successful process result, then
starts the candidate. A failed old-process stop is treated as an update failure
even when `systemctl restart` would mask the exit status. A failed start or
unhealthy candidate restores the previous link, restarts that service, and
checks both process health and a readable poller status with a certain metric
queue; it returns failure even when rollback succeeds. If the candidate link
cannot be installed and `current` still points to the previous release, the
helper leaves the running service alone. For a combined or poller restart, it
also requires `scheduler-state.json` to contain a valid,
private checkpoint saved after the update began. Readiness requires a
successful post-handoff collection with at least one sample, delivery through
the metric queue, an empty/certain queue, and no increase in any reported
`missed_runs` or `queue_saturated` counter relative to that checkpoint. Every
collector whose checkpointed next-run time is due when readiness is evaluated
must have such a successful collection; collectors with future next-run times
may remain idle until due. The required set is reevaluated while readiness
waits, so a collector that becomes due must also complete successfully before
the update is accepted. Existing counter values are retained and allowed. During
automatic rollback, the helper reuses the already validated handoff checkpoint
if the candidate failed before it could save a newer one; rollback still needs a
successful collection and queue delivery after the previous release restarts.
An API-only restart skips this handoff gate and leaves the poller running. If the
previous release cannot be restarted and checked, it reports that recovery
needs attention. A private
regular mode-0600 lock file prevents overlapping helper invocations; symlinked
and group/world-accessible lock files are rejected. Service restarts call
`/usr/bin/systemctl` directly and do not resolve the command through the
caller's `PATH`. While waiting for candidate readiness, the helper also checks
systemd's `ActiveState` and `Result`. If `Restart=on-failure` is retrying a
process that already exited, the helper begins rollback as soon as systemd
reports the failed result instead of waiting out the entire health timeout.

This operation is not run by the build, CI, or application. DEV acceptance on
13 December 2026 bootstrapped the stable release layout, activated the tested
commit, passed a guarded identical-build handoff, and restored the previous
release after a deliberately unhealthy candidate. The same probe showed that
waiting through systemd's repeated candidate restarts can outlast a collection
interval; the helper now detects systemd's failed process result while it is
restarting and begins rollback promptly. The unhealthy-candidate rollback was
repeated successfully after that fix. The first deliberately slow failure
probe recorded one missed run; the fast repeated rollback did not increase the
counter. The missed run remains in status and is not reset. This demonstrates
the combined-service handoff and rollback path on DEV, but does not prove schema
migrations, long-running replay, or every split poller/API deployment scenario.
Synthetic systemd integration tests cover the split-service paths separately.

The manifest detects missing or changed release files; it is an integrity
check, not a signature or provenance attestation. Config preflight checks
syntax, bounds, and supported collector construction, not live credentials,
endpoint reachability, or systemd environment parsing. It does not create accounts,
install units, copy artifacts, change configuration, release software, or
touch VictoriaMetrics data.

`deploy/aggregation.yaml.example` is an optional, non-authoritative experiment
that configures 5-minute, 1-hour, and 1-day gauge
levels (`min`, `max`, `sum_samples`, `count_samples`) and reset-aware counter
increases, grouped by device, kind, and unit so output identities survive
aggregation. VictoriaMetrics appends
`_by_device_homemonitor_kind_homemonitor_unit` to each derived metric; the graph
API queries this same label-group suffix.
No stream aggregation dedup interval is configured: the global 1ms setting
caused excessive dedup flushes, and a per-rule interval collapsed distinct
samples in the disposable check. Storage-level dedup remains enabled for exact
raw timestamps. It does not provide exactly-once semantics to stream rollups.
`-streamAggr.keepInput` retains raw samples as well. The Go writer adds bounded
`homemonitor_kind` and `homemonitor_unit` labels. When this optional config is
enabled, the graph API selects a level from the requested range and verifies it
against raw samples, falling back to raw on incomplete coverage or numeric
disagreement.
Aggregation state is held in memory and is lost on VictoriaMetrics restart; a
restart may leave an incomplete bucket or a counter delta gap. The raw series
remain available.
All raw and derived series share the same Community retention setting, and the
extra aggregate writes need a longer resource benchmark before accepting their
storage cost.

This optional experiment uses Community single-node streaming aggregation for
downsampling, not independent retention tiers. The base DEV pilot leaves it
disabled and uses raw data with MetricsQL and the native query cache. Upstream
documents that one stream aggregation config may contain multiple rules and
that Community has one global retention;
stream state is held in process memory and lost on restart: [aggregation configuration](https://docs.victoriametrics.com/victoriametrics/stream-aggregation/configuration/),
[single-node retention](https://docs.victoriametrics.com/single-server-victoriametrics/#multiple-retentions).

For a disposable local VictoriaMetrics instance configured with the matching
aggregation interval, the synthetic integration check can verify bucket
statistics, counter resets, and raw-input retention:

```sh
python3 scripts/test-vm-stream-aggregation.py \
  --url http://127.0.0.1:18428 --confirm-disposable-vm --interval 5m --wait-seconds 660
```

Run this only against an isolated test instance on a dedicated port; it writes
synthetic series. The URL is required explicitly (there is no live-service
default), and the confirmation flag is required before any HTTP request. The
acceptance client bypasses environment proxies and rejects redirects, preserving
the loopback-only boundary for both VM writes and optional API reads.
The interval argument must match the instance's loaded aggregation config.
The harness skips the first aligned interval after startup and places samples
in the following interval because VictoriaMetrics discards its incomplete
startup aggregation interval;
the 660-second default covers the maximum wait for a 5-minute rule plus its
deduplication and sample-write delays.
The harness checks gauge/counter rollups from distinct samples and separately
replays an unmatched raw series to verify storage-level exact timestamp dedup
from the `-dedup.minScrapeInterval=1ms` flag in
`deploy/victoriametrics.service.example`. This does not claim that a retried
write is deduplicated before stream aggregation; duplicate influence on rollups
remains an acceptance limitation.
Use a shorter interval and wait only with a separate throwaway instance whose
config is adjusted to that interval. This check does not alter a production
instance or prove long-term resource sizing.

Remote CI does not currently run this optional harness. Unit tests cover
argument safety, parsers, scheduling and configuration contracts, but do not
start VictoriaMetrics. The baseline runtime check has passed on a disposable
VictoriaMetrics v1.158.0 instance for a synthetic gauge, a counter reset, and
the startup-window behavior. Separate probes found that samples replayed after
a closed window do not repair that rollup; the API verifies retained values
against raw data or returns unavailable when raw data has expired. Counter
continuity across a known gap also depends on `staleness_interval`; see the
counter-gap probe below. These findings do not establish full rollup
correctness for A/B/C. Rollup correctness remains `PARTIAL` and outside the
raw-only pilot acceptance gate.

### Counter continuity across a bounded gap

Use the isolated ten-second rules in
`configs/benchmark/aggregation-staleness.yaml` to compare default staleness
with an explicit 40-second `staleness_interval`. On a loopback-only disposable
VictoriaMetrics instance, the probe sends counter values 100, 110, then 120
after a 32-second gap. It expects the rule with extended staleness to retain
the prior value and emit an increase of 10; the default rule demonstrates the
loss of that delta after its state expires. The config must be loaded at VM
startup. This validates only the selected bounded gap and does not imply that
arbitrarily late replay can repair a closed window.

```sh
"$VICTORIA_METRICS_BIN" \
  -storageDataPath=/var/tmp/hm-staleness-data \
  -httpListenAddr=127.0.0.1:18429 \
  -retentionPeriod=1d \
  -streamAggr.config=configs/benchmark/aggregation-staleness.yaml \
  -streamAggr.keepInput

python3 scripts/probe-vm-counter-staleness.py \
  --url http://127.0.0.1:18429 --confirm-disposable-vm
```

Set `VICTORIA_METRICS_BIN` to the absolute path of the pinned VictoriaMetrics
binary before starting the disposable instance.

The probe is not part of remote CI because it requires a live VictoriaMetrics
process and takes about one minute. Select `staleness_interval` from the
maximum tolerated sample gap, then retain raw data as the authoritative source
and use API raw verification for rollups.

## Short six-rule rollup benchmark

Use only a disposable loopback VictoriaMetrics instance with
`deploy/aggregation.yaml.example` and `-streamAggr.keepInput` loaded. The
benchmark waits for a new 5-minute boundary, writes five minute-spaced points
for 24 synthetic devices × 200 gauge and 200 counter series, then waits up to
60 seconds for stream outputs to flush before validating one completed
5-minute bucket. It also issues four concurrent import requests of 500 samples
each. It reports sequential and concurrent import latency, sampled process RSS,
process CPU time, VictoriaMetrics `vm_rows_inserted_total`, Linux process
`write_bytes`, data-directory growth, filesystem type, and available free space.
`write_bytes` is a process counter, not host physical I/O.

Use a new data directory on the DEV disk, not `/tmp`, tmpfs, or an existing VM
directory. The script refuses memory-backed filesystems and stops unless at
least 2 GiB plus 64 MiB of headroom is free.

Set `VICTORIA_METRICS_BIN` to the absolute path of the VictoriaMetrics binary
before running the first command. Set `VM_PID` in the second terminal to the
PID shown for that instance.

```sh
DEV_BENCH_DATA=/absolute/path/on/dev-disk/hm-rollup-bench-data
mkdir -p "$DEV_BENCH_DATA"
df -h "$DEV_BENCH_DATA"

"$VICTORIA_METRICS_BIN" \
  -storageDataPath="$DEV_BENCH_DATA" \
  -httpListenAddr=127.0.0.1:18428 \
  -retentionPeriod=15d \
  -memory.allowedPercent=5 \
  -streamAggr.config=deploy/aggregation.yaml.example \
  -streamAggr.keepInput
```

In a second terminal, set `VM_PID` to that process's PID and run:

```sh
python3 scripts/benchmark-vm-rollups.py \
  --url http://127.0.0.1:18428 \
  --pid "$VM_PID" \
  --data-dir "$DEV_BENCH_DATA"
```

The endpoint is restricted to loopback. The short run closes a 5-minute
bucket; it does not measure 1-hour or 24-hour output cost, long retention, or
physical host I/O. The 15-day value is a temporary DEV sizing candidate from
the measured disk capacity, not a long-term project target. Leave the isolated
data directory in place for inspection; do not point the command at a
production instance or its data.

## Bounded query response and concurrency probe

Against a DEV, loopback-only instance configured with the
VictoriaMetrics systemd template's 512 MiB `MemoryMax` and query budgets, this
probe inserts 300,000 synthetic samples and issues three rounds of four
simultaneous range queries. Each response is checked for 200 series and 1,500
points per series, with a 16 MiB response cap. It refuses tmpfs and preserves
the 2 GiB free-space reserve. The instance must use
`-memory.allowedPercent=20`, `-search.maxMemoryPerQuery=64MiB`,
`-search.maxResponseSeries=200`, `-search.maxPointsPerTimeseries=1500`, and
`-search.maxConcurrentRequests=4`. The 20% memory setting was measured under
the 512 MiB cgroup limit; it does not establish a general production sizing
target.

```sh
python3 scripts/benchmark-vm-rollups.py \
  --url http://127.0.0.1:8428 \
  --pid "$VM_PID" \
  --data-dir /var/lib/victoria-metrics \
  --query-limit-only
```

This bounded run measures process CPU/RSS/write bytes, cgroup memory, disk
growth, insert count, response size, and query latency. Linux process write
bytes are not host physical I/O. It does not measure 1-hour or 24-hour rollup
cost or long-term retention sizing. Keep the synthetic data for inspection;
do not clear an existing data directory to prepare the probe.

## Live UTC rollup-boundary probe

To observe real 1-hour and 24-hour stream-window flushes without changing the
machine clock, run this only against an isolated loopback DEV instance with
the example six-rule config and a 512 MiB cgroup memory limit. It writes one
synthetic 24-device sample (9,600 gauge and counter rows) per minute until the
next UTC midnight, then waits up to 60 seconds for the hourly and daily count
rollups. Depending on the start time, this runs for several hours. It measures
the remainder of the current UTC day's 24-hour bucket, not a full-day input
period. The script checks the VM storage path, disk-backed filesystem, and
2 GiB free-space reserve before writing. Synthetic rows remain in the VM data
directory; do not delete or clear existing data.

```sh
python3 scripts/benchmark-vm-rollups.py \
  --url http://127.0.0.1:18429 \
  --pid "$VM_PID" \
  --data-dir /absolute/path/on/dev-disk/vm-window-bench-data \
  --daily-window-only
```

The probe reports import latency, sampled VM CPU/RSS/write bytes, cgroup
memory, data-directory growth, inserted rows, and output-sample counts for
each configured stream rule. Host physical I/O and long-term retention remain
outside this measurement.

## Offline DEV backup and restore

For a consistent archive, stop both HomeMonitor and VictoriaMetrics first.
Use Python 3.12 or newer, then run:

```sh
python3 scripts/backup-dev.py create --data /var/lib/homemonitor \
  --victoria-data /var/lib/victoria-metrics \
  --config /etc/homemonitor --output /secure/backup/homemonitor.tar.gz
```

The archive contains `data/`, `victoriametrics/`, and `config/`, plus a SHA-256
manifest for every regular file. It rejects symlinks and special archive
members, is created mode 0600, and applies the same 1 GiB compressed and
uncompressed limits and 100,000-member limit during creation and restore.
Creation publishes the archive only after closing and checking it. Restore
verifies into a private staging directory and renames it into place only after
the manifest matches. The backup output and restore destination must be new
paths without symlinked parent components. Both operations preserve at least
2 GiB free space. Use an encrypted, access-controlled backup destination
according to the host's security policy; this script does not encrypt data.
Check free disk before creating an archive because temporary space is needed.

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
