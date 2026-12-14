# Collector runtime (development)

Collector definitions are strict YAML and belong in a machine-specific file
outside the public repository. The public example in `configs/` uses only
synthetic identifiers. Unknown keys, duplicate IDs, more than 512 tasks,
intervals outside 5 seconds to 24 hours, or a timeout longer than its interval
are rejected.
Collectors are enabled by default; ``enabled: false`` pauses an external
collector until the next validated reload. The self-process collector is always
enabled.

The engine exposes a duplicate-safe module registry and bounded worker pool.
Each collection gets a context timeout. A task cannot overlap itself; queue
pressure skips dispatch until a worker is available. Failures double the retry
delay from the completed failure, capped at 15 minutes; the first retry uses
the increased delay. Successful runs retain the interval schedule anchored at
the scheduled dispatch time. If a run misses intervals, the engine skips
forward to the next future slot instead of bursting catch-up jobs.
`missed_runs` and `queue_saturated` in collector status expose skipped
dispatches and a full bounded queue. Shutdown
cancels active work and waits for workers; collector implementations must
honor context cancellation.

The Go service loads `HOMEMONITOR_CONFIG` when set. Without it, it starts a
default self collector. It always adds the self collector if a configured
inventory does not include one. The `self`, `http_json`, `http_html`, `gpsd`,
`chrony`, and `snmp_v2c` modules are currently registered. HTTP sources are restricted to static
origins without URL credentials or query values, redirects are rejected, and
responses are capped at 1 MiB. JSON field paths may traverse object keys and
bounded numeric array indexes. HTML is HTTPS-only, parses UTF-8 documents with
an HTML5 parser, and reads numeric text from a configured element ID; selectors
are intentionally limited to IDs, duplicate IDs and nonnumeric text fail the
collection, and response-derived text is capped. For read-only JSON APIs that need a token, `token_env`
names an environment variable that contains the token; the token is read at
collection time, accepted only over HTTPS, and never written in inventory or
included in collector error messages. The token must be present in the service
environment outside the repository. `configs/collectors.example.yaml` includes
a sanitized Proxmox node status mapping; no live Proxmox endpoint or account has
been configured or tested. GPSD uses a fixed TCP endpoint and bounded JSON-line
reads; it exports fix mode, used satellite count, and HDOP only. It does not
collect position coordinates. The loopback configuration in the example is a
placeholder; no hardware receiver is configured or tested.

HTTP, GPSD, and SNMP network targets must be listed in the machine-specific
``HOMEMONITOR_ALLOWED_TARGET_CIDRS`` setting. Every DNS answer must be inside
an allowed range; the resolved address is checked again and pinned for each
connection. Broad ranges are rejected. Loopback and link-local targets are
blocked; loopback requires the explicit development-only
``HOMEMONITOR_ALLOW_LOOPBACK_TARGETS=true`` override and a matching CIDR.
Without an allowlist, network collectors fail closed. Keep these ranges narrow
and outside the public repository. Chrony socket endpoints are restricted below
``/run/chrony``.

Web administration is disabled unless ``HOMEMONITOR_ADMIN_TOKEN`` is set in
the API service environment to at least 32 characters. Keep it in a protected
environment file and enter it into the browser only when editing. The editor
holds the token in memory and never persists it. The API delegates configuration
operations to the poller over its permission-restricted Unix socket; the poller
validates a candidate, prepares a mode-0600 file, and commits it atomically at a
scheduler reload boundary. The writable inventory belongs under the poller's
private ``StateDirectory`` (``/var/lib/homemonitor``), because atomic replacement
needs directory write access. Collector credentials remain in poller environment
variables and inventories contain only their environment variable names.

HTTP JSON uses a dedicated transport with environment proxy lookup disabled,
one connection per origin, bounded connect/TLS/request timeouts, and redirects
rejected. Configured URLs therefore connect directly; any required proxy must
be designed as an explicit module option with its own trust boundary. Startup
errors for inventory and journal initialization omit configured values.

GPSD sample contract:

| Metric | Kind | Unit | Source and missing-data behavior |
| --- | --- | --- | --- |
| `gpsd_fix_mode` | state | `state` | The GPSD TPV `mode` value from 0 to 3; omitted when absent or invalid. |
| `gpsd_satellites_used` | gauge | `satellites` | SKY `uSat`, or the count of entries with `used: true`; omitted when neither field is available. |
| `gpsd_hdop` | gauge | `ratio` | Numeric HDOP value from TPV or SKY; omitted when absent or invalid. |

The collector does not convert an absent field to zero. Location coordinates,
receiver timestamps, and individual satellite details are not exported; all
emitted fields share the collection timestamp and bounded device labels.

HTML collector fixtures cover multiple IDs, nested text, entities, duplicate
IDs, missing elements, and nonnumeric values. `configs/collectors.example.yaml`
includes three synthetic HTML occupancy mappings as a generic example.

SNMP supports only version 2c read-only `GET`: each poll requests the configured
set of at most 32 OIDs in one packet, with no walk, write operation, or retry.
The endpoint is a fixed `udp://host:port`; metric types must agree with the
returned ASN.1 type (counter mappings accept Counter32/Counter64, gauges accept
integer and unsigned gauge-like values). The community is read from the named
environment variable at collection time and is never part of YAML or errors.
SNMPv2c transmits that community without encryption. Use it only on a trusted,
isolated management network; no live MikroTik endpoint is configured or tested.
The repository example uses a reserved synthetic hostname and standard MIB OIDs.

Chrony collection runs a fixed `chronyc -n -c -h <socket> tracking` command
without a shell and accepts only an absolute local Unix socket path. It reads a
bounded 14-field CSV response and exports stratum, clock offsets, frequency,
root delay/dispersion, update interval, and synchronization state; reference
host identifiers are discarded. The command timeout is capped at 15 seconds
and output at 4 KiB. The configured service account must already have socket
access. No Chrony package, group membership, or live daemon configuration is
installed or changed by this repository. The opt-in `TestChronyRealDaemonIntegration`
starts a disposable Chrony daemon with no sources or listening ports and `-x`
(clock control disabled), then exercises the real collector through its Unix
socket. Run it with a separately extracted Chrony package by setting
`HOMEMONITOR_CHRONYD_BIN` and `HOMEMONITOR_CHRONYC_BIN` to the binary paths and
running `go test ./internal/collectors/chrony -run '^TestChronyRealDaemonIntegration$' -count=1`.
The default test suite skips this integration unless both paths are supplied.
See the [Chrony command reference](https://chrony-project.org/doc/latest/chronyc.html).

Scheduler status is held in memory while running. On a controlled handoff,
`Quiesce` requires a persistent state store, stops new dispatches, waits for
active collectors, and returns success only after the next-run schedule,
backoff, and status checkpoint has been durably saved. A failed checkpoint
returns an error and leaves dispatch paused; callers must not treat it as a
successful handoff. Restart restores status and schedule only for tasks whose
configuration fingerprints still match. An unplanned process or host failure
can therefore lose status newer than the last checkpoint.

A configuration request can be canceled while waiting for scheduler acceptance.
After acceptance, the caller waits for the final commit result even if its
context is canceled, so an applied reload is never reported as a canceled
operation. The alert-rule commit hook is nonblocking and retries on a later
watcher interval if the incident processor is busy.

The generic HTTP/JSON module is fixture-tested, including the TLS token path
and array lookup. HTML has a synthetic HTTPS fixture test. GPSD has both a
synthetic TCP JSON fixture and the opt-in `TestGPSDRealDaemonIntegration`, which
starts an isolated upstream daemon and feeds synthetic NMEA over loopback. Run
it with an extracted GPSD package by setting `HOMEMONITOR_GPSD_BIN` to the
daemon path and any required shared-library search path in `LD_LIBRARY_PATH`,
then run `go test ./internal/collectors/gpsd -run '^TestGPSDRealDaemonIntegration$' -count=1`.
The default test suite skips this integration unless the binary path is set.
Chrony has an executable fixture test and the opt-in real-daemon integration
above. SNMP uses a synthetic loopback UDP agent. A
sanitized Proxmox REST configuration example is provided, but no production
Proxmox, Chrony, GPSD, or SNMP endpoint has been configured or verified. Metric
batches use the bounded persistent at-least-once queue
described in the README; an ambiguous downstream acknowledgement replays the
original timestamped batch. If queue acknowledgement or its directory sync is
uncertain, the queue persists a fail-closed marker when possible and refuses
further delivery after restart until an operator reviews the state. The
VictoriaMetrics service example configures 1 ms ingestion/aggregation and
query/merge deduplication for retry timestamps, but ambiguous replay across a
VictoriaMetrics restart still needs runtime acceptance; these settings do not
prove exactly-once stream aggregation. Push collection and external alert
delivery are outside this stage.

Collector result callbacks that update alert health and its journal run on a
separate serial worker so a slow local journal write does not immediately stop
the scheduler loop from dispatching other collectors. The callback queue is
bounded at 4,096 results; if journal processing remains blocked until it fills,
scheduler result handling applies backpressure instead of growing memory
without limit. Shutdown drains queued callbacks before the scheduler exits.

Alert transition tests can inject `alerts.NewWithNotificationSink` with a
local in-memory recorder. Normal service startup uses `alerts.New` and does not
configure that test seam or any external notification transport; incident
history remains in the bounded local journal.
