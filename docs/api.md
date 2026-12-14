# Browser API

The Go service exposes a small API for the browser graph. It accepts metric
names and device filters, never caller supplied PromQL. The service and
VictoriaMetrics URLs are validated as loopback HTTP origins; remote binding
requires a separately designed authentication boundary.

## `GET /api/v1/catalog`

Returns up to 2,000 distinct metric/device pairs seen in the last 366 days.
Each row contains only `name`, `device`, `unit`, and `kind`; arbitrary labels
from VictoriaMetrics are not exposed. `last_value` and `last_at` are included
when the instant query finds a fresh sample. A missing current value is
reported as `null`; historical presence does not imply current availability.
`last_sample_at` shows the timestamp of the most recently retained sample when
it can be matched unambiguously to the public metric/device pair. The browser
uses it to distinguish a metric with no fresh value from one with no recorded
sample. The endpoint accepts no query parameters and uses fixed selectors.

## Authenticated configuration API

Administration is disabled unless the API process has
``HOMEMONITOR_ADMIN_TOKEN`` set to at least 32 characters. The browser sends
it as a Bearer token held only in page memory. Mutations also require a
same-origin ``Origin`` and ``X-HomeMonitor-Request: 1`` header. The API process
does not have write access to the inventory; it delegates through the
permission-restricted poller control socket.

- ``GET /api/v1/admin/config`` reads the validated inventory. It contains only
  secret environment variable names, never the values stored in the poller
  environment.
- ``POST /api/v1/admin/config/validate`` validates the complete YAML inventory
  and builds the configured collectors without saving it.
- ``POST /api/v1/admin/config/test`` validates the inventory and performs one
  bounded collection for the selected ``collector_id``. This sends a real
  read-only request to that configured destination.
- ``PUT /api/v1/admin/config`` stages a mode-0600 file, then atomically replaces
  the inventory at the scheduler reload boundary. Invalid config, active
  incidents, or a failed reload keep the last valid file and runtime config.
  The inventory path must be inside the poller's writable state directory;
  ``/etc`` remains read-only under the service's systemd sandbox.

Only ``token_env`` and ``community_env`` references are accepted for collector
credentials. HTTP URLs cannot contain user information or query values.
HTTP, GPSD, and SNMP destinations must resolve wholly inside the explicit
``HOMEMONITOR_ALLOWED_TARGET_CIDRS`` list. Every new connection is resolved
again and pinned to an address from that list, so DNS changes cannot redirect
an established configuration outside the allowlist. Broad CIDRs are rejected;
loopback and link-local destinations are denied by default. Loopback can only
be enabled with the explicit development override
``HOMEMONITOR_ALLOW_LOOPBACK_TARGETS=true`` and a matching CIDR.

The API validates write requests by authentication, same-origin checks, bounded
JSON/YAML input, strict YAML fields, and collector-specific configuration
validation. It never logs request bodies, authorization headers, secret values,
or upstream collector responses.

## `GET /api/v1/metrics`

Required query parameters:

- `metric`: Prometheus metric name, up to 128 characters.
- `device`: one bounded device identifier. A device filter is mandatory to
  keep response cardinality bounded.
- `from` and `to`: RFC3339 timestamps; at least 5 seconds and at most 366 days
  apart. Future end times are limited to five minutes.
- `width`: optional desired graph width from 2 to 1500; defaults to 1000.
- `kind`: optional `gauge`, `counter`, or `state`; defaults to `gauge`.

New samples carry an internal `homemonitor_kind` label. The base DEV
configuration stores raw samples only; gauge min/average/max and reset-aware
counter increases use MetricsQL at query time. The API also supports optional
precomputed 5-minute, 1-hour, or 1-day rollups for existing or experimental
configurations. When present, it checks expected bucket coverage, raw sample
counts versus rollup `count_samples`, and numeric values against raw data; it
falls back to MetricsQL over raw samples on missing counts or disagreement.
This detects incomplete rollups while their raw samples are retained; it cannot
verify completeness after raw data expires. The base pilot does not depend on
stream rollup correctness.
Counter queries require at least five minutes of history.
The counter chart is a single delta line; a min/max range is not meaningful for
a cumulative counter. Empty intervals remain absent, so the browser renders
gaps. The API limits the
serialized response to 8 MiB and allows one in-flight graph query per service
process. Storage errors return a generic message without backend details.

State queries use VictoriaMetrics `default_rollup` on raw samples, so lookback
follows the observed sample interval and gaps do not appear between normal
polls. They return the last observed state at each displayed point without
averaging state values or using gauge rollups.

The optional development aggregation example emits three downsampling levels,
but it is disabled in the selected DEV pilot. All raw and aggregate series
would share VictoriaMetrics' single global retention if it were enabled; this
does not provide independent raw/5m/hour/day retention periods. Streaming
aggregation state is held in memory and restarts may leave an incomplete
bucket. New writes carry a bounded `homemonitor_unit` label, which the API
returns for axis labeling; older series may not have unit metadata.

## Health and static files

- `GET /healthz`: process liveness only; it does not prove that storage is
  available.
- `GET /api/v1/healthz`: API process liveness only.
- `GET /api/v1/readyz`: bounded two-second VictoriaMetrics query; returns 503
  when storage is unavailable or query capacity is occupied.
- `GET /api/v1/status`: in-memory per-collector run state and aggregated device
  state; it resets on restart. Each collector status includes `queue_lag_ms`
  for its most recently completed run: elapsed milliseconds from scheduled due
  time to worker start, including scheduler tick delay and time waiting for a
  worker. Device state is `unknown` before usable samples,
  `available` with a recent successful sample, `degraded` when that sample is
  still fresh but a collector has failed, and `unavailable` when all collectors
  have failed or the last usable sample is stale. Freshness uses the larger of
  five minutes or twice each collector's configured interval. Storage write
  failures are exposed separately and do not by themselves mark a device down.
  The `system` object reports process CPU rate, resident memory where the OS
  exposes it, Go heap and goroutine counts, and free/total capacity for the data
  directory when available.
- Collector outages are appended to incident history after two consecutive
  collection/validation failures and resolved after two consecutive successful
  collections. A storage write failure is tracked separately and does not open
  a collector outage incident. The active state is in memory; history survives
  restart only when `HOMEMONITOR_DATA_DIR` is configured for the incident journal.
- Static client files are served from `web/dist` or `HOMEMONITOR_WEB_DIR`.

The Svelte client provides overview, device and collector status, graph, incident,
and diagnostic views. Its configuration editor supports validation, a selected
collector connection test, authenticated atomic inventory save/reload, alert-rule
editing, and collector enable/disable using ``enabled: false``. The mandatory
self-process collector cannot be disabled.

When the poller has the persistent metric queue configured, `/api/v1/status`
also includes `metric_queue` with pending batch/byte counts, queue capacity,
oldest batch age, retry count, cumulative dropped-batch count, the last
successful delivery, and delivery/uncertain-state flags. The drop counter is
persisted across poller restarts. The queue is bounded to 64 MiB; saturation
returns a storage error to the collector status and does not fabricate samples.
Retries are at-least-once: an interrupted import may have reached VictoriaMetrics
before its response was lost. The repository's VictoriaMetrics service example
enables 1 ms query/merge deduplication for raw samples, but does not enable
stream-aggregation deduplication. Exact retry timestamps may therefore be
counted again by rollups. Replay behavior, especially across a VictoriaMetrics
restart, still requires isolated runtime acceptance; this is not an
exactly-once guarantee. If queue acknowledgement or its
directory sync is uncertain, the worker stops and status exposes `uncertain`;
A restart reconstructs queued batches from disk. For an uncertain enqueue or
acknowledgement, a batch accepted downstream before its acknowledgement became
uncertain may be replayed. If persisting the dropped-batch counter fails, the
poller also attempts to persist an uncertainty marker. When present, startup
keeps the queue blocked and reports `uncertain`; restarting alone does not clear
that state. The marker is best-effort because the disk may also reject its
write, so recovery after a real filesystem failure requires separate runtime
validation and reconciliation.

The default listen address is `127.0.0.1:8080`. `HOMEMONITOR_LISTEN_ADDR`
rejects non-loopback addresses. `HOMEMONITOR_VICTORIA_URL` defaults to
`http://127.0.0.1:8428` and accepts only a local HTTP origin. The current
VictoriaMetrics adapter has no authentication; keep it on loopback.

Each graph request runs one VictoriaMetrics query at a time and is limited to
64 series, 1,502 points per returned series, and 10,000 decoded points across
all query results. Responses larger than 8 MiB are rejected. Missing evaluation
slots are returned as JSON `null` values to preserve visible gaps. `/status`
includes `incident_journal_error` when an incident could not be persisted;
incident history applies its requested limit while scanning the bounded journal.
The journal error remains visible for the process lifetime after any append
failure. If a bounded readback cannot determine whether that append committed,
the poller stops further incident journal writes until restart so replay cannot
be corrupted by a duplicate transition.
