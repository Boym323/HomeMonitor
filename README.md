# HomeMonitor

HomeMonitor is a planned, lightweight monitoring platform for infrastructure and other time-series sources. The public repository contains generic development materials only; internal inventories, deployment details, and machine configuration belong in access-controlled documentation.

## Status

Development pilot work is in progress on `dev/goal-pilot`. Stage 02 has the
VictoriaMetrics Community adapter and 5-minute, 1-hour, and 1-day stream
rollups; independent retention tiers remain unresolved. Stage 03 adds strict
YAML inventory validation and a bounded scheduler. Stage 04 has a loopback-only
range API and uPlot Canvas graphs for gauges, reset-aware counters, and the last
value of state metrics, with metric units. Stage 05 includes self, bounded
HTTP/JSON, HTTPS HTML-by-element-ID, GPSD, local Chrony tracking, and read-only
bounded SNMPv2c GET collectors. Proxmox, HTML, Chrony, and SNMP examples use
synthetic identifiers; no live Proxmox, GPSD, Chrony, or MikroTik source is
configured here. SNMPv2c sends its community in clear text, supplied from an
external environment variable.
Stage 06 records incidents in an optional local journal.
Stage 07 provides static release and backup/restore procedures, a guarded
symlink-based update helper with health-check rollback, and generic systemd
templates; the helper only acts when explicitly run by an administrator.
The service polls its own process by default and can load sanitized YAML
definitions from an external path. No production deployment or long-term
retention is claimed.

## Planned architecture

- Go service and collector framework
- Svelte, TypeScript, and Vite web client built as static assets
- VictoriaMetrics Community as the preferred time-series store, subject to a targeted pilot and verification of retention and aggregation requirements
- YAML collector definitions and SQLite metadata if needed

RRD is not a planned backend or benchmark target. Any future historical migration is a separate decision.

## Requirements

- Go 1.27 (latest patch release)
- Node.js 24 LTS and npm 11 or newer for the web client
- Git and Make

No Docker or Kubernetes setup is required.

## Development

```sh
make check
```

Build the static web client, then run `make run`. The Go service defaults to
`127.0.0.1:8080`, serves `web/dist`, exposes `GET /healthz`, and reads
VictoriaMetrics from `http://127.0.0.1:8428`. The range API requires a metric,
one device identifier, and an RFC3339 time range. See
[`docs/api.md`](docs/api.md) for the bounded request contract.
See [`docs/dev-deployment.md`](docs/dev-deployment.md) for the DEV artifact,
systemd template, and offline backup/restore procedure.

The service writes five low-cost Go process metrics by default. To load
machine-specific collector definitions, set `HOMEMONITOR_CONFIG` to
an external YAML file based on `configs/collectors.example.yaml`. Keep actual
endpoints outside the public repository.

Set `HOMEMONITOR_DATA_DIR` to a protected directory outside the repository.
The poller requires it for a durable metric queue capped at 64 MiB; batch files
are mode 0600 and are removed only after VictoriaMetrics confirms a successful
write. Delivery retries are at-least-once, so an interrupted request can be
replayed. The VictoriaMetrics systemd example enables 1 ms pre-aggregation
deduplication and query/background-merge deduplication to suppress retries
with the same series and timestamp at that resolution. Verify this behavior
against the target VM version with the isolated aggregation acceptance script
before relying on it. Stream-aggregation state is in memory, so a replay after
a VM restart can still affect a rollup; raw/count fallback only detects that while
the corresponding raw samples remain retained. Queue backlog, retries, age,
saturation and delivery errors are exposed by `/api/v1/status`. Queue
saturation rejects new batches and surfaces the storage error rather than
synthesizing or silently dropping measurements.

Optional `alert_rules` apply bounded threshold checks to collected samples and
expose active incidents through `/api/v1/status` and journal history through
`/api/v1/incidents?limit=100`. The append-only incident journal is limited to
16 MiB and created with mode 0600. Missing or stale observations remain unknown
and do not resolve incidents. On read or append, an incomplete trailing record
without a newline is truncated; malformed newline-terminated records remain
errors and are not discarded. Each sample batch is durably handed to the metric
queue before alert evaluation, so a slow incident journal append does not delay
that handoff. Alert evaluation is still attempted when metric storage reports an
error; journal write failures are exposed separately in runtime status. If an
append reports an error, the processor checks the last bounded journal record
to reconcile whether the transition was written. When it cannot determine the
outcome, it stops further journal appends for that process to avoid duplicate
or inconsistent incident history; repair the storage and restart the poller
to replay the journal.

For web client work:

```sh
cd web
npm ci
npm run dev
```

The Vite development server proxies API calls to the loopback Go service.

Do not put real credentials or internal endpoints in `.env` files tracked by Git. Use synthetic data in tests.

## Public repository safety

Before committing, review the staged diff and verify it contains no secrets, private addresses, real SSH details, internal inventory, production settings, logs, or operational exports. CI uses read-only repository permissions and runs static checks plus a secret scan.

## License

No license has been selected yet. All rights are reserved by default; do not assume permission to reuse this code until the owner adds a license.
