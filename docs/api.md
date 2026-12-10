# Read-only range API

The Go service exposes a small API for the browser graph. It accepts metric
names and device filters, never caller supplied PromQL. The service and
VictoriaMetrics URLs are validated as loopback HTTP origins; remote binding
requires a separately designed authentication boundary.

## `GET /api/v1/metrics`

Required query parameters:

- `metric`: Prometheus metric name, up to 128 characters.
- `device`: one bounded device identifier. A device filter is mandatory to
  keep response cardinality bounded.
- `from` and `to`: RFC3339 timestamps; at least 5 seconds and at most 366 days
  apart. Future end times are limited to five minutes.
- `width`: optional desired graph width from 2 to 1500; defaults to 1000.

The returned matrix contains min, average, and max per query interval. Empty
intervals remain absent, so the browser renders gaps. The API limits the
serialized response to 8 MiB and allows one in-flight graph query per service
process. Storage errors return a generic message without backend details.

These are query-time VictoriaMetrics rollups, not persisted historical
archives. The average is sample-weighted by VictoriaMetrics over each interval;
counter reset-aware rates are not provided here. Metric units are not currently
attached to the API response, so the chart axis is labeled generically.

## Health and static files

- `GET /healthz`: process liveness only; it does not prove that storage is
  available.
- `GET /api/v1/healthz`: API process liveness only.
- `GET /api/v1/status`: in-memory last-run, success, failure-count, and running
  state for configured collectors; it resets on restart.
- Static client files are served from `web/dist` or `HOMEMONITOR_WEB_DIR`.

The default listen address is `127.0.0.1:8080`. `HOMEMONITOR_LISTEN_ADDR`
rejects non-loopback addresses. `HOMEMONITOR_VICTORIA_URL` defaults to
`http://127.0.0.1:8428` and accepts only a local HTTP origin. The current
VictoriaMetrics adapter has no authentication; keep it on loopback.
