# Metric data contract (pilot)

This document defines the storage-independent contract used by collectors and
the VictoriaMetrics Community adapter.

## Identity and samples

- Every sample has a UTC timestamp, finite numeric value, metric name, unit,
  metric kind (`gauge`, `counter`, or `state`), and bounded labels. The Go
  contract validates these fields before a scheduler forwards observations.
- Device identity is a stable opaque `device` label. Collector identity is a
  bounded `collector` label. The VictoriaMetrics adapter adds reserved
  `homemonitor_kind` and `homemonitor_unit` labels; samples may supply at most
  14 labels so stored series stay within the 16-label limit. Do not put URLs,
  error strings, timestamps, or unbounded user input in labels.
- A missing sample means unknown or unavailable. It is not zero. Collection
  failures are recorded as collector health separately from device health.
- Counters are stored as observed cumulative values. A decrease is a reset;
  rates must not bridge it. Gauge rollups retain min, max, sum, and count.
- Duplicate observations remain distinct at ingestion. Callers must avoid
  retries that silently turn one observation into multiple samples. VictoriaMetrics
  Community preserves repeated samples with the same timestamp as separate raw
  values; min/max/sum/count rollups therefore count each accepted value.
- Stream aggregation can reject late samples after a bucket closes. HomeMonitor
  retains the raw input and checks every expected rollup timestamp; a missing
  bucket makes the graph query fall back to raw samples. This avoids presenting
  a partial aggregate as complete.
- For retained data, the API compares raw sample counts with aggregated
  `count_samples` for each output interval and falls back to raw queries when
  they differ. This detects late observations omitted from an existing rollup
  window. It does not identify a replayed duplicate that both raw storage and
  aggregation accepted; at-least-once delivery is not exactly-once ingestion.
  The count comparison is unavailable after raw retention expires, so that
  case remains an acceptance/design limit.
- Counter decreases are resets. The Community `increase_prometheus` aggregation
  is expected to add the post-reset value and must be checked against raw
  cumulative samples before relying on long windows.

## Time series backend

The pilot uses VictoriaMetrics Community single-node. Writes use its
Prometheus text import endpoint; reads use Prometheus-compatible range queries.
The service must bind to loopback unless an authenticated network boundary is
designed. Never put credentials in the public repository. Retention is an
operator setting, and automatic multi-tier downsampling is not assumed.

The in-process rollup implementation accepts one series at a time, creates
UTC-aligned half-open windows `[start,end)`, omits empty windows, and preserves
min/max and count. Higher
level average is `sum(child average * child count) / sum(child count)`, never
the unweighted average of child averages. Counter rollups need reset-aware
delta processing and are not represented as gauge averages.

## Verification limits

The storage-independent contract has unit tests for duplicate timestamps,
missing buckets, and weighted rollups. A short DEV-disk benchmark on
VictoriaMetrics Community 1.158.0 verified a counter reset delta and exact
min/max/sum/count output. Isolated checks confirmed that duplicate raw values
are counted separately and raw samples survive a restart during an open window,
while the unfinished in-memory rollup does not. Long-term retention, automated
restart testing, physical host writes, and production integrations remain
separate acceptance items.
