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
- Without ingestion deduplication, duplicate observations remain distinct:
  VictoriaMetrics Community preserves repeated samples with the same timestamp
  as separate raw values, and min/max/sum/count rollups count each accepted
  value. The repository's VictoriaMetrics systemd example now enables both
  `-streamAggr.dedupInterval=1ms` (before aggregation/storage) and
  `-dedup.minScrapeInterval=1ms` (query and background-merge deduplication), so exact
  same-series retry timestamps are intended to be idempotent at 1 ms resolution.
  Distinct observations of one series in the same 1 ms bucket are also
  coalesced; the configured collector intervals are much wider, but the
  trade-off must remain documented.
- Stream aggregation can reject late samples after a bucket closes. HomeMonitor
  retains the raw input and checks every expected rollup timestamp; a missing
  bucket makes the graph query fall back to raw samples. This avoids presenting
  a partial aggregate as complete.
- For retained data, the API compares raw sample counts with aggregated
  `count_samples` for each output interval and falls back to raw queries when
  they differ. This detects late observations omitted from an existing rollup
  window and retry duplicates that appear in a rollup but are deduplicated in
  raw query results. Stream-aggregation dedup state is not persisted across a
  VictoriaMetrics restart, however, so a replay after restart may be accepted
  again. The count comparison is unavailable after raw retention expires; that
  case remains an acceptance/design limit, and at-least-once delivery is not an
  exactly-once guarantee.
- The deduplication order and interval semantics are documented in the
  [VictoriaMetrics stream aggregation deduplication guide](https://docs.victoriametrics.com/stream-aggregation/#deduplication)
  and [single-node deduplication guide](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/#deduplication).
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
min/max/sum/count output with default duplicate handling. Isolated checks
confirmed that duplicate raw values are counted separately and raw samples
survive a restart during an open window, while the unfinished in-memory rollup
does not. The revised isolated acceptance script expects the example's 1 ms
deduplication settings to suppress exact retry duplicates; that runtime check,
restart interaction, long-term retention, physical host writes, and production
integrations remain pending.
