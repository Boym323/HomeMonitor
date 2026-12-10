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
  retries that silently turn one observation into multiple samples.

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

The contract and rollup package are synthetic-data behavior. VictoriaMetrics
binary version, write/read/restart checks and benchmark measurements are
recorded in the stage report, not claimed by this document. Long-term retention,
physical host writes, and production integrations remain separate acceptance
items.
