# HomeMonitor architecture and project state

## Current state

This summary describes the development pilot at the current repository revision. It is not an accepted production deployment. The Go poller/API, collectors, queue, journal, static Svelte client, systemd templates, and release/backup helpers are present in source. Their presence does not establish operational acceptance. Benchmark A4 ended with an overall `PARTIAL` result. The first long comparison round and corrected-build diagnostics are also `PARTIAL`; their evidence and limitations are recorded in the ACL-protected DokuWiki history and plan pages.

VictoriaMetrics Community single-node is the preferred time-series candidate, but no final architecture has passed acceptance. The example has 5-minute, 1-hour, and 1-day stream rollups. Isolated live checks have not established complete gauge and counter rollup parity, and late replay can miss closed aggregate windows. A separate disposable check showed that `staleness_interval: 40s` preserved a counter delta across one 32-second gap with a 10-second aggregation interval; the operational maximum tolerated gap has not been selected. A clean 76-cycle probe matched all 729,600 raw samples through HomeMonitor's queue, including exact labels, timestamps, and values; short raw-only outage/replay checks also passed for A and B. These do not resolve the historical 755-insert difference or prove stream rollup correctness. The API compares retained rollups against raw values and falls back to raw queries on disagreement. If retained rollups exist but raw samples are unavailable for verification, it returns HTTP 503 and the web client explains that the history cannot be verified; this protects against a successful empty graph but does not restore old values. A single global retention period applies to raw and aggregate series. Long-term retention, physical host writes, and runtime recovery semantics are unresolved. Keep automation control separate from monitoring. Do not introduce RRD, a container platform, Redis, MariaDB, or Grafana without a separately approved architecture decision.

On process startup, the poller now drains its persisted metric queue before starting scheduled collections. This avoids starting a new collection cycle while an old full queue is replaying; when storage is unavailable, collectors remain paused and queue state stays visible through runtime status. This startup ordering does not increase queue capacity or prevent saturation during ordinary operation.

## Architecture

- Go service, modular pull-oriented collectors, bounded scheduler, and a loopback-only read API.
- Static Svelte/TypeScript/Vite assets; no production Node.js service.
- VictoriaMetrics Community as the preferred time-series backend, subject to architecture comparison and retention/recovery acceptance.
- YAML collection definitions. SQLite remains optional and is not required by the current pilot.
- DokuWiki is authoritative for internal inventories, deployment procedures, machine-specific settings, and operational evidence. The public repository contains generic source, synthetic fixtures, and sanitized development documentation only.

The monitoring path is read only with respect to the monitored systems. Home automation control remains outside HomeMonitor.

## Documentation map

| Purpose | Document |
| --- | --- |
| Project status and design boundaries | This page |
| Benchmark preparation, candidate configurations, evaluation format, retention and license review | [Benchmark preparation](benchmark-preparation.md) |
| Existing collector contracts | [Collector runtime](collector-runtime.md), [Data contract](data-contract.md) |
| API contract | [API](api.md) |
| Development artifact and offline backup procedure | [Development deployment](dev-deployment.md) |
| Historical benchmark and operational evidence | ACL-protected DokuWiki history pages; the current decision summary is maintained separately from the audit ledger |

## Decision status

No backend migration, license change, production deployment, or release is approved. A4 has ended; its result remains `PARTIAL`. A has a clean 76-cycle raw parity pass, but the historical 755-insert difference remains unexplained. B has a short raw-only vmagent outage/replay pass; its persistent queue rounds a requested 64 MiB cap to 512 MiB and drops older blocks at saturation, with the exact total attempted/lost count unavailable. C remains a minimum-overhead reference without a current accepted comparison. The previous long A/C comparisons used an incorrect build, and the corrected-build short query probe met latency targets with a 50% CPU quota and about 1.1% average CPU but is not a representative long run. A clean 9,600-series query fixture with VictoriaMetrics' rollup cache enabled after backfill measured single-series main/day/year p95 at 90/87/122 ms (targets 500/200/300 ms); one cold year query took 1.90 s. The same fixture without the cache narrowly missed the year p95 target. This does not measure a full dashboard or compare A/B/C. Numeric disagreement and expired-raw behavior are covered by explicit API fallback/503 evidence; genuine stream aggregation parity, bounded-gap policy, retention capacity, and representative candidate comparisons remain open. Keep every result `PARTIAL` until each required data, resource, recovery, and retention gate has direct evidence. See the protected DokuWiki plan and history for current operational details; do not copy inventories or deployment information here.
