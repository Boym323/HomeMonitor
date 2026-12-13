# HomeMonitor architecture and project state

## Current state

This summary describes the development pilot at the current repository revision. It is not an accepted production deployment. The Go poller/API, collectors, queue, journal, static Svelte client, systemd templates, and release/backup helpers are present in source. Their presence does not establish operational acceptance. Benchmark A4 ended with an overall `PARTIAL` result. The first long comparison round and corrected-build diagnostics are also `PARTIAL`; their evidence and limitations are recorded in the ACL-protected DokuWiki history and plan pages.

VictoriaMetrics Community single-node is the preferred time-series candidate, but no final architecture has passed acceptance. The example has 5-minute, 1-hour, and 1-day stream rollups. Isolated live checks did not produce correct complete gauge and counter aggregates, and late replay can miss closed aggregate windows. New clean one- and two-cycle probes matched all exported raw samples through HomeMonitor's queue, including exact labels, timestamps, and values. Longer parity, outage/replay, and long-range query performance remain unresolved. The API has a raw-query fallback when its bounded completeness checks detect missing aggregate data; this does not establish full raw/rollup correctness. A single global retention period applies to raw and aggregate series. Long-term retention, physical host writes, and runtime recovery semantics are unresolved. Keep automation control separate from monitoring. Do not introduce RRD, a container platform, Redis, MariaDB, or Grafana without a separately approved architecture decision.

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

No backend migration, license change, production deployment, or release is approved. A4 has ended; its result remains `PARTIAL`. A and C completed an initial long comparison, but A's complete data parity is unverified and both candidates missed query-latency targets. B did not pass its replay/rollup gate. The corrected-build short query probe met latency targets with a 50% CPU quota and about 1.1% average CPU, but this is not a representative long run. The next engineering work is to establish a clean full-sample raw parity result and safe recovery behavior, then verify raw-query correctness and representative daily/yearly latency before any new long comparison. Keep every result `PARTIAL` until each required data, resource, recovery, and retention gate has direct evidence. See the protected DokuWiki plan and history for current operational details; do not copy inventories or deployment information here.
