# HomeMonitor architecture and project state

## Current state

This summary follows public GitHub `main` at `e62fd54ce1f3bfead812c62aa475152e22f13fca` (checked 2026-12-12). The repository contains a development pilot, not an accepted production deployment. The Go poller/API, collectors, queue, journal, static Svelte client, systemd templates, and release/backup helpers are present in source. Their presence does not establish operational acceptance. The independent architecture review and benchmark A4 are separate decision gates; do not infer their completion from this repository snapshot.

VictoriaMetrics Community single-node is the preferred time-series candidate. The existing example has 5-minute, 1-hour, and 1-day stream rollups, but a single global retention period applies to raw and aggregate series. Long-term retention, physical host writes, and runtime recovery semantics are unresolved. Keep automation control separate from monitoring. Do not introduce RRD, a container platform, Redis, MariaDB, or Grafana without a separately approved architecture decision.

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

No backend migration, core development, license change, production deployment, or release is approved by this preparation work. The next engineering step is a short, isolated elimination phase after A4 has ended and a separate test window is authorized. Only candidates that pass data-parity and recovery checks proceed to long benchmarks.
