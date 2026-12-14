# HomeMonitor architecture and project state

## Current state

The functional DEV pilot architecture is selected and running: HomeMonitor candidate A collects metrics and sends them through its bounded persistent queue to VictoriaMetrics Community single-node. The DEV binary was updated from verified commit `1e717a6d2c633448b6dcb1c0d273299b5234343b` (SHA-256 `16f54c7f374577db6752ee2a6009b02594f5293f5b4c821a511189ba4c0629ee`) using the guarded atomic update helper; post-update health, queue delivery, and collection readiness passed. This is not a production migration or release.

Raw samples are authoritative. Graph queries use MetricsQL over raw data and VictoriaMetrics' native query cache. Stream rollups are optional acceleration only: the API verifies them against raw data, falls back to raw values on disagreement or incomplete coverage, and reports unavailable history when raw samples have expired. The full A/B/C comparison used this raw-only query path without stream aggregation.

The final comparison used one sequential round from clean fixture commit `6a1f1ffd91e03b7abf68cca9358488442e027c82` with 5 minutes of warm-up and 30 minutes measured per candidate: 24 synthetic devices, 9,600 active series, 160 samples/second, 17.328 million historical samples, and 30 requests per main/day/year graph profile. Each request queried one selected metric/device, matching the current UI graph flow. All candidates achieved exact parity for 9,600 series and 345,600 exported samples with no duplicates. Commit `1e717a6` removes only the unused local rollup implementation and records the raw-only default; it does not change the measured runtime path. A and B are architecture candidates; C is a performance reference only.

| Candidate | Mean CPU (% of one vCPU) | Peak cgroup RAM | Main/day/year p95 | Result |
| --- | ---: | ---: | ---: | --- |
| A: HomeMonitor queue | 2.04% | 500,015,104 B (477 MiB) | 92 / 50 / 117 ms | Pass; selected |
| B: vmagent | 1.06% | 481,120,256 B (459 MiB) | 75 / 60 / 104 ms | Pass; not selected |
| C: native scrape | 1.00% | 477,720,576 B (456 MiB) | 50 / 61 / 178 ms | Pass; reference only |

All p95 results are within the 500/200/300 ms targets. A's measured average CPU and peak RAM are within the 5% and 512 MiB limits. A retains the existing 64 MiB HomeMonitor queue, recovers buffered batches without duplicates, and explicitly rejects new batches at saturation. B's requested 64 MiB vmagent queue cap is rounded to 512 MiB; its prior saturation test explicitly dropped 257,380 of 65,894,400 samples (0.3906%) as old blocks, with queue drop counters visible. B has more outage capacity and uses less CPU, but A already has ample measured CPU headroom, satisfies latency limits, and keeps the selected DEV path simpler with clear backpressure. C has no persistent scrape queue and is not eligible for selection.

The synthetic comparison's pre-merge data-path file sizes were 124,371,947 B for A, 132,502,020 B for B, and 132,124,246 B for C. These disposable fixtures are not a long-term capacity estimate. Host physical writes remain unverified because cgroup `io.stat` was unavailable; long-term retention is a separate open design decision. Neither blocks the basic functional DEV pilot, and neither has been represented as verified.

Benchmark A4 remains `PARTIAL`; the historical 755-insert difference remains unexplained. The new clean parity export is a separate reproducible result and does not retroactively resolve that old discrepancy. The project remains distinct from production and LibreNMS. Home automation control stays outside HomeMonitor. The project license and any production release require owner approval.

## Architecture

- Go service with modular, agentless pull collectors, a bounded scheduler, and a loopback-only read API.
- A persistent HomeMonitor metric queue with a 64 MiB bound, explicit saturation status, and replay before new scheduled collection.
- VictoriaMetrics Community single-node for raw storage, MetricsQL queries, and native cache.
- Static Svelte/TypeScript/Vite assets; no production Node.js service.
- YAML collection definitions. SQLite remains optional and is not required by the pilot.
- DokuWiki is authoritative for internal inventories, deployment procedures, machine-specific settings, and detailed operational evidence. The public repository contains generic source, synthetic fixtures, and sanitized development documentation only.

The monitoring path is read only with respect to monitored systems. Home automation control remains outside HomeMonitor.

## Documentation map

| Purpose | Document |
| --- | --- |
| Project status and design boundaries | This page |
| Benchmark method, result, candidate configurations, retention and license review | [Benchmark preparation](benchmark-preparation.md) |
| Existing collector contracts | [Collector runtime](collector-runtime.md), [Data contract](data-contract.md) |
| API contract | [API](api.md) |
| Development artifact and offline backup procedure | [Development deployment](dev-deployment.md) |
| Detailed run reports and operational evidence | ACL-protected DokuWiki plan and history |

## Decision status

Architecture A is selected for the functional DEV pilot. The one-round A/B comparison is complete, with C retained only as a performance reference. Raw data and MetricsQL remain the correctness path; stream aggregation and rollup repair are not pilot acceptance requirements. Existing collector, SNMP exporter, alert/incident, backup/restore, restart/replay, saturation, and guarded update/rollback checks are retained as previously passed evidence and are not repeated without a named gap.

The basic functional DEV gates pass. Release readiness remains `PARTIAL` pending owner decisions and follow-up evidence: the project license is undecided; long-term retention capacity and physical host writes versus LibreNMS remain unverified. No production migration, merge, or release has been performed.
