# Architecture comparison preparation

This document records the generic comparison method and the completed DEV pilot decision; it does not install or start components. Benchmark A4 remains `PARTIAL`; preserve its evidence and do not overwrite or repurpose its artifacts. The final A/B/C comparison used synthetic data, fresh isolated datadirs, and disposable loopback instances. Production and LibreNMS remain untouched.

## Candidate paths

| Candidate | Scraping and forwarding | Purpose |
| --- | --- | --- |
| A: current baseline | HomeMonitor collectors and durable 64 MiB metric queue to VictoriaMetrics | Measures current code path and data contract |
| B: vmagent | HomeMonitor remains for sources without a Prometheus endpoint; vmagent scrapes standard exporters and forwards to VictoriaMetrics | Tests whether upstream scrape/remote-write queue removes custom code or costs |
| C: native VictoriaMetrics scrape | VictoriaMetrics scrapes the same Prometheus endpoints directly; HomeMonitor remains for non-exporter sources | Cheapest path if the loss of an independent scrape/forwarding queue is acceptable |

Use the same deterministic synthetic source and series labels, values, timestamps, rates, retention, query mix, and host limits. Do not equate queue semantics: when vmagent's bounded disk queue reaches its limit, VictoriaMetrics documents that older buffered blocks may be dropped to make room. Upstream stores buffered data in roughly 500 MB chunks and recommends sizing the cap as a chunk multiple, so a 64 MiB HomeMonitor-equivalent cap must be checked for actual bound behavior in the elimination phase. Record `vm_persistentqueue_bytes_dropped_total`, `vmagent_remotewrite_samples_dropped_total`, and `vmagent_remotewrite_packets_dropped_total` where exposed; compare a full post-recovery raw export with the fixture to establish per-series missing samples, since byte/block counters alone do not reconstruct the exact sample deficit. If B cannot provide an acceptable and observable capacity/recovery behavior, reject it on queue semantics rather than proceeding with an assumed equivalence. HomeMonitor's bounded queue instead rejects/surfaces saturation. Native scraping has no separate vmagent disk queue.

## Completed correctness gates

Previously passed checks remain valid: clean A raw parity, A and B raw-only replay/recovery, A saturation and recovery, C restart/reference checks, collectors including real GPSD/Chrony daemons, SNMP exporter, alert/incident, backup/restore, and guarded update/rollback. The historical A 755-insert difference remains unexplained and `PARTIAL`; the new clean parity results do not retroactively resolve it. Stream rollup accuracy and closed-window repair remain unproven, so raw data stays authoritative and the pilot uses MetricsQL with explicit incomplete/unavailable responses. Do not repeat completed checks without a concrete evidence gap.

A and B were the only architecture candidates. C remains a performance reference only and has no persistent scrape queue. A saturation/recovery evidence shows that HomeMonitor keeps buffered batches and explicitly rejects new work at its measured 64 MiB limit. B's requested 64 MiB vmagent queue cap rounds to 512 MiB, and its saturation test surfaced dropped old blocks through queue counters and an exact raw-export deficit. These are different queue semantics, not interchangeable limits.

## Final one-round result and selection

One randomized sequential round completed on the same isolated host and storage: C reference, A, then B. Each run used the pinned `6a1f1ffd91e03b7abf68cca9358488442e027c82` fixture build, 5 minutes of warm-up, 30 measured minutes, and 30 requests for each main/day/year profile. The workload was 24 devices, 9,600 series, 160 samples/second, and 17.328 million historical samples. Each request queried one selected metric/device, matching the current UI flow. All candidates passed exact raw parity for 9,600 series and 345,600 samples with zero duplicates; all query and resource thresholds passed.

| Candidate | CPU average | Peak cgroup RAM | Main/day/year p95 | Status |
| --- | ---: | ---: | ---: | --- |
| A: HomeMonitor queue | 2.035% | 500,015,104 B | 92 / 50 / 117 ms | Pass; selected |
| B: vmagent | 1.060% | 481,120,256 B | 75 / 60 / 104 ms | Pass; not selected |
| C: native scrape | 1.001% | 477,720,576 B | 50 / 61 / 178 ms | Pass; performance reference only |

Architecture A is selected for the functional DEV pilot. Both A and B meet the 5% CPU, 512 MiB, and 500/200/300 ms p95 targets. B uses less CPU and provides a larger queue, but its effective 512 MiB queue cap and old-block drops at saturation add capacity and recovery behavior that the pilot does not need; A has ample measured CPU headroom, preserves buffered data, and reports backpressure explicitly without adding vmagent to the selected DEV path. C is not eligible for selection. Raw data, MetricsQL, and VictoriaMetrics' native cache remain the storage/query design; stream rollups are optional and non-authoritative.

The full machine-readable candidate reports and per-request/resource sidecars are stored in the protected DokuWiki history. Long-term retention capacity and physical host writes remain separate `UNVERIFIED` follow-ups outside basic functional acceptance. No extra comparison is warranted unless a result becomes inconclusive or borderline.

## Binding performance targets and acceptance

The comparison workload is fixed at **24 synthetic devices, 200 gauge plus 200 counter series per device: 9,600 active series total**. At a 60-second sample interval this is **160 samples/second**. Use deterministic values, stable labels, and identical UTC timestamps for A and B. Run one comparison round with a 5-minute warm-up and 30 measured minutes per candidate; use C once only as the minimum-overhead performance reference. Repeat measurements only for inconclusive or borderline results.

Project targets for the whole monitoring service group (HomeMonitor, VictoriaMetrics, and candidate components) are:

- cgroup peak memory at or below **512 MiB**.
- Mean CPU at or below **5% of one vCPU** during the measured steady-state interval; report per-minute p50 and p95 as well.
- Graph request p95 at or below **500 ms** for the main view, **200 ms** for a daily view, and **300 ms** for a yearly view, using an identical request mix.
- **Zero missed scheduled jobs** during steady state.

The current web UI selects one metric/device graph at a time; the request p95 applies to this graph flow and not a hypothetical multi-panel dashboard.

Long-term retention capacity and physical host writes versus LibreNMS remain separate, explicitly unverified follow-ups. They do not block the functional DEV pilot; do not touch production for these measurements.

Basic pilot acceptance requires exact synthetic raw parity by metric, labels, timestamp, and value; unexplained losses or duplicates fail. Missing observations stay missing, never zero. Preserve the verified gauge/counter API behavior and bounded queue semantics; saturation must be explicit and never silently lose samples. Stream rollups are not authoritative in the raw-only pilot and stay disabled unless separately proven. Record CPU, RAM, storage, and query latency; identify the current single-series graph scope. Long-term retention and host physical I/O remain follow-up items with `UNVERIFIED` status, not blockers for basic functional acceptance.

Do not publish A4 results to GitHub. Its concise result and limitations belong in the protected DokuWiki history. Keep original A4 source artifacts immutable; add corrections as separately identified evidence and link to the originals rather than replacing them.

## Prepared upstream configurations

Files in [`configs/benchmark/`](../configs/benchmark/) use loopback-only endpoints, reserved synthetic names, and placeholders. They are templates, not deployable service files. Match exact component versions at test time and validate their current options with the selected release's own `-help`/dry-run tooling.

- `vmagent-scrape.yml`: one synthetic Prometheus target; launch vmagent with a unique persistent `-remoteWrite.tmpDataPath`, a 64 MiB `-remoteWrite.maxDiskUsagePerURL`, and an isolated VM remote-write URL.
- `victoriametrics-scrape.yml`: the same scrape target, loaded using vmsingle's upstream `-promscrape.config` option. Compare target status and sample output with vmagent.
- `snmp-exporter.yml` and `vmagent-snmp-scrape.yml`: SNMPv2c against a local simulator only. Do not use a real device or community secret. Generate exporter modules with the upstream snmp_exporter generator if MIB parsing is needed, and record MIB licenses separately.
- `vmalert-rules.yml`: generic threshold rule with no external alert delivery. For end-to-end notification timing, point vmalert at a disposable local mock receiver.
- `backup-restore-commands.md`: `vmbackup` snapshot to an isolated local `fs://` directory and `vmrestore` to a new empty test datadir. Restore requires VictoriaMetrics to be stopped; these commands are examples and must not reference live data.

## Measurement record

Each run produces one JSON object following [`benchmark-result.schema.json`](../configs/benchmark/benchmark-result.schema.json). Record phase, workload identity, candidate/config hash, versions, host/storage metadata, time window, status, per-gate acceptance booleans, and decision rationale. A `pass` is allowed only when all hard gates are true; a missing required measurement is `partial`, never a pass. Required groups:

- CPU: `cpu.total_seconds` and `cpu.average_one_vcpu_pct`; the latter carries per-minute p50/p95.
- RAM: `memory.cgroup_average_bytes` and `memory.cgroup_peak_bytes`; process RSS/PSS are diagnostic.
- I/O: `io.read_iops`, `io.write_iops`, `io.read_bytes`, `io.write_bytes`, `io.physical_host_write_bytes`, `io.write_latency_seconds`, and `io.fsync_latency_seconds`. `/proc/PID/io` alone is not physical disk I/O. If host counters are unavailable, record a null value and `unverified`.
- Capacity: `disk.data_bytes`, `disk.queue_bytes`, `disk.backup_bytes`, `disk.free_start_bytes`, `disk.free_end_bytes`, and `disk.peak_used_bytes`.
- Latency: `latency.write_seconds`, `latency.query_main_seconds`, `latency.query_day_seconds`, `latency.query_year_seconds`, `latency.alert_transition_seconds`, `latency.backup_seconds`, and `latency.restore_seconds`; each includes p50/p95/p99 and sample count.
- Data correctness: expected/observed/missing/duplicate/stale sample counts; expected/observed/missed scheduled-job counts; label/timestamp/value equality; rollup min/max/sum/count and counter increase; alert transition parity; pre/post-restore query/count/hash check. Unknowns stay unknown, never zero-filled.

Every metric has a `value` (or null), unit, collection method, and `verified`/`unverified` status. Include errors and exclusions. Do not claim a winner if data-correctness gates fail or the physical I/O source is missing where physical writes are a decision criterion. Preserve raw machine-readable output alongside a human summary; do not place secrets, private addresses, or operational exports in the public repository.

## Long-term retention proposal

The simplest free-component proposal is VictoriaMetrics Community single-node with one global retention period selected from measured capacity, plus `vmbackup`/`vmrestore` to a separate local filesystem or existing independently backed-up storage. This uses no additional database or RRD tier. It does **not** create separate raw, 5-minute, hourly, and daily retention windows: Community single-node applies the same global retention to stored series. Stream aggregation can reduce query cost but is not tiered retention. If independent downsample retention is a hard requirement, treat it as an architecture decision; do not imply that stream aggregation alone provides it. `vmbackup`/`vmrestore` are disaster-recovery tools, not a substitute for retention or off-host backup. A local backup on the same disk does not protect against disk loss.

### First capacity estimate for the target profile

For 24 devices × 400 raw series at 60-second intervals, raw ingestion is 160 samples/s or 13.824 million/day. The checked stream aggregation rules add 8.294 million 5-minute, 0.691 million hourly, and 28,800 daily output samples/day (four outputs for each gauge series and two for each counter series).

VictoriaMetrics' upstream sizing guidance uses about 1 byte/sample as a planning average, adds one retention cycle (a month when retention exceeds 30 days), recommends 25% extra capacity for merge headroom, and says to add index space. This is a vendor estimate, not a measured HomeMonitor result; label cardinality and compression can change it. Applying that method gives:

| Data and retention target | Rows including retention cycle | Approximate data space with 25% headroom |
| --- | ---: | ---: |
| Raw, 90 days (+30 day cycle) | 1.659 billion | 2.07 GB (1.93 GiB) |
| 5-minute rollups, 1 year (+30 days) | 3.276 billion | 4.10 GB (3.81 GiB) |
| Hourly rollups, 5 years (+30 days) | 1.282 billion | 1.60 GB (1.49 GiB) |
| Daily rollups, 10 years (+30 days) | 106 million | 0.13 GB (0.12 GiB) |
| **Tiered target total** | **6.323 billion** | **7.90 GB (7.36 GiB), plus indexes** |

Community single-node cannot implement those four retention windows in one instance. Upstream documents two free deployment options for multiple retentions: run multiple single-node instances with separate data paths, retention periods, and HTTP addresses (optionally route requests with `vmauth`), or use separate storage groups with a shared query layer in VictoriaMetrics Cluster. Neither is configured or tested here; routing raw, 5-minute, hourly, and daily series and keeping the HomeMonitor query path complete would need a separate design and correctness test. A single global 90-day retention holding raw plus all configured rollups is estimated at 3.43 GB (3.19 GiB) plus indexes, but it does not preserve the longer rollup histories. One global 10-year retention holding raw and every rollup for all ten years is estimated at 105 GB (97.8 GiB) plus indexes, because it retains raw data longer than the target. A separate backup copy needs its own additional capacity.

Before sizing a DEV or production disk, measure actual `vm_data_size_bytes` per non-index row with the pinned release, after merge, using representative labels and the chosen scrape interval. The current model is an estimate only. The owner must choose whether to provide substantially more disk for one simple global-retention instance, approve an independently tested multi-instance tiering design, or change the long-term retention target. Do not select among these in code or infer tiered retention from the stream aggregation configuration.

A disposable query-history fixture later measured 17.328 million stored rows. Before cleanup, VictoriaMetrics reported 10.2 MB for storage data and 103.3 MB for indexdb; the data path contained 113,509,931 bytes across 419 files (about 6.55 bytes per row including indexdb). This is a useful measured point showing that index overhead can dominate the data files for this label/series profile. It is not a capacity estimate: the fixture had one sample/day outside its latest dense day, and the measurement did not wait for a controlled merge cycle. Do not replace the planning model with this ratio.

## Upstream tool review

Prefer official tooling where it covers the job:

- VictoriaMetrics provides config dry-run, `/targets`, `/metrics`, vmagent persistent remote-write queue, Prometheus exposition import, vmalert, and vmbackup/vmrestore. Its built-in caches are a candidate optimization without another service. The rollup result cache can accelerate repeated range queries with the same expression and step, but historical backfills can leave cached results incomplete; test warm-cache behavior and use uncached/reset-cache queries around backfill rather than treating cache output as a completeness signal.
- `promtool` supports config/rule checks, rule unit tests, TSDB analysis and `promtool tsdb bench write`; it benchmarks Prometheus TSDB, not VictoriaMetrics storage and is not a replacement for a cross-candidate harness.
- `snmp_exporter` ships an upstream generator for MIB-based modules. Use its generator rather than inventing a MIB parser.
- `scripts/parity-victoriametrics.py` starts a fresh disposable VictoriaMetrics instance, sends complete 24-device/9,600-series cycles through HomeMonitor's real Scheduler and durable queue, and compares a full raw export by metric, labels, timestamp, and value. It records binary hashes and build metadata. The default short mode supports up to six 60-second cycles. An explicit `--allow-long-soak` enables up to 76 cycles and must run under a systemd time limit and resource guards. Neither mode proves outage recovery, stream rollup correctness, API fallback, long-range query latency, or physical I/O.
- `scripts/probe-vm-raw-api.py` checks raw gauge min/average/max, reset-aware counter increase, leading gaps, API fallback for incomplete rollups, and numeric verification against a deliberately incorrect but count-complete synthetic rollup. It uses a disposable single-node VictoriaMetrics instance. It does not prove that VictoriaMetrics stream aggregation produces complete rollups, that late replay repairs a closed rollup, or that performance targets pass.
- `scripts/probe-vm-expired-raw-rollups.py` inserts 366 synthetic daily rollup buckets without raw samples, confirms all four rollup series are visible in a pinned disposable VictoriaMetrics instance, and queries the real HomeMonitor API over a year. This models rollups retained after the raw window has expired; it does not claim that Community single-node supports independent retention tiers. When the API cannot compare the rollups with raw samples, it returns an explicit unavailable response instead of a successful empty graph. The probe requires 2 GiB free disk space and refuses memory-backed storage.
- `scripts/probe-vm-history-query.py` loads a disposable 24-device/9,600-series, 365-day synthetic history with 17.328 million samples, verifies every stored series, and measures 30 main-view, daily, and yearly API requests for one selected series. Main uses a 500-pixel width and a 24-hour range; the API enforces a five-minute minimum step, yielding 289 points. Targets are 500/200/300 ms p95. On clean commit `1e169cd` with query caching disabled, main/day p95 were 89.1/89.6 ms; year was 316.1 ms, five of 30 requests exceeded target, and maximum was 1.477 s. On clean commit `7ada37b`, the probe disabled cache during historical import, restarted VictoriaMetrics with cache enabled and `-search.resetRollupResultCacheOnStartup`, then measured main/day/year p95 of 90.2/86.9/121.6 ms. All p95 targets passed; the cold year maximum was 1.898 s. The year profile also rejects the deliberately forged 999 rollups by verifying returned values stay within the fixture's 0–100 gauge range. This is a one-series API result, not a full-dashboard or A/B/C performance comparison. The probe records per-request durations, VictoriaMetrics `vm_data_size_bytes`/`vm_rows`, and data-path file size. Its daily sparse history is not a representative continuous 60-second data-volume or rollup-retention fixture; use storage counters as a measured point only, not a long-term capacity estimate. Runs are isolated under a systemd cgroup and preserve at least 2 GiB free disk.
- `scripts/probe-vm-candidate-soak.py` runs one corrected-build A, B, or C candidate against a fresh disposable VictoriaMetrics store preloaded with the 365-day, 9,600-series history. A uses the fixture adapter's real Scheduler and durable queue; B uses pinned vmagent remote write with its persistent queue; C uses VictoriaMetrics native scraping. The completed December 14 profile warmed up for 5 minutes, measured for 30 minutes, and ran 30 validated main/day/year HomeMonitor graph requests per profile, each selecting one fixed synthetic gauge series (not the full multi-series dashboard), while checking a complete raw export for labels, timestamps, values, loss, and duplicates. It records binary/build hashes, query p50/p95/max, cgroup CPU and memory peak, logical storage usage, and the free-space floor. Candidates ran sequentially in separate systemd units capped at 512 MiB, 50% CPU, 64 tasks, and 100 minutes. The probe refuses less than 2 GiB free space. For candidate B, pass `--vmagent-binary` with the pinned v1.158.0 executable. Use `--output` to keep the report and its query/resource samples outside the repository. Short-profile overrides are smoke checks and always report `PARTIAL`; they are not performance evidence. The completed full-profile results selected A; C remains a performance reference. Physical host I/O remains unverified.
- `scripts/probe-homemonitor-queue-capacity.py` measures the 64 MiB HomeMonitor A queue with 24 devices and 9,600 series, forces bounded saturation, restarts the fixture against a disposable VictoriaMetrics instance, and checks every recovered raw point by identity, label, timestamp, and value. The December 2026 run retained 369,600 samples, reported 12 rejected batches (4,800 samples), then drained the backlog with zero duplicates; 22 batches from a new cycle were explicitly rejected while recovery occupied the cap. This accelerated outage test does not establish a continuous steady-state comparison or A/B/C selection. The full report and limitations are in the protected DokuWiki plan/history.
- `scripts/probe-vm-native-scrape.py` starts a loopback-only 24-device Prometheus fixture and a fresh VictoriaMetrics instance using the repository scrape config, then verifies a full raw export against the shared 9,600-series parity contract. It supports up to six short scrapes, a separate graceful restart check, or up to 76 scrapes with `--allow-long-soak` inside a systemd service unit. Long runs retain the 2 GiB free-space floor. The short scrape, graceful restart, and 76-cycle raw parity soak passed; these checks do not measure API query latency, representative history, or steady-state performance. Run from a clean source commit with VictoriaMetrics v1.158.0 pinned by SHA-256; detailed results are recorded in the protected DokuWiki plan.
- Other repository probes cover selected short VictoriaMetrics imports and rollup/API behavior. Use only disposable loopback instances and fresh datadirs; never direct a synthetic write to the active DEV storage or historical A4 directories. The candidate soak does not measure host physical I/O, outage recovery, or saturation behavior; use the dedicated recovery probes for those gates.

The candidate soak is project-specific glue for the unified cross-component result record and HomeMonitor graph API checks. Reuse upstream servers, generators, config validators, and storage tools for their supported jobs.

## Synthetic fixture tools

`cmd/homemonitor-benchmark-fixture` and `internal/benchmarkfixture` provide a loopback-only synthetic HTTP/JSON and Prometheus source plus a test adapter using HomeMonitor's real Scheduler and durable metric queue. `serve` exposes `/json/synthetic-NN` and `/metrics`; JSON is capped at 128 mappings per source, uses unique paths per device, and returns generated timestamp metadata. The Prometheus endpoint emits the full selected profile with actual scrape timestamps. Values are deterministic from device, series, and the UTC minute containing each actual timestamp. `queue -run-for` repeats real scheduler cycles and reports actual calls, timestamps, queue state, saturation, and missed runs. `serve -burst-samples` is only for accelerated queue-capacity stress; performance runs use its default value of one sample per active series per scrape.

The queue mode supports a full 24-device, 9,600-series profile without changing production collector limits. It exercises Scheduler, queue batching, persistence, and delivery; it does not claim that the production HTTP/JSON collector accepts 9,600 fields or validate the complete application service path. Keep each candidate's source, queue, and storage directories separate. Compare each candidate's data to the fixture formula at its own timestamps rather than manufacturing cross-candidate timestamp equality.

## Dependency licenses and project license

The checked `main` manifests contain Go direct dependencies `gosnmp`, `golang.org/x/net`, and `gopkg.in/yaml.v3`; their upstream licenses are BSD-family, BSD-3-Clause, and dual MIT/Apache-2.0 respectively. The web lockfile's declared package licenses are MIT (90 entries), Apache-2.0 (3), BSD-3-Clause (1), and ISC (1). A release review must enumerate the full resolved Go module graph and preserve upstream notices. This manifest scan is not an SBOM or a legal clearance; transitive dependency metadata can be incomplete. Benchmark binaries and MIBs add separate license/NOTICE obligations.

Apache-2.0 is a reasonable candidate for HomeMonitor if the owner wants permissive reuse with an explicit contributor patent grant and redistribution conditions. It is not an automatic consequence of dependencies being permissively licensed. The repository has no selected license, so copyright remains reserved by default. Before changing it, decide ownership/copyright holders and contribution terms, inventory transitive source and binary licenses, add the license and any required notices, and review bundled/generated assets. This task does not change the license.

## Sources

- [VictoriaMetrics vmagent](https://docs.victoriametrics.com/victoriametrics/vmagent/) and [single-node scraping](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/)
- [VictoriaMetrics rollup result cache and cache tuning](https://docs.victoriametrics.com/victoriametrics/#rollup-result-cache)
- [VictoriaMetrics retention and disk sizing guidance](https://docs.victoriametrics.com/guides/understand-your-setup-size/)
- [VictoriaMetrics Community multiple single-node retentions](https://docs.victoriametrics.com/single-server-victoriametrics/#multiple-retentions) and [open-source cluster multi-retention setup](https://docs.victoriametrics.com/guides/guide-vmcluster-multiple-retention-setup/)
- [vmbackup](https://docs.victoriametrics.com/victoriametrics/vmbackup/) and [vmrestore](https://docs.victoriametrics.com/victoriametrics/vmrestore/)
- [Prometheus promtool](https://prometheus.io/docs/prometheus/latest/command-line/promtool/)
- [snmp_exporter generator](https://github.com/prometheus/snmp_exporter/tree/main/generator)
- [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0)
