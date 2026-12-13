# Architecture comparison preparation

This is a plan and generic configuration set only. No component is installed or started by these files. Do not access, read, stop, restart, or change benchmark A4. Run comparisons only after A4 is confirmed complete and an isolated test window is separately authorized. Use synthetic data and separate datadirs; leave production and LibreNMS untouched.

## Candidate paths

| Candidate | Scraping and forwarding | Purpose |
| --- | --- | --- |
| A: current baseline | HomeMonitor collectors and durable 64 MiB metric queue to VictoriaMetrics | Measures current code path and data contract |
| B: vmagent | HomeMonitor remains for sources without a Prometheus endpoint; vmagent scrapes standard exporters and forwards to VictoriaMetrics | Tests whether upstream scrape/remote-write queue removes custom code or costs |
| C: native VictoriaMetrics scrape | VictoriaMetrics scrapes the same Prometheus endpoints directly; HomeMonitor remains for non-exporter sources | Cheapest path if the loss of an independent scrape/forwarding queue is acceptable |

Use the same deterministic synthetic source and series labels, values, timestamps, rates, retention, query mix, and host limits. Do not equate queue semantics: when vmagent's bounded disk queue reaches its limit, VictoriaMetrics documents that older buffered blocks may be dropped to make room. Upstream stores buffered data in roughly 500 MB chunks and recommends sizing the cap as a chunk multiple, so a 64 MiB HomeMonitor-equivalent cap must be checked for actual bound behavior in the elimination phase. If it cannot provide a reliable comparable limit, reject B on queue semantics rather than proceeding with an assumed equivalence. HomeMonitor's bounded queue instead rejects/surfaces saturation. Measure the resulting data deficit and recovery behavior explicitly. Native scraping has no separate vmagent disk queue.

## Short elimination phase first

These checks are the first proposed tests after A4, in an isolated environment. They are intentionally short and should reject incompatible candidates before any long run:

1. Verify signed/checksummed upstream artifacts, exact version, architecture, license/NOTICE, and config syntax/dry-run. No external targets.
2. Start a tiny synthetic fixture and verify target discovery, expected labels, sample types, units, timestamps, and missing-data behavior for each candidate.
3. Use a shared loopback fixture for each interface: HomeMonitor collects unique HTTP/JSON paths, while B and C scrape its Prometheus endpoint. Check values and labels against each sample's actual timestamp; do not force matching timestamps between independent runs.
4. Exercise a brief sink outage and collector restart with a small bounded backlog. Compare lost, duplicate, stale, and replayed samples. Reject any unexplained difference.
5. Check one short representative query and one counter reset/gauge spike/missing interval against expected results. Validate alert rules with upstream tools; use a local mock Alertmanager sink only if delivery timing is under test.

Only candidates that pass every data correctness and safety gate advance. Do not benchmark alternatives that cannot provide equivalent data or recovery semantics. These short probes are proposals, not executed results.

## Long benchmark phase for survivors

For surviving candidates, run sequentially on the same isolated host and storage, randomize candidate order, and repeat complete comparison rounds. Keep generator/sink costs separate from monitoring costs. Use fresh candidate datadirs and report warm-cache results; cold-cache diagnostics are separate. A 60-minute, 24-device synthetic run (200 gauge + 200 counter series per device at 60-second cadence) can be the first comparable workload. Larger device counts or a 30-day soak are a later, separately approved stage.

Then, as separate scenarios, measure short queue outages and restart/recovery, queue saturation, rollup boundaries and restart, SNMP parity against a simulator, alert transitions, query latency, and backup/restore. Do not combine these disruptive scenarios with the steady-state run. Never run two candidates concurrently.

## Binding performance targets and acceptance

The comparison workload is fixed at **24 synthetic devices, 200 gauge plus 200 counter series per device: 9,600 active series total**. At a 60-second sample interval this is **160 samples/second**. Use deterministic values, stable labels, and identical UTC timestamps for each candidate. The long steady-state run is 60 measured minutes after a 15-minute warm-up; only candidates that pass the short elimination checks proceed. Run surviving candidates one at a time in randomized order for three complete comparison rounds.

Project targets for the whole monitoring service group (HomeMonitor, VictoriaMetrics, and candidate components) are:

- cgroup peak memory at or below **512 MiB**.
- Mean CPU at or below **5% of one vCPU** during the measured steady-state interval; report per-minute p50 and p95 as well.
- Graph request p95 at or below **500 ms** for the main view, **200 ms** for a daily view, and **300 ms** for a yearly view, using an identical request mix.
- **Zero missed scheduled jobs** during steady state.
- IOPS and physical host writes lower than LibreNMS at comparable sample quality and retention. Do not touch production to obtain a new baseline; if no already-authorized comparable measurement exists, report this target as unverified and the overall result as partial.

Acceptance requires all correctness gates and all measurable performance targets to pass. The synthetic expected and observed sample sets must match exactly by metric, labels, timestamp, and value; unexplained losses or duplicates fail. Missing observations must remain missing, never become zero. Gauge spikes, counter resets, late samples, rollup min/max/sum/count, alert transitions, and restored query results must match their expected fixture. Queue saturation and restart behavior must be explicit and measured; a candidate that silently loses samples or cannot enforce its declared capacity fails. Any unavailable required physical I/O metric makes the result partial. Report CPU, RAM, IOPS, capacity and latency fields even when a value is unavailable.

Do not publish A4 results to GitHub. After A4 is independently confirmed complete, place its concise result record under the protected DokuWiki page `projekty:homemonitor:historie#a4`, with the schema-conforming JSON and supporting CSV attached to the `projekty:homemonitor:historie` media namespace as `<run-id>-A4-results.json` and `<run-id>-A4-metrics.csv`. Leave A4's existing source artifacts where they are and link to them from that record; do not read, copy, move, or summarize them before completion.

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

## Upstream tool review

Prefer official tooling where it covers the job:

- VictoriaMetrics provides config dry-run, `/targets`, `/metrics`, vmagent persistent remote-write queue, Prometheus exposition import, vmalert, and vmbackup/vmrestore.
- `promtool` supports config/rule checks, rule unit tests, TSDB analysis and `promtool tsdb bench write`; it benchmarks Prometheus TSDB, not VictoriaMetrics storage and is not a replacement for a cross-candidate harness.
- `snmp_exporter` ships an upstream generator for MIB-based modules. Use its generator rather than inventing a MIB parser.
- Existing repository scripts cover a small synthetic VictoriaMetrics import/query probe and current rollup-specific acceptance. Review and reuse only their pure fixtures/parsers if useful; do not use scripts tied to a live process, storage path, or A4. They do not measure cgroup/block physical I/O, broad component comparisons, or standardized JSON results.

A small project-specific fixture adapter/result collector may be justified only for the gaps between HomeMonitor's JSON samples and Prometheus exposition and for the unified cross-component result record. Reuse upstream servers, generators, config validators, and storage tools.

## Synthetic fixture tools

`cmd/homemonitor-benchmark-fixture` and `internal/benchmarkfixture` provide a loopback-only synthetic HTTP/JSON and Prometheus source plus a test adapter using HomeMonitor's real Scheduler and durable metric queue. `serve` exposes `/json/synthetic-NN` and `/metrics`; JSON is capped at 128 mappings per source, uses unique paths per device, and returns generated timestamp metadata. The Prometheus endpoint emits the full selected profile with actual scrape timestamps. Values are deterministic from device, series, and the UTC minute containing each actual timestamp. `queue -run-for` repeats real scheduler cycles and reports actual calls, timestamps, queue state, saturation, and missed runs. `serve -burst-samples` is only for accelerated queue-capacity stress; performance runs use its default value of one sample per active series per scrape.

The queue mode supports a full 24-device, 9,600-series profile without changing production collector limits. It exercises Scheduler, queue batching, persistence, and delivery; it does not claim that the production HTTP/JSON collector accepts 9,600 fields or validate the complete application service path. Keep each candidate's source, queue, and storage directories separate. Compare each candidate's data to the fixture formula at its own timestamps rather than manufacturing cross-candidate timestamp equality.

## Dependency licenses and project license

The checked `main` manifests contain Go direct dependencies `gosnmp`, `golang.org/x/net`, and `gopkg.in/yaml.v3`; their upstream licenses are BSD-family, BSD-3-Clause, and dual MIT/Apache-2.0 respectively. The web lockfile's declared package licenses are MIT (90 entries), Apache-2.0 (3), BSD-3-Clause (1), and ISC (1). A release review must enumerate the full resolved Go module graph and preserve upstream notices. This manifest scan is not an SBOM or a legal clearance; transitive dependency metadata can be incomplete. Benchmark binaries and MIBs add separate license/NOTICE obligations.

Apache-2.0 is a reasonable candidate for HomeMonitor if the owner wants permissive reuse with an explicit contributor patent grant and redistribution conditions. It is not an automatic consequence of dependencies being permissively licensed. The repository has no selected license, so copyright remains reserved by default. Before changing it, decide ownership/copyright holders and contribution terms, inventory transitive source and binary licenses, add the license and any required notices, and review bundled/generated assets. This task does not change the license.

## Sources

- [VictoriaMetrics vmagent](https://docs.victoriametrics.com/victoriametrics/vmagent/) and [single-node scraping](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/)
- [vmbackup](https://docs.victoriametrics.com/victoriametrics/vmbackup/) and [vmrestore](https://docs.victoriametrics.com/victoriametrics/vmrestore/)
- [Prometheus promtool](https://prometheus.io/docs/prometheus/latest/command-line/promtool/)
- [snmp_exporter generator](https://github.com/prometheus/snmp_exporter/tree/main/generator)
- [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0)
