# Isolated benchmark component argument templates

Argument examples only. Use binaries from the same verified VictoriaMetrics Community release. Replace paths with fresh directories after A4 has ended. Do not copy these commands to a live service or reuse any existing data path. These templates bind to loopback and use synthetic scrape targets. Stream aggregation below is an optional isolated experiment; the selected DEV pilot stores raw samples and leaves stream aggregation disabled.

## VictoriaMetrics with native scraping

```sh
victoria-metrics-prod \
  -storageDataPath=/var/tmp/hm-bench/native-data \
  -httpListenAddr=127.0.0.1:18428 \
  -retentionPeriod=30d \
  -promscrape.config=configs/benchmark/victoriametrics-scrape.yml \
  -streamAggr.config=deploy/aggregation.yaml.example \
  -streamAggr.keepInput \
  -dedup.minScrapeInterval=1ms
```

The retention is a short-test placeholder, not a long-term policy. Apply the same VictoriaMetrics version, retention, aggregation, deduplication, and query limits in every candidate.

Both checked-in scrape configs explicitly set `honor_timestamps: true`, so a
synthetic target's sample timestamps remain identical across native scraping
and vmagent. vmagent otherwise uses local scrape timestamps by default; see the
[v1.93.0 upstream release note](https://docs.victoriametrics.com/victoriametrics/changelog/changelog_2023/#v1-93-0).

## vmagent with a bounded persistent queue

```sh
vmagent \
  -promscrape.config=configs/benchmark/vmagent-scrape.yml \
  -remoteWrite.tmpDataPath=/var/tmp/hm-bench/vmagent-queue \
  -remoteWrite.maxDiskUsagePerURL=64MiB \
  -remoteWrite.url=http://127.0.0.1:18428/api/v1/write \
  -httpListenAddr=127.0.0.1:18429
```

The 64 MiB limit is an experimental cap. At saturation, vmagent may drop older buffered blocks; quantify the gap. A unique queue path is required for every run.

## snmp_exporter with a loopback simulator

```sh
snmp_exporter \
  --config.file=configs/benchmark/snmp-exporter.yml \
  --web.listen-address=127.0.0.1:19116
```

Run only against a disposable SNMP simulator bound to `127.0.0.1:1161`. The example community is public and synthetic; it is not suitable for real devices or networks.

## vmalert without external notifications

```sh
vmalert \
  -datasource.url=http://127.0.0.1:18428 \
  -rule=configs/benchmark/vmalert-rules.yml \
  -evaluationInterval=30s \
  -httpListenAddr=127.0.0.1:18430
```

This evaluates rules locally. Add only a disposable loopback mock Alertmanager endpoint in a separate notification-timing scenario.
