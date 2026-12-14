# HomeMonitor

HomeMonitor is a lightweight monitoring platform for infrastructure and other time-series sources. The public repository contains generic development materials only; internal inventories, deployment details, and machine configuration belong in access-controlled documentation.

## Current state

Architecture A is selected: modular Go pull collectors send raw measurements through HomeMonitor's bounded persistent queue to VictoriaMetrics Community single-node. The Svelte client builds into static assets and provides overview, device and collector status, metric catalog and graphs, incident history, runtime diagnostics, and an authenticated configuration editor. Administration uses a protected bearer token; poller-owned configuration is validated and atomically reloaded, and network collector targets are constrained by explicit CIDRs. The current connected development source is the self-process collector; synthetic browser fixtures are labeled and are never presented as live data. This is not a production deployment or public release. See [architecture and project state](docs/architecture.md), [API contract](docs/api.md), [collector runtime and target policy](docs/collector-runtime.md), [benchmark preparation](docs/benchmark-preparation.md), and [development deployment](docs/dev-deployment.md).

## Requirements and development

- Go 1.27.0 or newer (module target: Go 1.27.0)
- Node.js 24 LTS and npm 11 or newer for web client work
- Git and Make

```sh
make check
```

Build static web assets, then run `make run`. The Go service defaults to
`127.0.0.1:8080`, serves `web/dist`, exposes `GET /healthz`, and reads
VictoriaMetrics from `http://127.0.0.1:8428`. See [API contract](docs/api.md),
[collector runtime](docs/collector-runtime.md), [data contract](docs/data-contract.md),
and [development deployment](docs/dev-deployment.md).

Machine-specific collector definitions and data directories must stay outside the repository. Use the sanitized [collector example](configs/collectors.example.yaml). Never commit internal inventories, private addresses, credentials, operational logs, or production configuration.

## Project boundaries

- Keep collection modular, agentless, and primarily pull based.
- Keep monitoring separate from home automation control.
- VictoriaMetrics Community is the preferred time-series candidate. RRD is not planned.
- Do not add Docker, Kubernetes, Redis, MariaDB, or Grafana without a separately approved architecture decision.
- No license has been selected; all rights are reserved by default.
