# HomeMonitor

HomeMonitor is a lightweight monitoring platform for infrastructure and other time-series sources. The public repository contains generic development materials only; internal inventories, deployment details, and machine configuration belong in access-controlled documentation.

## Current state

Commit `2697fd1` closes the architecture comparison and records candidate A for the functional DEV pilot: HomeMonitor's bounded persistent queue writes raw samples to VictoriaMetrics Community single-node. Synthetic correctness, resource and recovery gates passed for the documented scope. This is not a production deployment or release. A 48-hour pilot with selected read-only infrastructure sources remains to be run; long-term retention sizing and physical host I/O remain open. See [architecture and project state](docs/architecture.md), [benchmark preparation](docs/benchmark-preparation.md), and [DEV deployment and pilot procedure](docs/dev-deployment.md).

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
