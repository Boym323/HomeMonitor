# HomeMonitor

HomeMonitor is a planned, lightweight monitoring platform for infrastructure and other time-series sources. The public repository contains generic development materials only; internal inventories, deployment details, and machine configuration belong in access-controlled documentation.

## Status

Development pilot work is in progress on `dev/goal-pilot`. Stages 02–03 add the
VictoriaMetrics Community HTTP adapter, storage-independent metric contract
and rollups, strict YAML inventory validation, and a bounded collector
scheduler. These libraries are not yet wired into the service and do not claim
production deployment, long-term retention, or live device integrations.

## Planned architecture

- Go service and collector framework
- Svelte, TypeScript, and Vite web client built as static assets
- VictoriaMetrics Community as the preferred time-series store, subject to a targeted pilot and verification of retention and aggregation requirements
- YAML collector definitions and SQLite metadata if needed

RRD is not a planned backend or benchmark target. Any future historical migration is a separate decision.

## Requirements

- Go 1.27 (latest patch release)
- Node.js 24 LTS and npm 11 or newer for the web client
- Git and Make

No Docker or Kubernetes setup is required.

## Development

```sh
make check
```

Run the development server with `make run`; the initial service exposes only `GET /healthz` on `127.0.0.1:8080`.

For web client work:

```sh
cd web
npm ci
npm run dev
```

Do not put real credentials or internal endpoints in `.env` files tracked by Git. Use synthetic data in tests.

## Public repository safety

Before committing, review the staged diff and verify it contains no secrets, private addresses, real SSH details, internal inventory, production settings, logs, or operational exports. CI uses read-only repository permissions and runs static checks plus a secret scan.

## License

No license has been selected yet. All rights are reserved by default; do not assume permission to reuse this code until the owner adds a license.
