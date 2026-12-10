# HomeMonitor contributor instructions

## Project scope

- HomeMonitor is a lightweight, extensible monitoring platform. Keep collection agentless and primarily pull based; keep integrations and collection definitions modular.
- VictoriaMetrics Community is the preferred time-series backend. Do not add an RRD backend or an RRD benchmark.
- Preserve the separation between monitoring and home automation control.

## Public repository and security

- This repository is public. Commit only generic source code, synthetic test data, and public development documentation.
- Never commit internal inventories, private addresses, real SSH configuration or aliases, credentials, tokens, private keys, production configuration, logs, screenshots, or operational exports.
- Keep machine-specific configuration outside the repository. Provide sanitized examples only, and use placeholders for secrets.
- Before committing, review the complete staged diff and scan for accidentally included secrets or internal data. Do not expose secrets in CI logs or artifacts.
- Use least-privilege CI permissions and pin third-party GitHub Actions to full commit SHAs.
- Keep LibreNMS and production systems untouched until a separately documented migration is accepted.

## Development

- Backend: Go. Keep runtime dependencies small and prefer the standard library unless a dependency has a clear need.
- Web client: Svelte, TypeScript, and Vite. Build static assets; do not require a persistent Node.js runtime in production.
- Run `make check` before proposing changes. CI runs the same Go and web checks.
- Add tests for behavior and keep fixtures synthetic. Do not treat missing samples as zero.
- Document operational procedures and internal deployment details in the appropriately ACL-protected DokuWiki, not here.

## Change discipline

- Keep changes focused and explain user-visible or operational effects in the README or relevant docs.
- Do not add Docker, Kubernetes, Redis, MariaDB, Grafana, or an RRD implementation without a separately approved architecture decision.
