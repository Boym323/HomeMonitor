# Collector runtime (development)

Collector definitions are strict YAML and belong in a machine-specific file
outside the public repository. The public example in `configs/` uses only
synthetic identifiers. Unknown keys, duplicate IDs, more than 512 tasks,
intervals outside 5 seconds to 24 hours, or a timeout longer than its interval
are rejected.

The engine exposes a duplicate-safe module registry and bounded worker pool.
Each collection gets a context timeout. A task cannot overlap itself; queue
pressure skips dispatch until a worker is available. Failures back off up to
15 minutes and successful runs restore the configured interval. Shutdown
cancels active work and waits for workers; collector implementations must
honor context cancellation.

The current scheduler is a library, not yet wired to the HTTP service or a
persistent configuration loader. Its statuses are in-memory and reset on
process restart. Push collection, durable queues, alert delivery, and actual
device integrations are outside this stage.
