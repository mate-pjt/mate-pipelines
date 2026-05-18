# 02. Task Idempotency And Data Safety

- Treat every task like a database transaction: retries must not create incorrect duplicates or partial final state.
- Use deterministic request keys for external source payload batches.
- Store or send enough metadata to deduplicate: source system, operation, request key, query window, page number, and raw payload hash when useful.
- Prefer upsert or "insert if absent" semantics at persistence boundaries.
- A task that partially succeeds must be safe to rerun.
- Paginated collection must track page number, total count when available, and query window.
- Never silently drop malformed external payloads. Preserve raw data and mark status for later inspection.
