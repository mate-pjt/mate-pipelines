# 02. Task Idempotency And Data Safety

- Treat every task like a database transaction: retries converge on one correct final state.
- Use deterministic request keys for external source payload batches.
- Store or send enough metadata to deduplicate: source system, operation, request key, query window, page number, and raw payload hash when useful.
- Prefer upsert or "insert if absent" semantics at persistence boundaries.
- A task that partially succeeds supports safe rerun from its recorded state.
- Paginated collection must track page number, total count when available, and query window.
- Preserve malformed external payloads and record an explicit status for later inspection.
