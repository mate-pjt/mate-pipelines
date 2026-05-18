# mate-pipelines

Airflow data pipelines for Mate.

## Initial Scope

- Collect Nara bidding notice source payloads.
- Send raw JSON batches to `mate-backend` internal ingestion APIs.
- Keep orchestration, retry, and backfill logic outside the Spring Boot API server.

## Codex Harness

This repository has its own pipeline-specific Codex harness.

```bash
.agents/bin/workflow design
.agents/bin/workflow implement
.agents/bin/workflow test
.agents/bin/workflow review
.agents/bin/workflow inspect
```

The harness is intentionally different from `mate-backend`: it focuses on Airflow DAG safety, retry/idempotency, source payload preservation, backend ingestion boundaries, and pipeline tests.
