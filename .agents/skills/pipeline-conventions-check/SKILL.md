---
name: pipeline-conventions-check
description: Check one Mate pipeline PR slice against Airflow, data, security, and responsibility boundaries.
---

# Pipeline Conventions Check

## DAG and responsibility

- DAG module import performs lightweight declaration and dependency construction.
- DAG expresses schedule, tasks, dependencies, tags, retry, Pool, timeout, and trigger rules.
- Reusable modules own task logic, clients, parsing, and state transitions.
- Task IDs and input windows remain deterministic.

## Reliability

- Retry repeats the same logical operation safely.
- Idempotency keys and duplicate delivery converge on one logical result.
- Pagination, empty result, timeout, rate limit, partial success, backfill, and worker restart have explicit outcomes.
- Task state, Backend state, and logs reveal silent failure.

## Backend and data

- Source payloads cross the Backend ingestion API with original evidence preserved.
- Backend URL, auth, and environment values come from runtime configuration.
- Backend rejection and retryable failure map to explicit Airflow outcomes.

## Security

- Runtime secrets use Airflow Connections, Variables, or environment values.
- Logs carry safe identifiers and structured outcomes.
- Personal data and source payload detail follow the approved risk checks.

Report pass/fail with path references and focused validation commands.
