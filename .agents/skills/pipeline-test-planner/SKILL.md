---
name: pipeline-test-planner
description: Plan and write tests for Airflow DAGs, task functions, source API clients, backend ingestion clients, and retry/idempotency behavior.
---

# Pipeline Test Planner

## Instructions

Create a test matrix before writing tests.

Follow `../mate-docs/docs/architecture/test-workflow-matrix-guide.md`. Use approved domain rules, ADRs, backend/API contracts, and acceptance criteria as the test oracle. Treat production code and existing tests as verification targets, not as the source of expected results.

For every P0/P1 risk or core invariant, include at least one counterexample, boundary, or failure scenario that would fail if the implementation assumption were wrong. If none applies, record why.

Recommended layers:

- DAG loader test: DAG imports without scheduler-breaking side effects.
- DAG shape test: expected task IDs and dependencies exist.
- Task function unit test: pure Python logic works without Airflow runtime.
- Source API client test: pagination, empty response, API error, timeout.
- Backend client test: accepted batch, rejected batch, retryable failure.
- Idempotency test: repeated run uses the same request key and does not duplicate logical output.
- Config test: required environment variables or Airflow connection names are documented.

Prefer fixtures over live external API calls.
