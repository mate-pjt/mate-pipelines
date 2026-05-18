---
name: pipeline-test-planner
description: Plan and write tests for Airflow DAGs, task functions, source API clients, backend ingestion clients, and retry/idempotency behavior.
---

# Pipeline Test Planner

## Instructions

Create a test matrix before writing tests.

Recommended layers:

- DAG loader test: DAG imports without scheduler-breaking side effects.
- DAG shape test: expected task IDs and dependencies exist.
- Task function unit test: pure Python logic works without Airflow runtime.
- Source API client test: pagination, empty response, API error, timeout.
- Backend client test: accepted batch, rejected batch, retryable failure.
- Idempotency test: repeated run uses the same request key and does not duplicate logical output.
- Config test: required environment variables or Airflow connection names are documented.

Prefer fixtures over live external API calls.
