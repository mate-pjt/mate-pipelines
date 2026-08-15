---
name: pipeline-test-planner
description: Build a risk-based test matrix for one Airflow PR slice.
---

# Pipeline Test Planner

Use approved contracts, child issue risk checks, actual DAG·Python diff, and existing tests.

For each P0/P1 risk or core invariant, connect a counterexample, boundary, or failure scenario and a focused unittest command.

## Layers

- DAG import and dependency shape
- Pure Python task logic
- Source API pagination, empty response, malformed response, error, timeout, rate limit
- Backend acceptance, rejection, retryable failure
- Retry and idempotency with repeated delivery
- Configuration and secret handling
- Stored result, task state, log event, and silent-failure evidence

Output the matrix, existing coverage, required additions, focused commands, and inspect full-suite command.
