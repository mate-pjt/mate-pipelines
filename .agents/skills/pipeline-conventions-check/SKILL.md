---
name: pipeline-conventions-check
description: Validate Mate Airflow pipeline changes against DAG, idempotency, backend boundary, config, logging, and testing rules.
---

# Pipeline Conventions Check

## Use this skill when

- Creating or editing DAG files under `dags/`
- Creating or editing reusable Python pipeline modules
- Adding Airflow configuration, Docker Compose, tests, fixtures, or scripts
- Reviewing pipeline code before a commit

## Instructions

### Step 0: Rule refresh

Confirm the active workflow already ran `.agents/bin/refresh-rules`; rerun it only when the workflow or session changed.

### Checklist

#### DAG shape

- [ ] DAG module import has no network calls, DB calls, downloads, heavy parsing, or secret reads that can fail scheduler parsing.
- [ ] DAG expresses orchestration clearly: schedule, default args, tasks, dependencies, tags.
- [ ] Task IDs are stable and domain-readable.
- [ ] DAG logic is not hiding large business logic inside the DAG file.

#### Task safety

- [ ] Each task is safe to retry.
- [ ] Each task has deterministic inputs for the run: query window, page number, operation, or request key.
- [ ] Partial success can be retried without corrupting data.
- [ ] Pagination, empty result, timeout, and API error cases are considered.

#### Backend boundary

- [ ] Airflow sends raw source payloads to backend ingestion APIs instead of directly mutating application tables.
- [ ] Backend API URL, auth, and environment-specific values are configurable.
- [ ] Backend response failure paths are handled explicitly.

#### Config and secrets

- [ ] No real secrets are committed.
- [ ] Runtime settings use environment variables, Airflow Variables, or Connections.
- [ ] Logs do not expose tokens, service keys, raw personal identifiers, or full sensitive payloads.

#### Tests

- [ ] DAG import/load can be checked.
- [ ] Reusable Python logic has unit tests when practical.
- [ ] Network calls are mocked in tests.
- [ ] Retry/idempotency-sensitive behavior has a test or a documented reason why it cannot yet be tested.

## Gotchas

- Airflow parses DAG files repeatedly. Top-level code is not "startup code"; it is scheduler parse code.
- A task may run again after failure, manual clear, backfill, or worker crash.
- Airflow metadata DB is not the Mate application DB.
- Airflow Variables are runtime configuration, not a replacement for versioned code or source-controlled defaults.
