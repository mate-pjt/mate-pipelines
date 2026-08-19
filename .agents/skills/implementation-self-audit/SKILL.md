---
name: implementation-self-audit
description: Use after an approved Pipeline implementation slice is complete and before handoff to test workflow. Verify the final DAG and Python production diff against the approved operational contract and report auditable PASS, FAIL, or N/A evidence without prescribing test scenarios.
---

# Pipeline Implementation Self-Audit

Run this after production implementation and focused validation. It checks implementation quality and orchestration correctness; it does not replace independent test or review.

## Inputs

- Linear child `done_when`, `non_goals`, `allowed_files`, `risk_checks`, and `validation_commands`
- Approved issue-specific plan and slice strategy
- Final diff stat, name-only list, DAG graph changes, and path-scoped production diff
- Focused validation output and unresolved failure evidence

## Required Audit

Report every row as `PASS`, `FAIL`, or `N/A` with concrete evidence. `N/A` requires a reason.

| Area | Required decision |
| --- | --- |
| Approved contract | Every approved collection, branch, wait, completion, and failure behavior is implemented and traceable to the final diff. |
| Scope | No unapproved DAG, task, dependency, configuration, API call, or compatibility change was introduced. |
| DAG graph | Task dependencies, TaskGroup boundaries, trigger rules, branching, skip propagation, dynamic mapping, and zero-length mapping preserve the intended flow. |
| Responsibilities | DAG files orchestrate; reusable modules own task logic; clients own transport; Backend owns normalization and database writes. |
| Data boundary | Backend request and response contracts, request keys, pagination, counts, query types, XCom values, and raw-payload preservation match the approved contract. |
| Failure and recovery | Retry, idempotency, timeout, partial success, terminal failure, readiness, complete, and rerun behavior cannot silently skip or duplicate work. |
| Capacity and scheduling | Pool, concurrency, rate limit, reschedule/deferral, priority, schedule, catchup, and backfill effects are explicitly checked. |
| Configuration and security | Environment defaults, secret handling, URL validation, logging fields, and Airflow import-time behavior are safe and deterministic. |
| Function documentation | Every new or meaningfully changed production function was reviewed; task, client, orchestration, and non-obvious helpers have current Korean docstrings or reason comments, and omissions are limited to self-explanatory one-line code. |
| Maintainability | Names, module placement, repeated task logic, comments, and abstractions match existing patterns and keep future DAG changes local. |
| Validation integrity | Focused validation exercised the changed production boundary without weakening production behavior or existing expectations merely to pass. |
| Residual risk | Unverified external behavior, operational dependency, deployment step, or deferred work is explicitly reported. |

## Gate

1. Build the audit from the approved plan, actual DAG graph, and final diff rather than the implementation summary.
2. A `FAIL` returns the slice to the coding loop. Fix it, rerun affected focused validation, and repeat the full audit.
3. Do not report implementation complete or hand off to test workflow while any `FAIL` remains.
4. Do not prescribe test files, scenarios, or a test matrix. Record production behavior and evidence only.
5. Stop for a contract decision when the approved flow is contradictory instead of selecting a convenient runtime interpretation.
6. Include the changed production function list and documentation decision in the audit; a missing required comment is a `FAIL`.

## Completion Report

Include the completed audit table, changed DAG and module boundaries, focused validation evidence, and residual operational risks.
