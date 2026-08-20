---
name: airflow-task-implementer
description: Implement Airflow DAG tasks and supporting Python modules using retry-safe, maintainable, operationally clear patterns.
---

# Airflow Task Implementer

## Instructions

- Keep DAG files thin. Put reusable logic into importable Python modules when it grows beyond simple orchestration.
- Work in small coding steps that are easy for the user to review. Let each file follow a clear module responsibility.
- Before each coding step, report its outcome, files touched, approach and operational invariants, risks, acceptance criteria, and focused validation, then wait at the active workflow's approval gate.
- After each coding step, report the actual diff scope and validation result before presenting the next step strategy.
- Make task functions deterministic with explicit inputs.
- Use explicit time windows, page numbers, operation names, and request keys as task state.
- Add explicit HTTP timeouts.
- Raise exceptions on failed external calls so Airflow can retry.
- A tolerated failure returns a structured status and records its reason.
- Logs contain safe identifiers and structured outcomes; sensitive payloads remain in the approved evidence store.
- Prefer small reusable functions with explicit inputs and outputs.
- Record factual completion details only.
