---
name: airflow-task-implementer
description: Implement Airflow DAG tasks and supporting Python modules using retry-safe, testable, operationally clear patterns.
---

# Airflow Task Implementer

## Instructions

- Keep DAG files thin. Put reusable logic into importable Python modules when it grows beyond simple orchestration.
- Work in small logical slices that are easy for the user to review. Do not force code into fewer files when a proper module boundary is clearer.
- Before editing, report the slice goal, files touched, reasons, approach, risks, acceptance criteria, and validation commands.
- Make task functions deterministic with explicit inputs.
- Use time windows, page numbers, operation names, and request keys instead of hidden global state.
- Add explicit HTTP timeouts.
- Raise exceptions on failed external calls so Airflow can retry.
- Avoid swallowing errors. If a failure must be tolerated, return a structured status and log why.
- Do not log secrets or full sensitive payloads.
- Prefer small functions that can be unit tested without starting Airflow.
- Record factual completion details only. Do not suggest test scenarios, review targets, or review guidance. Test and review workflows must infer their own scope from the actual code, task state, and git diff.
