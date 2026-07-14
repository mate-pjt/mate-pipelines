---
name: diagnose
description: Disciplined diagnosis loop for failing DAGs, broken tasks, scheduler issues, dependency errors, and pipeline data bugs.
---

# Diagnose

## Instructions

Confirm the active workflow already ran `.agents/bin/refresh-rules`; rerun it only when the workflow or session changed.

Use this loop:

1. Reproduce
   - Capture the exact failing command, DAG id, task id, run id, log line, or payload.
2. Minimize
   - Reduce to a DAG import check, unit test, mocked API response, or one task invocation.
3. Hypothesize
   - List 3 ranked, falsifiable causes before changing code.
4. Instrument
   - Add targeted temporary logs only when needed. Prefix them with `[DEBUG-...]`.
5. Fix
   - Change the smallest correct surface.
6. Regression test
   - Add or update a test if there is a meaningful seam.
7. Cleanup
   - Remove temporary debug logs and throwaway scripts.

Do not guess-fix Airflow failures without a reproducible signal.
