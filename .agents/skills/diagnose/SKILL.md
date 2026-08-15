---
name: diagnose
description: Disciplined diagnosis loop for failing DAGs, broken tasks, scheduler issues, dependency errors, and pipeline data bugs.
---

# Diagnose

## Instructions

Run `.agents/bin/refresh-rules` first.

Use this loop:

1. Reproduce
   - Capture the exact failing command, DAG id, task id, run id, log line, or payload.
2. Minimize
   - Reduce to the narrowest deterministic check or one task invocation.
3. Hypothesize
   - List 3 ranked, falsifiable causes before changing code.
4. Instrument
   - Add targeted temporary logs for the selected hypothesis. Prefix them with `[DEBUG-...]`.
5. Fix
   - Change the smallest correct surface.
6. Verify
   - Re-run the narrow check and the relevant broader check.
7. Cleanup
   - Restore the production logging surface and keep reusable diagnosis fixtures.

Each fix starts from a reproducible signal and ends with focused validation evidence.
