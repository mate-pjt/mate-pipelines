---
name: to-issues
description: Turn an approved pipeline capability into merge-safe Linear child PR slices.
---

# To Issues

1. Identify independently shippable pipeline outcomes.
2. Create one child issue per repository PR slice.
3. Connect Backend and Pipelines children through explicit API or data contract dependencies.
4. Add `done_when`, `non_goals`, `allowed_files`, `risk_checks`, `validation_commands`.
5. Verify standalone merge, DAG import, test, review, rollback, and forward compatibility.
6. Present dependency order for user approval.

A coding step such as one client, task, or DAG group stays inside its parent PR slice.
