---
name: to-issues
description: Break an approved pipeline plan into independently implementable vertical slices for user approval.
---

# To Issues

## Instructions

Run `.agents/bin/refresh-rules` first.

Break the plan into small vertical slices. Each slice should be verifiable on its own and small enough for the user to review comfortably.

Do not use file count as the slicing rule. Prefer logical pipeline boundaries such as one DAG skeleton, one API client, one payload transformer, one backend delivery boundary, or one retry/idempotency behavior.

For each slice, show:

- Title
- Type: HITL or AFK
- Blocked by
- What becomes runnable
- Files likely touched
- Acceptance criteria and validation commands

Ask the user whether the granularity and dependency order feel right. If persistent status is needed, keep it short in Linear or the final response.

Prefer slices like:

- Local Airflow skeleton boots
- One DAG imports and appears in the UI
- One source API client returns a validated response
- One task sends a raw payload batch to backend
- One retry/idempotency boundary is complete and runnable
