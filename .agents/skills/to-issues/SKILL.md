---
name: to-issues
description: Break an approved pipeline plan into independently implementable vertical slices and write them to task.md after user approval.
---

# To Issues

## Instructions

Run `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh` first.

Break the plan into small vertical slices. Each slice should be verifiable on its own and small enough for the user to review comfortably.

Do not use file count as the slicing rule. Prefer logical pipeline boundaries such as one DAG skeleton, one API client, one payload transformer, one backend handoff, or one retry/idempotency behavior.

For each slice, show:

- Title
- Type: HITL or AFK
- Blocked by
- What becomes runnable or testable
- Files likely touched
- Test handoff points for the test workflow

Ask the user whether the granularity and dependency order feel right. After approval, write the slices to `task.md`.

Prefer slices like:

- Local Airflow skeleton boots
- One DAG imports and appears in the UI
- One source API client returns fixture-backed data
- One task sends a raw payload batch to backend
- One retry/idempotency test proves rerun safety

Implementation slices should not absorb the test workflow. Leave clear test handoff points so a separate test agent can write or expand tests after each implementation slice.
