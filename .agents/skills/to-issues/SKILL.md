---
name: to-issues
description: Break an approved pipeline plan into independently implementable vertical slices and write them to the workflow-specific task document after user approval.
---

# To Issues

## Instructions

Run `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh` first.

Break the plan into small vertical slices. Each slice should be verifiable on its own and small enough for the user to review comfortably.

Do not use file count as the slicing rule. Prefer logical pipeline boundaries such as one DAG skeleton, one API client, one payload transformer, one backend delivery boundary, or one retry/idempotency behavior.

For each slice, show:

- Title
- Type: HITL or AFK
- Blocked by
- What becomes runnable or testable
- Files likely touched
- Acceptance criteria and validation commands

Ask the user whether the granularity and dependency order feel right. After approval, write the slices to the correct workflow task document:

- implementation slices: `tasks/implement.md`
- test slices: `tasks/test.md`
- review follow-ups: `tasks/review.md`
- inspect preflight criteria or current QC queue: `tasks/inspect.md`

Before writing, compare `implementation_plan.md` `active_track` with the target task document `track`:

- preserve completed slices when the track is unchanged.
- when a different previous track is fully closed, replace only the current workflow's task document and set its `track` to the new value.
- never create a task archive; use Git history.

Prefer slices like:

- Local Airflow skeleton boots
- One DAG imports and appears in the UI
- One source API client returns fixture-backed data
- One task sends a raw payload batch to backend
- One retry/idempotency test proves rerun safety

Implementation slices should not absorb the test workflow. Record acceptance criteria and changed behavior only; a separate test agent must independently derive test scenarios from the actual implementation and git diff.
