# Mate Pipelines Codex Harness

This repository uses workflow files as top-level orchestration contracts. They are not casual reference docs.

## Mandatory Entry

For any request that mentions or implies a workflow, run the workflow launcher before planning or editing:

```bash
.agents/bin/workflow design
.agents/bin/workflow implement
.agents/bin/workflow test
.agents/bin/workflow review
.agents/bin/workflow inspect
```

Use the closest workflow when the user says things like "기획", "설계", "구현", "개발", "테스트", "리뷰", "점검", "QC", "DAG", "Airflow", "pipeline", "수집", or "배치".

After running the launcher:

- Treat the state file printed by the launcher as the current workflow contract.
- Read the workflow file printed by the launcher.
- Use referenced skills as subroutines, not replacements for the workflow.
- Run referenced scripts when instructed.
- Preserve approval gates exactly. Stop and ask when the workflow requires approval.
- Follow the stop conditions printed by the launcher.
- Run `.agents/bin/workflow check` after starting a workflow and before resuming a workflow.
- Run `.agents/bin/workflow guard edit` immediately before file edits during workflow work.
- When the user explicitly approves a gate, record it with the matching command:
  - `.agents/bin/workflow approve plan`
  - `.agents/bin/workflow approve matrix`
  - `.agents/bin/workflow approve slice`
  - `.agents/bin/workflow approve review-fixes`
  - `.agents/bin/workflow approve commit`

## Workflow Map

- `design`: clarify the pipeline goal, data contract, schedule, retry/backfill behavior, storage boundary, and write `implementation_plan.md`.
- `implement`: read the approved plan, slice work into `tasks/implement.md`, implement one vertical slice at a time.
- `test`: propose a DAG and pipeline test matrix, get approval, then add tests by logical slice.
- `review`: inspect changed files with Airflow, data quality, reliability, security, and maintainability lenses.
- `inspect`: run final QC gates and propose a conventional commit message.

## Airflow Learning Contract

- When the user is learning Airflow, follow `docs/study-method.md`.
- The assistant explains concepts, architecture, low-level mechanics, commands, expected results, error diagnosis, Mate project application, interview talking points, and understanding-check questions.
- The user runs Airflow installation, setup, UI checks, DAG triggers, and local commands directly.
- Do not skip from concept to commands. Explain the full picture, component location, low-level behavior, code-level example, Mate application, interview answer, and check questions.
- Prefer diagrams for Scheduler, Executor, Worker, Metadata DB, Broker, DAG Run, Task Instance, retry, backfill, and queue behavior.

## Project Rules

- Shared Mate domain and architecture context lives in `../mate-docs/llms.md`. Read it before work that crosses pipelines, backend, product domain, or long-lived design decisions.
- Before workflow-specific planning, read `../mate-docs/llms.md`, find `active_track` from `implementation_plan.md`, and read `../mate-docs/workboard/{active_track}.md` when it exists. Use the workboard as the current slice status board, and report mismatches between workboard, task docs, and git diff before continuing.
- Before finishing design, implement, test, or review work, run a Wiki Update Check using `../mate-docs/docs/architecture/llm-wiki-operating-system.md` as the standard.
- Keep `AGENTS.md` as a high-level harness contract. Put detailed domain, feature, study, lessons, and decision-writing standards in `mate-docs`, not here.
- Before architecture-sensitive work, run `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`.
- Preserve user changes. Do not reset, checkout, or revert unrelated work without explicit approval.
- DAG files live under `dags/`; reusable Python code should live outside DAG files once the logic grows.
- Keep Airflow DAG import time light: no network calls, DB calls, file downloads, or heavy parsing at module import time.
- Treat each Airflow task as retryable and idempotent.
- Prefer raw source preservation plus backend ingestion APIs over direct writes to the Mate application schema.
- Implement work must be split by small logical pipeline slices, not by an arbitrary file-count target.
- Workflow task documents are split by responsibility under `tasks/`, use `active_track`/`track`, and are linked by lifecycle rules defined in the workflow files.
- Before editing during implement workflow, report the detailed implementation strategy: slice goal, files to create/update, why each file is needed, implementation approach, alternatives/trade-offs, risks, acceptance criteria, and validation commands.
- After the user approves an implementation strategy, ask every slice whether the user wants to type the code directly or wants the agent to apply the edits. If the user chooses direct typing, provide file-by-file code and do not edit files.
- Do not distort DAG/module structure to satisfy a small file count. If a coherent slice touches several files, keep the structure right and make the slice small enough for review.
- Implement agents should hand off test scenarios to the test workflow; test agents own test writing and test expansion unless the user explicitly combines the roles.
- Prefer slice-scoped validation during a slice, then run available pipeline checks before declaring completion.
