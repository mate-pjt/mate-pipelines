---
description: Airflow pipeline code review workflow
---

# Title: 파이프라인 리뷰

# Description: 변경된 DAG/Python/설정 파일을 운영 안정성, 데이터 품질, 보안, 테스트 관점에서 리뷰하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. **Upstream context preflight (필수)**:
   - 리뷰 전에 아래 문서를 반드시 읽어라.
     - Linear issue/project track
     - `../mate-docs/llms.md`
     - `implementation_plan.md`
     - `tasks/implement.md`
     - `tasks/test.md`
     - `tasks/review.md`
   - 사용자가 Linear issue를 직접 지정하지 않았다면 `현재 브랜치 MAT key` -> `current-focus + repo:mate-pipelines` -> `git diff와 같은 active_track의 repo:mate-pipelines issue` 순서로 리뷰 대상 후보를 식별하라.
   - 후보 issue는 리뷰 범위를 좁히는 힌트일 뿐이다. findings는 반드시 실제 DAG/Python 코드, 테스트, 설정, backend 계약, git diff를 기준으로 판단하라.
   - 후보가 여러 개면 변경 파일과 issue의 연결 근거를 보고하고, 리뷰 시작 전에 대상 issue 확인을 받아라.
   - Linear issue에서 Implement/Test 상태를 확인하고 리뷰 범위 후보를 확인하되, 리뷰 findings는 반드시 실제 코드, 테스트, 설정, git diff를 직접 분석해서 도출하라.
   - Linear issue, task 문서, 실제 git diff가 서로 다른 진행 상태를 말하면 리뷰 findings 전에 context mismatch로 보고하라.
   - `tasks/implement.md`에서 완료된 구현 slice의 `Changed files`, `DAG/behavior changed`, `Backend contract impact`, `Acceptance criteria result`, `Validation run`은 범위 확인과 문맥 정합성 검사용으로만 확인하라.
   - 구현자가 남긴 완료 기록을 리뷰 관점이나 안전성 판단의 정답으로 간주하지 마라.
   - `tasks/test.md`에서 해당 구현 slice에 대해 실제로 작성/실행된 테스트와 남은 테스트 공백을 확인하라.
   - `git status`, `git diff --name-only`, 필요하면 `git diff`로 실제 변경 범위를 확인하라.
   - 변경된 DAG/Python 코드, 테스트 코드, 설정, backend 계약, 운영 실패 가능성을 독립적으로 분석해서 리뷰 범위를 결정하라.
   - 구현 작업표, 테스트 작업표, 실제 diff가 서로 맞지 않으면 리뷰 findings 전에 "context mismatch"로 먼저 보고하라.
   - `implementation_plan.md`, `tasks/implement.md`, `tasks/test.md`의 track이 모두 같은지 확인하라. 다르면 현재 track의 구현/테스트 완료 기록이 준비되지 않은 것이므로 중단하라.
   - `tasks/review.md`의 track만 다르고 이전 review finding이 모두 해결·커밋됐다면 `tasks/review.md`만 현재 track의 빈 작업표로 교체하라.
   - 이전 track에 미해결 finding이나 uncommitted review fix가 있으면 기존 내용을 보존하고 blocker를 보고하라.
   - 같은 track이면 해결된 finding도 현재 큰 작업 범위가 끝날 때까지 유지하고 archive 파일은 만들지 마라.
3. `git status`와 `git diff`로 변경 파일 목록을 먼저 파악하라.
4. 리뷰는 아래 순서로 수행하라.
   - DAG import 시점에 부작용이 없는가
   - Task가 재시도 가능하고 멱등한가
   - 원본 payload 보존과 backend ingestion 계약이 깨지지 않는가
   - Secrets가 코드/로그/git에 노출되지 않는가
   - 날짜 범위, pagination, rate limit, timeout, retry가 안전한가
   - Backfill 시 중복/누락 위험이 없는가
   - 테스트가 DAG loader와 핵심 task 로직을 커버하는가
5. Findings를 심각도 순서로 제시하라.
6. Findings와 후속 수정 상태는 `tasks/review.md`에 기록하라.
7. 수정이 필요하면 수정안을 먼저 제안하고, 유저 승인 전에는 review-driven edit을 하지 마라.
8. 수정 승인을 받으면 `.agents/bin/workflow approve review-fixes`를 기록한 뒤 최소 파일 범위로 수정하라.
9. 수정 후 필요한 범위 제한 검증을 실행하고 결과를 보고하라.
10. Wiki Update Check를 수행하라.
    - Linear issue의 Review 상태 또는 코멘트를 갱신해야 하는지 확인하라.
    - 같은 리뷰 지적이 반복될 가능성이 있으면 `../mate-docs/docs/lessons`에 방지 원칙으로 남겨라.
    - 장기 파이프라인/백엔드 계약 결정이 바뀌었으면 `../mate-docs/docs/decisions` 또는 architecture 문서를 갱신하라.
    - 단순 finding 목록 전체를 wiki에 복사하지 마라.
