---
description: Airflow pipeline code review workflow
---

# Title: 파이프라인 리뷰

# Description: 변경된 DAG/Python/설정 파일을 운영 안정성, 데이터 품질, 보안, 테스트 관점에서 리뷰하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. **Upstream context preflight (필수)**:
   - 공통 Linear/track/source-of-truth 판단은 `../mate-docs/docs/architecture/workflow-preflight-policy.md`를 따른다.
   - `../mate-docs/llms.md`는 목차로만 사용하고, 필요한 장기 문서 하나만 연다.
   - `../mate-docs/docs/architecture/agent-eval-checks.md`의 Start Gate를 확인하라.
   - `tasks/implement.md`, `tasks/test.md`의 `Handoff Summary`와 `git diff --name-only`로 리뷰 범위를 먼저 확인하라. detail 섹션은 summary가 없거나 충돌하거나 부족할 때만 연다.
   - 구현자가 남긴 완료 기록을 리뷰 관점이나 안전성 판단의 정답으로 간주하지 마라.
   - 후보 issue와 task 문서는 범위 힌트일 뿐이다. findings는 반드시 실제 DAG/Python 코드, 테스트, 설정, backend 계약, git diff를 기준으로 판단하라.
   - 변경된 DAG/Python 코드, 테스트 코드, 설정, backend 계약, 운영 실패 가능성을 독립적으로 분석해서 리뷰 범위를 결정하라.
   - 새 `tasks/review.md`를 만들 때 최상단에 `Handoff Summary` 섹션을 포함하라.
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
   - 리뷰가 끝날 때 `tasks/review.md` 최상단의 `Handoff Summary`를 최신 상태로 갱신하라. summary에는 `Track`, `Review scope`, `Findings summary`, `Fixes applied`, `Remaining risks`, `Validation reviewed`, `Next phase`만 짧게 남긴다.
7. 수정이 필요하면 수정안을 먼저 제안하고, 유저 승인 전에는 review-driven edit을 하지 마라.
8. 수정 승인을 받으면 `.agents/bin/workflow approve review-fixes`를 기록한 뒤 최소 파일 범위로 수정하라.
9. 수정 후 필요한 범위 제한 검증을 실행하고 결과를 보고하라.
10. Wiki Update Check를 수행하라.
   - Linear issue의 Review 상태 또는 코멘트를 갱신해야 하는지 확인하라.
   - 미해결 P0/P1이 없으면 Linear issue를 `In Review + phase:inspect`로 넘긴다. Linear 도구를 사용할 수 없으면 최종 응답에 필요한 상태 업데이트를 명시한다.
   - `../mate-docs/docs/architecture/agent-eval-checks.md`의 Finish Gate를 확인하라.
   - 같은 리뷰 지적이 반복될 가능성이 있으면 `../mate-docs/docs/lessons`에 방지 원칙으로 남겨라.
    - 장기 파이프라인/백엔드 계약 결정이 바뀌었으면 `../mate-docs/docs/decisions` 또는 architecture 문서를 갱신하라.
    - 단순 finding 목록 전체를 wiki에 복사하지 마라.
