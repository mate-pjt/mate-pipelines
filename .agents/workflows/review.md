---
description: Airflow pipeline code review workflow
---

# Title: 파이프라인 리뷰

# Description: 변경된 DAG/Python/설정 파일을 운영 안정성, 데이터 품질, 보안, 테스트 관점에서 리뷰하는 프로세스

1. `.agents/bin/refresh-rules`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. 작업 시작 전 공통 preflight를 수행하라.
   - 공통 Linear/track/source-of-truth 판단은 `../mate-docs/docs/architecture/workflow-preflight-policy.md`를 따른다.
   - `../mate-docs/llms.md`는 목차로만 사용하고, 필요한 장기 문서 하나만 연다.
   - `../mate-docs/docs/architecture/agent-eval-checks.md`의 Start Gate를 확인하라.
   - Linear issue, `implementation_plan.md`, 브랜치, `git status --short`, `git diff --stat`, `git diff --name-only`로 리뷰 범위를 식별하라.
   - 리뷰를 시작할 때 현재 issue를 `In Review`로 맞춘다.
   - 실제 DAG/Python 코드, 테스트, 설정, backend 계약, 운영 실패 가능성을 기준으로 findings를 판단하라.
3. 리뷰는 아래 순서로 수행하라.
   - DAG import 시점에 부작용이 없는가
   - Task가 재시도 가능하고 멱등한가
   - 원본 payload 보존과 backend ingestion 계약이 깨지지 않는가
   - Secrets가 코드/로그/git에 노출되지 않는가
   - 날짜 범위, pagination, rate limit, timeout, retry가 안전한가
   - Backfill 시 중복/누락 위험이 없는가
   - 테스트가 DAG loader와 핵심 task 로직을 커버하는가
   - 테스트 기대값이 승인된 backend·데이터 계약보다 현재 코드 동작에 맞춰 약화되지 않았는가
   - 회귀 테스트 삭제, assertion 완화, 과도한 mock, skip 추가에 계약 근거가 있는가
   - 커버리지 수치를 위해 production 구조나 제외 설정을 왜곡하지 않았는가
4. Findings를 심각도 순서로 제시하라.
5. 수정이 필요하면 수정안을 먼저 제안하고, 유저 승인 전에는 review-driven edit을 하지 마라.
6. 수정 승인을 받으면 finding을 나타내는 짧은 label을 정하고 `.agents/bin/workflow approve review-fixes <finding-label>`과 `.agents/bin/workflow guard edit <finding-label>`을 통과한 뒤 최소 파일 범위로 수정하라.
7. 수정 후 필요한 범위 제한 검증을 실행하고 결과를 보고하라.
8. Wiki Update Check를 수행하라.
   - 예외적 실패나 다음 단계에서 반드시 알아야 할 내용이 있을 때만 Linear에 짧은 코멘트를 남겨라.
   - 같은 리뷰 지적이 반복될 가능성이 있으면 `../mate-docs/docs/lessons`에 방지 원칙으로 남겨라.
   - 장기 파이프라인/백엔드 계약 결정이 바뀌었으면 `../mate-docs/docs/decisions` 또는 architecture 문서를 갱신하라.
   - 단순 finding 목록 전체를 wiki에 복사하지 마라.
