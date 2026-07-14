---
description: Airflow pipeline test design and implementation workflow
---

# Title: 파이프라인 테스트

# Description: DAG, task 함수, 외부 API 어댑터, 백엔드 연동 경계를 테스트하는 프로세스

1. `.agents/bin/refresh-rules`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. 작업 시작 전 공통 preflight를 수행하라.
   - 공통 Linear/track/source-of-truth 판단은 `../mate-docs/docs/architecture/workflow-preflight-policy.md`를 따른다.
   - `../mate-docs/llms.md`는 목차로만 사용하고, 필요한 장기 문서 하나만 연다.
   - `../mate-docs/docs/architecture/agent-eval-checks.md`의 Start Gate를 확인하라.
   - Linear issue, `implementation_plan.md`, 브랜치, `git status --short`, `git diff --stat`, `git diff --name-only`로 테스트 범위를 식별하라.
   - 현재 issue를 `In Progress`로 유지한다.
   - 승인된 backend 계약, ADR, 데이터 불변식, 인수 조건을 기대 결과의 기준으로 삼고 실제 DAG/Python 코드와 기존 테스트는 검증 대상으로 분석하라.
   - 변경 범위가 불명확하면 추측해서 테스트하지 말고 필요한 보완 정보를 먼저 요청하라.
3. `pipeline-test-planner` 스킬을 활성화하여 테스트 매트릭스를 먼저 작성하라.
4. 테스트 매트릭스에는 필요한 범위에서 아래 항목을 포함하라.
   - DAG import/load 테스트
   - DAG dependency shape 테스트
   - 순수 Python task 로직 단위 테스트
   - 나라장터 API 클라이언트 테스트
   - 백엔드 ingestion API 클라이언트 테스트
   - 재시도/중복 처리/멱등성 테스트
   - 실패 payload와 malformed payload 테스트
5. 테스트 매트릭스를 유저에게 보여주고 승인을 받아라.
   - 매트릭스에 영문/숫자/하이픈으로 된 짧은 matrix label을 함께 제시한다.
6. 승인 전에는 테스트 파일을 작성하지 마라.
7. 승인 후 `.agents/bin/workflow approve matrix <matrix-label>`을 기록하고 `.agents/bin/workflow guard edit <matrix-label>`을 통과한 뒤 논리 조각 단위로 테스트를 작성한다. 각 조각마다 가능한 범위 제한 검증을 실행하라.
8. 실패 시 수정 전에 `test-workflow-matrix-guide.md`에 따라 production 결함, 테스트 결함, 계약 불명확, 환경 문제로 분류한다.
   - production 결함이면 테스트 기대값을 유지하고 결함을 보고한다.
   - 테스트 결함일 때만 계약 근거를 설명한 뒤 테스트를 수정한다.
   - 커버리지 수치만 맞추기 위한 production 변경, 의미 없는 테스트, 광범위한 제외 설정은 제안하지 않는다.
   - `diagnose` 스킬의 재현 -> 가설 -> 계측 절차를 따른다.
9. 각 조각 완료 후 유저에게 추가/변경된 테스트, 검증 결과, 남은 공백을 짧게 보고하라.
10. Wiki Update Check를 수행하라.
   - 예외적 실패나 다음 단계에서 반드시 알아야 할 내용이 있을 때만 Linear에 짧은 코멘트를 남겨라.
   - 반복될 테스트 전략, flaky 회피 원칙, backend ingestion 계약 검증 방식이 생겼다면 `../mate-docs/docs/lessons` 또는 architecture 문서에 남겨라.
   - 단순 테스트 실행 로그는 기록하지 마라.
11. 다음 조각 진행 여부를 유저에게 확인하라.
