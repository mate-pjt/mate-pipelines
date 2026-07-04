---
description: Airflow pipeline test design and implementation workflow
---

# Title: 파이프라인 테스트

# Description: DAG, task 함수, 외부 API 어댑터, 백엔드 연동 경계를 테스트하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. **Upstream context preflight (필수)**:
   - 공통 Linear/track/source-of-truth 판단은 `../mate-docs/docs/architecture/workflow-preflight-policy.md`를 따른다.
   - `../mate-docs/llms.md`는 목차로만 사용하고, 필요한 장기 문서 하나만 연다.
   - `../mate-docs/docs/architecture/agent-eval-checks.md`의 Start Gate를 확인하라.
   - `tasks/implement.md`의 `Handoff Summary`와 `git diff --name-only`로 구현 범위를 먼저 확인하라. detail 섹션은 summary가 없거나 충돌하거나 부족할 때만 연다.
   - 구현자가 남긴 완료 기록을 테스트 설계의 정답으로 간주하지 마라.
   - 변경된 DAG/Python 코드, 기존 테스트, backend 계약, 운영 실패 가능성을 독립적으로 분석해서 테스트 매트릭스를 작성하라.
   - 구현 완료 기록이 없거나 불충분하면 테스트를 추측해서 작성하지 말고, 필요한 보완 정보를 먼저 요청하라.
   - 테스트 매트릭스에는 어떤 implementation slice를 검증하는지 명시하라.
   - 새 `tasks/test.md`를 만들 때 최상단에 `Handoff Summary` 섹션을 포함하라.
3. `pipeline-test-planner` 스킬을 활성화하여 테스트 매트릭스를 먼저 작성하라.
4. 테스트 매트릭스에는 최소한 아래 항목을 포함하라.
   - DAG import/load 테스트
   - DAG dependency shape 테스트
   - 순수 Python task 로직 단위 테스트
   - 나라장터 API 클라이언트 테스트
   - 백엔드 ingestion API 클라이언트 테스트
   - 재시도/중복 처리/멱등성 테스트
   - 실패 payload와 malformed payload 테스트
5. 테스트 매트릭스를 유저에게 보여주고 승인을 받아라.
6. 승인 전에는 테스트 파일을 작성하지 마라.
7. 승인된 테스트 slice는 `tasks/test.md`에 기록하라.
8. 승인 후 논리 조각 단위로 테스트를 작성하고, 각 조각마다 가능한 범위 제한 검증을 실행하라.
9. 실패 시 `diagnose` 스킬의 재현 -> 가설 -> 계측 -> 수정 절차를 따른다.
10. 각 조각 완료 후 `tasks/test.md`에 실행 결과와 남은 공백을 기록하라.
   - 또한 파일 최상단의 `Handoff Summary`를 최신 상태로 갱신하라. summary에는 `Track`, `Test scope`, `Tests added/changed`, `Validation`, `Failures/blocked`, `Remaining gaps`, `Next phase`만 짧게 남긴다.
11. Wiki Update Check를 수행하라.
   - Linear issue의 Test 상태 또는 코멘트를 갱신해야 하는지 확인하라.
   - 테스트가 완료되면 Linear issue를 `In Progress + phase:review`로 넘긴다. Linear 도구를 사용할 수 없으면 최종 응답에 필요한 상태 업데이트를 명시한다.
   - `../mate-docs/docs/architecture/agent-eval-checks.md`의 Finish Gate를 확인하라.
   - 반복될 테스트 전략, flaky 회피 원칙, backend ingestion 계약 검증 방식이 생겼다면 `../mate-docs/docs/lessons` 또는 architecture 문서에 남겨라.
   - 단순 테스트 실행 로그는 기록하지 마라.
12. 다음 조각 진행 여부를 유저에게 확인하라.
