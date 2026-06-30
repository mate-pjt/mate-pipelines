---
description: Airflow pipeline test design and implementation workflow
---

# Title: 파이프라인 테스트

# Description: DAG, task 함수, 외부 API 어댑터, 백엔드 연동 경계를 테스트하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. **Upstream context preflight (필수)**:
   - 테스트 계획을 세우기 전에 아래 문서를 반드시 읽어라.
     - Linear issue/project track
     - `../mate-docs/llms.md`
     - `implementation_plan.md`
     - `tasks/implement.md`
     - `tasks/test.md`
   - 사용자가 Linear issue를 직접 지정하지 않았다면 `현재 브랜치 MAT key` -> `current-focus + repo:mate-pipelines` -> `git diff와 같은 active_track의 repo:mate-pipelines issue` 순서로 테스트 대상 후보를 식별하라.
   - 후보 issue는 테스트 범위의 출발점일 뿐이다. 실제 테스트 시나리오는 DAG/Python 코드, backend 계약, 기존 테스트, git diff를 독립적으로 분석해서 정하라.
   - 후보가 여러 개면 어떤 변경 파일이 어떤 issue와 연결되는지 보고하고, 테스트 매트릭스 전에 대상 issue 확인을 받아라.
   - Linear issue에서 테스트가 필요한 slice를 확인하되, 테스트 시나리오는 반드시 실제 DAG/Python 코드와 git diff를 직접 분석해서 도출하라.
   - Linear issue, `tasks/implement.md`, `tasks/test.md`, 실제 git diff가 서로 다른 진행 상태를 말하면 테스트 매트릭스 전에 context mismatch로 보고하라.
   - `tasks/implement.md`에서 `Status: Done`, `Implemented`, 또는 방금 완료된 slice를 찾고, 해당 slice의 `Changed files`, `DAG/behavior changed`, `Backend contract impact`, `Acceptance criteria result`, `Validation run`은 범위 확인과 문맥 정합성 검사용으로만 사용하라.
   - 구현자가 남긴 완료 기록을 테스트 설계의 정답으로 간주하지 마라.
   - `git status`와 `git diff --name-only`로 실제 변경 파일을 확인하고, 구현 작업표의 `Changed files`와 불일치하면 먼저 불일치 내용을 유저에게 보고하라.
   - 변경된 DAG/Python 코드, 기존 테스트, backend 계약, 운영 실패 가능성을 독립적으로 분석해서 테스트 매트릭스를 작성하라.
   - 구현 완료 기록이 없거나 불충분하면 테스트를 추측해서 작성하지 말고, 필요한 보완 정보를 먼저 요청하라.
   - 테스트 매트릭스에는 어떤 implementation slice를 검증하는지 명시하라.
   - `implementation_plan.md`의 `active_track`, `tasks/implement.md`의 `track`, `tasks/test.md`의 `track`을 비교하라.
   - plan과 implement track이 다르면 구현 완료 기록이 준비되지 않은 것이므로 중단하라.
   - test track만 다르고 이전 test track이 커밋·검증 완료됐다면 `tasks/test.md`만 현재 track의 빈 작업표로 교체하라.
   - 이전 test track에 미완료 테스트가 있거나 uncommitted 변경이 있으면 삭제하지 말고 blocker를 보고하라.
   - 같은 track이면 완료된 테스트 slice도 유지하고 archive 파일은 만들지 마라.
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
11. Wiki Update Check를 수행하라.
   - Linear issue의 Test 상태 또는 코멘트를 갱신해야 하는지 확인하라.
   - 반복될 테스트 전략, flaky 회피 원칙, backend ingestion 계약 검증 방식이 생겼다면 `../mate-docs/docs/lessons` 또는 architecture 문서에 남겨라.
   - 단순 테스트 실행 로그는 기록하지 마라.
12. 다음 조각 진행 여부를 유저에게 확인하라.
