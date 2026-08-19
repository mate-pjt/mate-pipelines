# MAT-118 Pipelines 구현 self-audit와 Inspect 개발자 인수 요약

status: approved
readiness: ready
active_track: MAT-118-inspect-developer-handoff
linear_issue: MAT-118
repository: mate-pipelines
parent_issue: MAT-99
workflow: implement
phase: approved
baseline: origin/main@81aaff9
dependency: MAT-117

## 1. 목적

기존 로컬에 준비돼 있던 Pipeline 하네스 품질 변경과 최종 Inspect 인수 요약을 하나의 하네스 PR로 전달한다.

- Implement는 승인 계약과 실제 DAG graph·최종 diff를 근거로 implementation self-audit을 완료한다.
- 새로 만들거나 의미를 바꾼 production 함수는 역할 중심의 한국어 docstring 또는 이유 주석 필요 여부를 검토한다.
- Design·Implement·Test·Review·Inspect는 저장소에 이미 존재하는 관련 skill을 명시적으로 사용한다.
- Inspect는 사용자가 전체 DAG와 Python 코드를 다시 읽지 않아도 핵심 운영 규칙과 실행 흐름을 5분 안에 이해할 수 있는 개발자 인수 요약을 제공한다.

## 2. Implement self-audit 계약

- `implementation-self-audit`는 production 구현과 focused validation 뒤, Test 인계 전에 실행한다.
- 승인 계약, scope, DAG graph, 책임, 데이터 경계, 실패·복구, capacity, configuration·security, 함수 문서화, 유지보수성, validation integrity와 residual risk를 검산한다.
- 모든 항목은 `PASS`, `FAIL`, `N/A + 이유`와 실제 파일·검증 근거를 가진다.
- `FAIL`이 하나라도 있으면 coding loop로 돌아가고 Test에 인계하지 않는다.
- self-audit은 테스트 파일·시나리오·matrix를 미리 정하지 않아 독립 Test 판단을 보존한다.

## 3. 함수 주석 계약

- DAG factory, TaskFlow task, sensor, branch, client public 함수와 reusable module 경계에는 역할 중심의 한국어 docstring을 둔다.
- retry, idempotency, pagination, trigger rule, skip propagation, dynamic mapping, XCom, Pool, timeout과 외부 API 계약이 비직관적이면 private 함수에도 이유를 남긴다.
- 함수 본문을 번역하는 주석은 작성하지 않는다.
- 자명한 getter·한 줄 위임은 생략할 수 있고 self-audit에 근거를 남긴다.

## 4. Inspect 인수 요약 계약

Inspect는 PR 본문과 별도로 다음 네 항목을 사용자에게 한 번 제공한다.

1. 핵심 비즈니스·도메인 규칙 또는 운영 계약
2. 실제 동작 흐름
3. 꼭 볼 코드 1~5곳
4. 검증 결과와 남은 위험

- 정상 흐름은 입력·schedule, DAG·task 판단, 외부 API·Backend 전달, 완료 상태 순서로 연결한다.
- retry·partial failure 경로는 이해에 필요한 한 갈래만 덧붙인다.
- 코드 위치는 변경 규모에 따라 실행 순서의 1~5개 `path:line`을 선택하고 각 위치가 답하는 질문을 적는다.
- 최종 diff, test evidence와 review finding 처리 결과에 추적 가능한 내용만 사용한다.
- 전체 파일 목록, 테스트 로그와 workflow 진행 기록은 넣지 않고 한 화면으로 제한한다.

## 5. 변경 범위

### 포함

- `AGENTS.md`
- `.agents/bin/refresh-rules`
- `.agents/bin/workflow`
- `.agents/bin/workflow-self-test`
- `.agents/rules/07_code_comments.md`
- `.agents/skills/implementation-self-audit/SKILL.md`
- `.agents/workflows/design.md`
- `.agents/workflows/implement.md`
- `.agents/workflows/test.md`
- `.agents/workflows/review.md`
- `.agents/workflows/inspect.md`
- `implementation_plan.md`

### 제외

- `dags/**`, `plugins/**`, `tests/**`
- PR template
- Pipeline 제품 CI와 Harness CI
- Admin·Backend·Frontend 저장소

## 6. CI 계약

기존 Pipeline 제품 CI는 제품 경로에만 실행되고 Harness CI는 `.agents/**`, `AGENTS.md`, PR template과 workflow 변경에 실행된다.

이번 PR은 하네스와 계획만 변경하므로 Harness CI만 실행한다. 이미 올바른 path filter가 있으므로 GitHub workflow는 수정하지 않는다.

## 7. 위험과 검산

- self-audit이 독립 Test·Review를 대체하지 않는다.
- skill 이름만 추가하고 실제 workflow 출력이나 파일 존재 검증을 빼먹지 않는다.
- 주석 규칙이 자명한 함수에 코드 번역식 주석을 강제하지 않는다.
- Inspect가 Airflow 운영 규칙을 일반적인 파일 목록으로 희석하지 않는다.
- 최종 diff에 제품 경로가 없어야 한다.

## 8. Validation

~~~bash
bash .agents/bin/workflow-self-test
bash -n .agents/bin/refresh-rules .agents/bin/workflow .agents/bin/workflow-self-test
git diff --check
git diff --name-only
~~~

완료 조건:

- 모든 validation 통과
- 최종 diff에 제품 경로 없음
- GitHub에서는 Harness CI만 trigger

## 9. Rollback

workflow·rule·skill·self-test 변경을 같은 PR revert로 제거할 수 있다. Pipeline 제품 코드와 운영 데이터에는 영향이 없다.
