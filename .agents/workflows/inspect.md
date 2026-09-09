---
description: Pre-PR Airflow full QC and PR preparation
---

# 품질 검사와 PR 준비

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. 실제 Linear child의 `goal`, `done_when`, `non_goals`, `allowed_files`, `risk_checks`, `validation_commands`와 approved plan, test matrix, review finding 처리표를 확인하고 `In Progress`를 유지한다.
3. `git diff --name-only`의 실제 변경 경로를 Linear `allowed_files`와 대조한다. 범위 밖 파일이 있으면 `scope_violation`으로 실패시키고, 없으면 `scope_violation: 0`을 기록한다.
4. `pipeline-conventions-check`로 운영 configuration과 rollback을 최종 대조한다.
5. 최종 diff로 Wiki Update Check를 한 번 수행한다.
   - `../mate-docs/llms.md` → `../mate-docs/docs/engineering/documentation.md` → 관련 기존 문서 1~2개 순서로 읽고, 전체 문서를 순회하지 않는다.
   - 중앙 가이드의 판정식과 세 가지 증명 질문을 적용하며 기본 판정은 `NOT_REQUIRED`다.
   - 가이드의 `UPDATE_REQUIRED` 또는 `NOT_REQUIRED` 근거 형식으로 결과를 남긴다. 현재 issue·PR 상태, 구현 순서·담당자와 일회성 validation evidence는 장기 문서에 넣지 않는다.
6. Airflow가 준비된 clean metadata DB에서 repository full QC를 실행해 `test_pass`를 기록한다.

```bash
airflow db migrate
PYTHONPATH=components:plugins python -m unittest discover -s tests -p 'test_*.py'
```

7. final QC가 통과하고 Wiki Update Check가 `UPDATE_REQUIRED`이면 `../mate-docs/llms.md`에서 고른 기존 문서를 바로 갱신한다. 기존 문서로 답할 수 없을 때만 새 문서를 만들고, 편집 직전 `guard edit <mate-docs-path...>`를 실행한다. 별도 Docs Linear issue를 만들거나 Pipeline PR에 문서를 섞지 않고, 현재 issue를 근거로 `mate-docs`의 별도 commit과 PR로 전달한다. `mate-docs`가 다른 작업으로 변경 중이면 덮어쓰지 않고 갱신만 보류한다.
8. 실패는 `diagnose` 절차로 분류하고 해결 후보와 gate 상태를 보고한다.
9. 통과하면 공통 PR template으로 문제, PR slice, 결정, 위험, finding 처리, validation evidence, execution signals, rollback, Linear links와 Wiki Update Check 결과를 준비한다.
10. PR 본문과 별도로 사용자에게 최종 diff 기준의 `개발자 인수 요약`을 제공한다.
   - `핵심 비즈니스·도메인 규칙`: 기능 결과를 한 줄로 먼저 말하고, 중요한 판단과 불변식 2~4개를 Airflow 운영·도메인 의미부터 설명한다. 정확한 code identifier는 뒤에 함께 쓴다. 해당 규칙이 없는 harness·infrastructure 변경은 핵심 운영 계약으로 대체한다.
   - `실제 동작 흐름`: 정상 경로를 4~7단계로 연결한다. 각 단계는 실제 schedule·입력·이전 task 상태, 그 값으로 수행한 분기·page 생성·Backend 요청·완료 판정, 다음 task에 넘긴 결과를 설명한다. `DAG → Task → Client` 같은 구성요소 이름만 나열하지 않으며, 이해에 필요한 중요한 실패·재시도 경로만 한 갈래 덧붙인다.
   - `꼭 볼 코드`: 변경 규모에 따라 실행 흐름 순서대로 1~5개의 `path:line`을 고른다. 각 링크 뒤에 해당 코드가 받는 값·상태, 핵심 분기·pagination·retry·idempotency·완료 판정, 보존하는 운영 불변식 또는 만드는 결과를 1~3문장으로 설명한다. 각 위치가 어떤 질문에 답하는지 설명하되, 파일 역할이나 "어떤 질문에 답하는지"만 적고 끝내지 않는다. orchestration, retry·idempotency와 상태 전이를 우선하며, 계약의 핵심이 아닌 기계적 상수·연결 코드는 제외한다.
   - 코드 식별자와 `dynamic mapping`, `trigger rule`, `XCom`, `sensor` 같은 Airflow 내부 용어는 설명의 주어로만 사용하지 않는다. 필요하면 실제 운영·도메인 뜻을 먼저 풀어 쓰고 정확한 identifier를 뒤에 덧붙인다.
   - `검증 결과와 남은 위험`: 핵심 규칙이 어떤 test·review evidence로 확인됐는지 연결하고, 아직 보장하지 못한 실제 운영 제약만 남긴다.
   - 승인 계약, 최종 diff, test evidence, review finding 처리 결과에 추적 가능한 내용만 사용한다.
   - 기본 분량은 5분 안에 읽을 수 있는 한 화면으로 제한하고, 전체 파일 목록·테스트 로그·workflow 진행 기록은 넣지 않는다.
11. Conventional Commit 메시지와 PR 제목을 제안하고 사용자에게 commit·push·PR 승인을 요청한다.
12. `.agents/bin/workflow approve commit <label>`과 `guard commit <label>`을 실행한 뒤 선택된 파일만 stage하고 commit·push·PR을 수행한다.
13. PR 생성 시 Linear를 `In Review`로 바꾼다.
14. Clean CI와 사용자 final diff 확인 완료 시 `Ready to Merge`, merge 확인 시 `Done`으로 바꾼다.
