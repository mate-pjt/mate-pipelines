---
description: Approved Airflow PR slice implementation
---

# 파이프라인 구현

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. Linear child, issue-specific plan, branch, user changes, diff를 공통 preflight로 맞춘다.
3. Approved·ready plan과 child 필수 필드를 확인하고 Linear를 `In Progress`로 맞춘다.
4. `airflow-task-implementer`로 PR slice를 behavior 또는 책임 하나를 완성하는 coding step으로 나누고 focused command를 연결한다. 동작·책임·계약·승인 파일 범위가 바뀔 때만 새 step으로 나누며, 같은 step의 오타·import·기계적 정리는 다시 승인받지 않는다.
5. 전체 coding step 목록과 전체 구현 전략, 예상 파일, 대안, 운영 위험, validation을 사용자에게 보여주고 코드 적용 주체를 확인한다.
6. 전체 구현 전략 승인을 받으면 `.agents/bin/workflow approve strategy <label>`을 실행한다. 이 승인은 coding step별 편집 승인을 대신하지 않는다.
7. Coding step마다 다음을 수행한다.
   - 편집 전에 이번 step의 결과, 예상 파일, 핵심 구현 방식과 운영 불변식, 위험, focused validation을 4~6개 항목으로 보여주고 사용자 피드백을 기다린다.
   - 명시적 승인을 받은 현재 step에만 `.agents/bin/workflow approve step <step-label>`과 `guard edit <step-label>`을 실행한다.
   - DAG·Task·client·helper 책임과 existing pattern을 확인한다.
   - 현재 step의 allowed file을 편집한다.
   - `pipeline-conventions-check`로 retry, idempotency, pagination, timeout, rate limit, partial success, XCom, Pool, secret logging을 점검한다.
   - 변경된 production 모듈 전체를 읽고 함수들을 독립적인 변경 이유와 소유권별로 묶는다. DAG orchestration, task policy, transport, parsing, state transition이 섞이면 줄 수와 관계없이 책임 경계를 다시 나눈다.
   - 새로 만들거나 의미를 바꾼 모든 production 함수를 검토하고 `.agents/rules/07_code_comments.md`에 따라 역할 중심의 한국어 docstring·이유 주석을 보완한다.
   - diff stat, name-only, path-scoped diff를 승인 전략과 대조한다.
   - 관련 unittest module 또는 DAG import test를 focused command로 실행한다.
   - 실패는 `diagnose`로 재현 → 가설 → 계측 → 최소 수정 → 재검증으로 처리한다.
   - 통과하면 `.agents/bin/workflow complete step <step-label>`로 편집 승인을 만료시키고, 구현 결과, 실제 diff 범위, validation 결과, 계획과의 차이를 간단히 보고한다.
   - 다음 step이 있으면 그 step의 상세 전략을 새로 보여주고 다시 사용자 피드백을 기다린다. 이전 step 승인으로 계속 편집하지 않는다.
8. 완료 시 `implementation-self-audit`를 실행한다.
   - Linear child와 승인 계획을 실제 DAG graph와 최종 diff에 다시 대조한다.
   - 필수 audit 각 항목을 `PASS`, `FAIL`, `N/A + 이유`와 구체적인 파일·검증 근거로 작성한다.
   - `FAIL`이 하나라도 있으면 coding loop로 돌아가 수정·focused validation·전체 self-audit을 다시 수행한다.
   - 미해결 `FAIL` 상태에서는 구현 완료나 test workflow 인계를 보고하지 않는다.
   - 테스트 파일, 테스트 시나리오, 테스트 matrix는 제안하지 않는다.
   - 변경된 production 함수의 주석 적용 또는 자명함에 따른 생략 근거를 audit에 포함한다.
9. `done_when`, `non_goals`, `allowed_files`, `risk_checks`와 self-audit 결과가 모두 닫힌 뒤 변경, focused validation, Backend 계약 영향, 남은 위험을 보고한다.
10. 장기 문서 영향 후보가 보이면 결론을 내리지 않고 Inspect 인계에 한 줄로 남기며 Linear는 `In Progress`를 유지한다.
