---
description: Independent Airflow PR-slice test workflow
---

# 파이프라인 테스트

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. Linear child, plan, DAG·Python diff, existing tests, Backend 계약을 독립적으로 읽고 `In Progress`를 유지한다.
3. `pipeline-test-planner`로 `done_when`과 `risk_checks`에 기반한 PR-slice test matrix를 제안한다.
   - DAG import와 dependency shape
   - 순수 task logic과 client contract
   - pagination, empty/malformed payload, timeout, rate limit
   - retry, idempotency, duplicate delivery, partial success
   - secret logging, 데이터 보존, 조용한 실패
4. P0/P1 위험에 반례, 경계, 오류 시나리오를 연결하고 matrix label과 focused unittest command를 제시한다.
5. 사용자 승인 후 `.agents/bin/workflow approve matrix <label>`과 `guard edit <label>`을 실행한다.
6. `airflow-task-implementer`의 실제 Task·client 경계를 기준으로 승인된 논리 그룹별 테스트를 작성하고 해당 unittest module 또는 DAG test를 실행한다.
7. 실패는 `diagnose`로 production 결함, 테스트 결함, 계약 불명확, 환경 문제를 분류한다.
8. Matrix 결과, production finding, 위험별 evidence, inspect full QC command, 남은 공백을 보고한다.
9. Wiki Update Check를 수행하고 Linear는 `In Progress`를 유지한다.
