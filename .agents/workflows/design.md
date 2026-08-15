---
description: Merge-safe Airflow PR slice design and approval
---

# 파이프라인 설계

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. 사용자와 데이터 출처, schedule, window, pagination, retry, backfill, idempotency, 저장 경계, Backend API 계약, 운영 복구를 합의한다.
3. 큰 capability는 parent, repository별 전달 단위는 child PR slice로 구성한다.
4. 각 child가 단독 merge, DAG import, test, review, rollback 가능한지 확인한다.
5. Child issue에 `done_when`, `non_goals`, `allowed_files`, `risk_checks`, `validation_commands`, dependency를 기록한다.
6. 선택한 child worktree에 issue-specific `implementation_plan.md`를 작성한다.
   - metadata: `status`, `readiness`, `active_track`, `linear_issue`, `repository`, `parent_issue`
   - 데이터 흐름과 DAG·Task 책임
   - 외부·Backend 계약
   - schedule, retry, backfill, idempotency, partial success
   - configuration, secret, logging, resource limits
   - PR slice 내부 coding steps
   - focused validation, test matrix 후보, inspect full QC
7. 사용자 승인 후 plan을 `status: approved`, `readiness: ready`로 갱신하고 `.agents/bin/workflow approve plan`을 기록한다.
8. Linear child와 dependency를 실행 가능 상태로 맞추고 Wiki Update Check를 수행한다.
9. 설계 결과와 implement workflow 시작 정보를 전달한다.
