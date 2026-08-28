---
description: Merge-safe Airflow PR slice design and approval
---

# 파이프라인 설계

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. `airflow-dag-designer`로 기존 DAG와 운영 구조를 확인하고, 사용자와 데이터 출처, schedule, window, pagination, retry, backfill, idempotency, 저장 경계, Backend API 계약, 운영 복구를 합의한다.
3. `pipeline-conventions-check`로 DAG·Task·client·Backend 책임과 secret·logging·resource 경계를 검산한다.
4. 설계가 승인되면 `to-issues`로 큰 capability는 parent, repository별 전달 단위는 child PR slice로 구성한다.
5. 각 child가 단독 merge, DAG import, test, review, rollback 가능한지 확인한다.
6. Child issue에 `goal`, `done_when`, `non_goals`, `allowed_files`, `risk_checks`, `validation_commands`, dependency를 기록한다. 실제 Linear issue를 읽어 이 계약을 표로 보여주고 사용자 확인을 받으며, 계획서에 같은 필드를 범위 원천처럼 중복 저장하지 않는다.
7. 선택한 child branch에 issue-specific `implementation_plan.md`를 작성한다. Worktree는 다른 미병합 child를 실제로 병렬 실행할 때만 만든다.
   - metadata: `status`, `readiness`, `active_track`, `linear_issue`, `repository`, `parent_issue`
   - 데이터 흐름과 DAG·Task 책임
   - 외부·Backend 계약
   - schedule, retry, backfill, idempotency, partial success
   - configuration, secret, logging, resource limits
   - PR slice 내부 coding steps
   - focused implementation validation, inspect full QC
8. 사용자 승인 후 plan을 `status: approved`, `readiness: ready`로 갱신하고 `.agents/bin/workflow approve plan`을 기록한다.
9. 장기 문서 영향 후보가 보이면 결론을 내리지 않고 Inspect 인계에 한 줄로 남긴 뒤 Linear child와 dependency를 실행 가능 상태로 맞춘다.
10. 설계 결과와 implement workflow 시작 정보를 전달한다.
