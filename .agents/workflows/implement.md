---
description: Approved Airflow PR slice implementation
---

# 파이프라인 구현

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. Linear child, issue-specific plan, branch, user changes, diff를 공통 preflight로 맞춘다.
3. Approved·ready plan과 child 필수 필드를 확인하고 Linear를 `In Progress`로 맞춘다.
4. PR slice를 behavior 또는 책임 하나를 완성하는 coding step으로 나누고 focused command를 연결한다.
5. 전체 구현 전략, 예상 파일, 대안, 운영 위험, validation을 사용자에게 보여주고 코드 적용 주체를 확인한다.
6. 에이전트 적용 승인 후 `.agents/bin/workflow approve slice <label>`과 `guard edit <label>`을 실행한다.
7. Coding step마다 다음을 수행한다.
   - DAG·Task·client·helper 책임과 existing pattern을 확인한다.
   - 현재 step의 allowed file을 편집한다.
   - retry, idempotency, pagination, timeout, rate limit, partial success, XCom, Pool, secret logging을 점검한다.
   - diff stat, name-only, path-scoped diff를 승인 전략과 대조한다.
   - 관련 unittest module 또는 DAG import test를 focused command로 실행한다.
   - 실패는 재현 → 가설 → 계측 → 최소 수정 → 재검증으로 처리한다.
8. 완료 시 `done_when`, `non_goals`, `allowed_files`, `risk_checks`와 실제 diff를 대조한다.
9. 변경, focused validation, Backend 계약 영향, 남은 위험, test workflow 인계를 보고한다.
10. Wiki Update Check를 수행하고 Linear는 `In Progress`를 유지한다.
