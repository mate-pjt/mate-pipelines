---
description: Independent multi-perspective Airflow diff review
---

# 파이프라인 리뷰

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. Review 입력을 Linear child 계약과 risk checks, actual diff·관련 code, test evidence, configuration·Backend contract로 구성하고 이 증거에서 독립 결론을 만든다. Linear는 `In Progress`를 유지한다.
3. 아래 관점을 순서대로 검토한다.
   1. Python·Airflow: import behavior, SDK contract, schedule, dynamic mapping, trigger rule
   2. Orchestration·인프라·책임: DAG/Task/client 경계, retry, resource, Pool, XCom, performance
   3. 데이터·도메인·보안: 원문 보존, pagination, idempotency, secret, 개인정보, Backend contract
   4. 검증 무결성: test oracle, fixture, mock, assertion, 위험 분기, 조용한 실패
4. Finding은 severity, path:line, 영향, 근거, 추천 수정으로 작성한다.
5. 최종 검증에서 중복 finding과 추측을 정리하고 `done_when`, `non_goals`, `risk_checks`별 결론을 요약한다.
6. 작성자는 finding을 반영 또는 거절로 분류하고 근거를 PR decision document에 남긴다.
7. 수정 승인 후 `.agents/bin/workflow approve review-fixes <label>`과 `guard edit <label>`을 실행한다.
8. 수정된 unittest module과 해당 review 관점을 갱신한다.
9. P0/P1 상태, finding 처리표, residual risk, inspect 인계를 보고하고 Wiki Update Check를 수행한다.
