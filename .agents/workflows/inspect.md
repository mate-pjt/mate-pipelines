---
description: Pre-PR Airflow full QC and PR preparation
---

# 품질 검사와 PR 준비

1. `.agents/bin/refresh-rules`와 `.agents/bin/workflow check`를 실행한다.
2. Linear child, approved plan, actual diff, test matrix, review finding 처리표를 확인하고 `In Progress`를 유지한다.
3. `done_when`, `allowed_files`, `risk_checks`, rollback, Wiki Update Check를 최종 대조한다.
4. Airflow가 준비된 clean metadata DB에서 repository full QC를 실행한다.

```bash
airflow db migrate
PYTHONPATH=plugins python -m unittest discover -s tests -p 'test_*.py'
```

5. 실패는 `diagnose` 절차로 분류하고 해결 후보와 gate 상태를 보고한다.
6. 통과하면 공통 PR template으로 문제, PR slice, 결정, 위험, finding 처리, validation evidence, execution signals, rollback, Linear links를 준비한다.
7. Conventional Commit 메시지와 PR 제목을 제안하고 사용자에게 commit·push·PR 승인을 요청한다.
8. `.agents/bin/workflow approve commit <label>`과 `guard commit <label>`을 실행한 뒤 선택된 파일만 stage하고 commit·push·PR을 수행한다.
9. PR 생성 시 Linear를 `In Review`로 바꾼다.
10. Clean CI와 사용자 final diff 확인 완료 시 `Ready to Merge`, merge 확인 시 `Done`으로 바꾼다.
