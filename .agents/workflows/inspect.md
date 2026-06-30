---
description: Final Airflow pipeline quality gate and commit proposal workflow
---

# Title: 품질 검사 및 커밋 준비

# Description: 커밋 전 최종 QC를 수행하고 사용자 승인 후 commit/push/PR 준비를 담당하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. **Upstream context preflight (필수)**:
   - 최종 점검 전에 아래 문서를 반드시 읽어라.
     - Linear issue/project track
     - `../mate-docs/llms.md`
     - `implementation_plan.md`
     - `tasks/implement.md`
     - `tasks/test.md`
     - `tasks/review.md`
     - `tasks/inspect.md`
   - 사용자가 Linear issue를 직접 지정하지 않았다면 `현재 브랜치 MAT key` -> `current-focus + repo:mate-pipelines` -> `git diff와 같은 active_track의 repo:mate-pipelines issue` 순서로 QC 대상 후보를 식별하라.
   - PR을 만들 때는 완료되는 child issue만 `Fixes MAT-xx`로 연결하고, parent issue는 `Refs MAT-yy`로만 연결하라.
   - parent issue 완료 여부는 자동 판단하지 말고, 모든 child 완료와 Done Criteria를 확인한 뒤 유저 승인으로 처리하라.
   - Linear issue의 Implement/Test/Review/Inspect 상태와 task 문서 상태가 맞는지 확인하라.
   - Linear issue와 task 문서가 충돌하면 QC를 시작하지 말고 context mismatch로 보고하라.
   - 구현 완료 상태, 테스트 완료 상태, 리뷰 finding의 미해결 여부를 확인하라.
   - `implementation_plan.md`의 `active_track`과 모든 task 문서의 `track`이 같은지 확인하라.
   - track이 하나라도 다르면 오래된 작업 문서가 섞인 상태이므로 QC를 시작하지 말고 해당 workflow에서 lifecycle preflight를 먼저 수행하도록 보고하라.
   - 미해결 P0/P1 리뷰 finding이나 실행되지 않은 필수 테스트가 있으면 QC gate 전에 멈추고 유저에게 보고하라.
3. `git status`로 변경 범위를 확인하라.
4. 가능한 QC gate를 실행하라.
   - Python 포맷/린트 도구가 설정되어 있으면 실행
   - `pytest`가 설정되어 있으면 실행
   - Airflow가 로컬에 설치되어 있으면 DAG import/list check 실행
   - Docker Compose가 준비되어 있으면 Airflow container 기준 DAG load check 실행
5. 실패하면 멈추고 `diagnose` 스킬 절차로 원인을 분석하라.
6. 성공하면 변경 요약과 conventional commit 메시지를 제안하라.
   - PR을 생성하는 경우 제목에는 Linear issue key를 포함하고, 본문에는 완료되는 child issue를 `Fixes MAT-xx`로, 관련 parent issue를 `Refs MAT-yy`로 연결하라.
7. 최종 QC 결과, 변경 요약, 남은 위험, 커밋 메시지 제안은 final response로 보고하라.
8. 사용자 승인 전에는 `git add`, `git commit`, `git push`, PR 생성을 실행하지 않는다.
9. 사용자 승인 후에만 commit/push/PR 생성과 Linear issue PR 링크 업데이트를 수행한다.
10. inspect workflow는 코드와 작업 문서를 수정하지 않는다.
11. `tasks/inspect.md`는 실행 로그를 누적하는 파일이 아니라, 커밋 전 점검 기준과 현재 점검 대기 항목을 확인하는 preflight 문서로만 사용한다.
12. inspect는 track rollover를 수행하지 않는다. task 문서의 초기화는 implement/test/review workflow가 각자 담당한다.
13. Wiki Update Check를 검증하라. 필요한 Linear 상태 업데이트 또는 `../mate-docs/docs` 업데이트가 누락됐으면 파일을 직접 수정하지 말고 final response에 누락 항목으로 보고한다.
