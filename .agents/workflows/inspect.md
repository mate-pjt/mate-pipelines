---
description: Final Airflow pipeline quality gate and commit proposal workflow
---

# Title: 품질 검사 및 커밋 준비

# Description: 커밋 전 최종 QC를 수행하고 커밋 메시지를 제안하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. `git status`로 변경 범위를 확인하라.
3. 가능한 QC gate를 실행하라.
   - Python 포맷/린트 도구가 설정되어 있으면 실행
   - `pytest`가 설정되어 있으면 실행
   - Airflow가 로컬에 설치되어 있으면 DAG import/list check 실행
   - Docker Compose가 준비되어 있으면 Airflow container 기준 DAG load check 실행
4. 실패하면 멈추고 `diagnose` 스킬 절차로 원인을 분석하라.
5. 성공하면 변경 요약과 conventional commit 메시지를 제안하라.
6. 유저가 명시적으로 승인하기 전에는 commit/push를 실행하지 마라.
