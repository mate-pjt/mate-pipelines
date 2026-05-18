---
description: Airflow pipeline code review workflow
---

# Title: 파이프라인 리뷰

# Description: 변경된 DAG/Python/설정 파일을 운영 안정성, 데이터 품질, 보안, 테스트 관점에서 리뷰하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. `git status`와 `git diff`로 변경 파일 목록을 먼저 파악하라.
3. 리뷰는 아래 순서로 수행하라.
   - DAG import 시점에 부작용이 없는가
   - Task가 재시도 가능하고 멱등한가
   - 원본 payload 보존과 backend ingestion 계약이 깨지지 않는가
   - Secrets가 코드/로그/git에 노출되지 않는가
   - 날짜 범위, pagination, rate limit, timeout, retry가 안전한가
   - Backfill 시 중복/누락 위험이 없는가
   - 테스트가 DAG loader와 핵심 task 로직을 커버하는가
4. Findings를 심각도 순서로 제시하라.
5. 수정이 필요하면 수정안을 먼저 제안하고, 유저 승인 전에는 review-driven edit을 하지 마라.
6. 수정 승인을 받으면 `.agents/bin/workflow approve review-fixes`를 기록한 뒤 최소 파일 범위로 수정하라.
7. 수정 후 필요한 focused check를 실행하고 결과를 보고하라.
