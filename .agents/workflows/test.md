---
description: Airflow pipeline test design and implementation workflow
---

# Title: 파이프라인 테스트

# Description: DAG, task 함수, 외부 API 어댑터, 백엔드 연동 경계를 테스트하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. `pipeline-test-planner` 스킬을 활성화하여 테스트 매트릭스를 먼저 작성하라.
3. 테스트 매트릭스에는 최소한 아래 항목을 포함하라.
   - DAG import/load 테스트
   - DAG dependency shape 테스트
   - 순수 Python task 로직 단위 테스트
   - 나라장터 API 클라이언트 테스트
   - 백엔드 ingestion API 클라이언트 테스트
   - 재시도/중복 처리/멱등성 테스트
   - 실패 payload와 malformed payload 테스트
4. 테스트 매트릭스를 유저에게 보여주고 승인을 받아라.
5. 승인 전에는 테스트 파일을 작성하지 마라.
6. 승인 후 논리 조각 단위로 테스트를 작성하고, 각 조각마다 가능한 focused check를 실행하라.
7. 실패 시 `diagnose` 스킬의 재현 -> 가설 -> 계측 -> 수정 절차를 따른다.
8. 각 조각 완료 후 다음 조각 진행 여부를 유저에게 확인하라.
