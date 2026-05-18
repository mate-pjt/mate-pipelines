---
description: Airflow pipeline feature design and approval workflow
---

# Title: 파이프라인 설계

# Description: Airflow DAG, 데이터 수집, 변환, 백엔드 연동 작업 전 설계안을 작성하고 승인을 받는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. `airflow-dag-designer` 스킬을 활성화하여 유저를 인터뷰하라.
   - 한 번에 하나씩 질문하라.
   - 데이터 출처, 실행 주기, 백필, 재시도, 중복 처리, 저장 위치, 백엔드 API 계약을 반드시 점검하라.
   - 질문과 함께 Codex의 추천안을 제시하라.
   - 유저와 도메인/데이터 흐름 이해가 같아질 때까지 인터뷰를 계속하라.
3. 인터뷰가 끝나면 아래 형식의 설계안을 `implementation_plan.md`로 작성하라.
   - 목적과 비목표
   - 전체 데이터 흐름도
   - DAG 목록과 Task 목록
   - Task별 입력/출력/저장 위치
   - 백엔드 내부 API 계약
   - Airflow Variables/Connections/환경 변수
   - 재시도, 백필, 중복 처리, 장애 복구 전략
   - 로컬 실행 방법
   - 테스트 계획
   - 운영 전환 시 고려사항
4. 설계안을 유저에게 보여줘라.
5. "Go", "좋아", "승인" 등의 명시적 사인이 올 때까지 DAG나 Python 코드를 작성하지 마라.
6. 승인을 받으면 `.agents/bin/workflow approve plan`을 실행하라고 안내하거나 직접 기록한 뒤, "설계가 승인되었습니다. `/implement` 워크플로우로 구현을 시작할 수 있습니다." 라고 안내하라.
7. 절대 이 워크플로우 안에서 기능 구현으로 넘어가지 마라.
