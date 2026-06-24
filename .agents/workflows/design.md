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
4. 설계안의 작업 범위를 식별하는 짧고 안정적인 `active_track` 값을 정하라.
   - 기존 파이프라인의 후속 설계라면 기존 `active_track`을 유지한다.
   - 독립된 새 파이프라인/목표라면 새 `active_track`을 사용한다.
   - design workflow는 task 문서를 지우지 않는다. 새 track의 task 문서 초기화는 각 downstream workflow가 시작할 때 자기 문서에 대해서만 수행한다.
5. `active_track` 메타데이터를 포함한 설계안을 유저에게 보여줘라.
6. "Go", "좋아", "승인" 등의 명시적 사인이 올 때까지 DAG나 Python 코드를 작성하지 마라.
7. 승인을 받으면 Wiki Update Check를 수행하라.
   - 새 track이면 `../mate-docs/workboard/{active_track}.md` 생성 또는 갱신이 필요한지 판단하라.
   - 새 track이 현재 진행 작업이면 `../mate-docs/llms.md`의 `현재 작업판` 섹션에 해당 workboard 링크를 추가하거나 교체하라.
   - 완료된 track은 `workboard/` 파일을 남기더라도 `llms.md`의 `현재 작업판` 메인 목록에서는 제거하라.
   - 장기 파이프라인/백엔드 계약 결정이면 `../mate-docs/docs/decisions` 또는 관련 domain/architecture 문서를 갱신하라.
   - 같은 혼동이 반복될 수 있는 내용이면 `../mate-docs/docs/lessons`에 남겨라.
   - 단순 설계 진행 로그는 남기지 마라.
8. 승인을 받으면 `.agents/bin/workflow approve plan`을 실행하라고 안내하거나 직접 기록한 뒤, "설계가 승인되었습니다. `/implement` 워크플로우로 구현을 시작할 수 있습니다." 라고 안내하라.
9. 절대 이 워크플로우 안에서 기능 구현으로 넘어가지 마라.
