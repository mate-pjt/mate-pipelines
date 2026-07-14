---
description: Airflow pipeline feature design and approval workflow
---

# Title: 파이프라인 설계

# Description: Airflow DAG, 데이터 수집, 변환, 백엔드 연동 작업 전 설계안을 작성하고 승인을 받는 프로세스

1. `.agents/bin/refresh-rules`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. `airflow-dag-designer` 스킬을 활성화하여 유저를 인터뷰하라.
   - 한 번에 하나씩 질문하라.
   - 데이터 출처, 실행 주기, 백필, 재시도, 중복 처리, 저장 위치, 백엔드 API 계약을 반드시 점검하라.
   - 질문과 함께 Codex의 추천안을 제시하라.
   - 유저와 도메인/데이터 흐름 이해가 같아질 때까지 인터뷰를 계속하라.
   - 첫 응답에서 바로 `implementation_plan.md`를 작성하지 마라. 먼저 최소 하나의 설계 질문을 하거나, 질문이 정말 불필요한 이유와 함께 문서화해도 되는지 확인하라.
   - 유저가 "승인", "그대로 작성", "질문 없이 문서화"처럼 명시적으로 방향을 확정하기 전까지 설계안을 파일에 쓰지 마라.
3. 인터뷰가 끝나면 `.agents/bin/workflow guard edit implementation_plan.md`를 통과한 뒤 아래 형식의 설계안을 `implementation_plan.md`로 작성하라.
   - 상단 metadata에 `status: draft`, `readiness: blocked`, `active_track: ...`를 정확히 기록한다.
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
5. `active_track` 메타데이터를 포함한 설계안을 유저에게 보여줘라.
6. "Go", "좋아", "승인" 등의 명시적 사인이 올 때까지 DAG나 Python 코드를 작성하지 마라.
7. 승인을 받으면 Wiki Update Check를 수행하라.
   - 새 track이면 Linear issue/project 생성 또는 갱신이 필요한지 판단하라.
   - 새 track이 현재 진행 작업이면 Linear issue에 설계 문서, repo, 예상 slice를 연결하라.
   - 바로 실행할 수 있고 이번 기간에 완료하기로 한 child issue는 현재 Cycle에 배치하고 `Ready`로 둔다. 실제 마감이 있는 경우 due date를 기록하라. 큰 parent issue는 진행률 중복을 피하기 위해 일반적으로 Cycle에서 제외한다.
   - 선행 작업이 남은 child issue는 Cycle 밖의 `Backlog`에 두고 dependency와 due date를 유지한다. blocker가 모두 끝나면 현재 Cycle과 `Ready`로 이동한다.
   - parent issue는 큰 capability를 표현하고, child issue는 한 repo의 implement/test/review/inspect가 실제로 집을 수 있는 작업 단위로 유지하라.
   - backend와 pipelines가 함께 필요한 작업은 parent issue 아래에 repo별 child issue로 나누고 blocking 관계를 명시하라.
   - `llms.md`에는 현재 작업판을 만들지 말고, 장기 지식 문서 링크만 추가하라.
   - 장기 파이프라인/백엔드 계약 결정이면 `../mate-docs/docs/decisions` 또는 관련 domain/architecture 문서를 갱신하라.
   - 같은 혼동이 반복될 수 있는 내용이면 `../mate-docs/docs/lessons`에 남겨라.
   - 단순 설계 진행 로그는 남기지 마라.
8. 승인을 받으면 `.agents/bin/workflow guard edit implementation_plan.md`를 다시 통과하고 계획서 metadata를 `status: approved`, `readiness: ready`로 바꾼 뒤 `.agents/bin/workflow approve plan`을 기록한다. 선행 작업이 남으면 `readiness: blocked`를 유지한다.
9. 준비 완료라면 "설계가 승인되었습니다. `/implement` 워크플로우로 구현을 시작할 수 있습니다."라고 안내하라.
10. 절대 이 워크플로우 안에서 기능 구현으로 넘어가지 마라.
