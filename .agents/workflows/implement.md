---
description: Approved Airflow pipeline implementation workflow
---

# Title: 파이프라인 구현

# Description: 승인된 설계안을 기반으로 Airflow 파이프라인을 작은 수직 조각으로 구현하는 프로세스

1. `.agents/skills/pipeline-conventions-check/scripts/refresh-rules.sh`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. 유저가 승인한 설계안(`implementation_plan.md`)을 읽어라. 승인된 설계안이 없으면 "먼저 `/design`을 실행해주세요."라고 안내하고 멈춰라.
3. **Track lifecycle preflight (필수)**:
   - 공통 Linear/track/source-of-truth 판단은 `../mate-docs/docs/architecture/workflow-preflight-policy.md`를 따른다.
   - Context Pack은 필수가 아니다. 이미 있거나 cross-repo/장기 작업처럼 반복 조회 비용이 큰 경우에만 `tasks/context/MAT-xx.md`를 읽거나 생성을 제안하라.
   - `implementation_plan.md`의 `active_track`과 `tasks/implement.md`의 `track`을 비교하라.
   - 사용자 메시지, 대화 맥락, 현재 브랜치명에서 Linear issue/project track을 확인하라. 브랜치명에 `MAT-123` 같은 key가 있으면 우선 사용하라.
   - 사용자가 Linear issue를 직접 지정하지 않았다면 스스로 후보를 찾되, 순서는 `현재 브랜치 MAT key` -> `current-focus + repo:mate-pipelines + unblocked` -> `active project 안의 repo:mate-pipelines + unblocked`이다.
   - 후보가 하나면 "이 이슈로 진행하겠습니다"라고 보고하고 유저 확인을 받은 뒤 진행하라. 후보가 여러 개면 우선순위, blocking 관계, parent/child 순서 기준으로 추천 1개와 대안을 제시하라.
   - pipelines label이 없거나 blocked 상태인 issue는 구현 대상으로 선택하지 마라. blocked라면 무엇에 막혔는지 보고하고 선행 작업을 제안하라.
   - Linear issue를 끝내 식별할 수 없으면 현재 작업 상태의 원천이 없다고 보고하고, issue 생성 또는 지정이 필요하다고 말하라.
   - 작업 시작 시 Linear issue를 `In Progress + phase:implement`로 맞춘다. Linear 도구를 사용할 수 없으면 최종 응답에 필요한 상태 업데이트를 명시한다.
   - `../mate-docs/llms.md`와 `../mate-docs/docs/architecture/agent-eval-checks.md`의 Start Gate를 읽고, Linear issue와 `tasks/implement.md`, 실제 git diff가 서로 다른 진행 상태를 말하면 구현 계획 전에 context mismatch로 보고하라.
   - 값이 같으면 같은 큰 작업 범위이므로 완료된 slice를 포함한 기존 내용을 보존하고 이어서 작업하라.
   - 값이 다르면 이전 track의 커밋, 필수 테스트, 리뷰 미해결 여부를 확인하라.
   - 이전 track이 미완료이거나 uncommitted이면 기존 문서를 지우지 말고 blocker를 보고하라.
   - 이전 track이 닫혔다면 `tasks/implement.md`만 새 track의 빈 작업표로 교체하라. 다른 workflow task 문서는 수정하지 마라.
   - 새 `tasks/implement.md`를 만들 때 최상단에 `Handoff Summary` 섹션을 포함하라. 이 섹션은 downstream workflow가 전체 구현 로그를 읽지 않고도 다음 단계를 시작할 수 있는 짧은 요약이다.
   - archive 파일은 만들지 않고 Git 이력을 사용한다.
4. `to-issues` 스킬을 활성화하여 설계안을 독립적으로 구현 가능한 수직 조각으로 쪼개라.
   - 조각의 기준은 파일 개수가 아니라 논리적 완결성이다.
   - 각 조각은 유저가 리뷰하기 좋도록 작게 가져가라.
   - 좋은 DAG/module 구조를 유지하되, 한 번에 너무 많은 동작을 합치지 마라.
   - 구현 조각은 테스트 작성 자체를 포함하지 않는다. 대신 테스트 에이전트에게 넘길 검증 포인트를 명확히 남긴다.
   - 조각을 유저에게 보여주고 승인을 받아라.
   - 승인받은 조각을 `tasks/implement.md`에 의존성 순서대로 기록하라.
5. **상세 구현 전략 보고 (필수)**:
   - 각 조각을 구현하기 전에, 코드 수정 없이 먼저 아래 내용을 유저에게 보고하라.
     - 이번 slice 목표
     - 생성/수정할 파일 목록
     - 각 파일을 왜 건드리는지
     - 구현 방식
     - 대안과 선택 이유
     - 예상 리스크
     - 테스트 에이전트에게 넘길 검증 포인트
     - 검증 명령
   - 유저가 구조나 구현 방향에 대해 피드백하면 먼저 전략을 수정하라.
   - 유저가 구현 방향을 승인하면, 파일을 수정하기 전에 반드시 구현 방식 선택을 물어라.
     - 질문 예시: "이번 slice 코드는 직접 작성하실래요, 아니면 제가 파일에 적용할까요?"
     - 유저가 직접 작성한다고 하면 코드를 파일별/순서별로 제시하고, 실제 파일 편집은 하지 마라.
     - 유저가 에이전트 적용을 선택하면 그때만 파일을 수정하라.
     - 이 선택은 slice마다 다시 물어야 한다. 이전 slice의 선택을 다음 slice에 자동 적용하지 마라.
   - 유저가 명시적으로 진행 승인과 구현 방식 선택을 모두 마친 뒤에만 파일을 수정하라.
6. 수직 구현 루프를 조각 하나당 반복한다.
   - 한 번에 한 논리적 slice만 구현하라. 파일 수를 맞추려고 구조를 비틀지 마라.
   - slice는 작게 유지하라. 유저가 변경 이유와 결과를 한 번에 리뷰할 수 있어야 한다.
   - DAG 파일에는 orchestration만 두고, 커지는 비즈니스 로직은 테스트 가능한 Python 모듈로 분리하라.
   - Task는 멱등하게 작성하라. 재시도 시 중복 저장, 중복 API 호출 부작용, 부분 완료 상태가 깨지지 않게 하라.
   - 파일 작성 후 `pipeline-conventions-check` 스킬로 점검하라.
   - 가능한 경우 DAG import check, lint/format check, 또는 현재 slice에 맞는 범위 제한 검증을 실행하라.
   - 테스트 파일 작성과 테스트 매트릭스 확장은 `/test` workflow의 책임이다. 구현 완료 보고에는 후속 workflow를 지시하는 안내를 포함하지 마라.
   - 에러가 나면 `diagnose` 스킬의 재현 -> 가설 -> 계측 -> 수정 절차를 따른다.
   - 하나의 조각이 완료되면 `tasks/implement.md`의 해당 slice에 아래 내용을 반드시 기록하라.
     - `Status`
     - `Changed files`
     - `DAG/behavior changed`
     - `Backend contract impact`
     - `Acceptance criteria result`
     - `Validation run`
     - 구현 agent는 테스트나 리뷰를 위한 안내 섹션을 작성하지 않는다.
     - 후속 workflow용 후보 목록을 남기지 않는다.
     - 후속 workflow는 변경된 코드와 실제 상태를 기준으로 독립적으로 판단한다.
     - 파일 최상단의 `Handoff Summary`를 최신 상태로 갱신하라. summary에는 `Track`, `Implemented slices`, `Changed files`, `DAG/behavior changed`, `Backend contract impact`, `Validation`, `Known gaps/risks`, `Next phase`만 짧게 남긴다.
   - 하나의 조각이 완료되면 Wiki Update Check를 수행하라.
     - Linear issue의 Implement 상태 또는 코멘트를 갱신해야 하는가?
     - 모든 구현 조각이 완료되면 Linear issue를 `In Progress + phase:test`로 넘긴다. Linear 도구를 사용할 수 없으면 최종 응답에 필요한 상태 업데이트를 명시한다.
     - backend/pipelines 공통 계약, Airflow 운영 원칙, 반복될 장애/혼동이 생겼는가?
     - 필요하면 `../mate-docs/docs/decisions`, `../mate-docs/docs/lessons`, domain/architecture 문서를 갱신하라.
     - 단순 명령 실행 결과나 Git diff로 충분한 내용은 기록하지 마라.
     - `../mate-docs/docs/architecture/agent-eval-checks.md`의 Finish Gate를 확인하라.
   - 유저에게 "다음 조각 진행할까?" 확인을 받아라.
7. 모든 조각이 완료되면 "모든 파이프라인 구현 조각이 완료되었습니다. `/test`로 테스트를 보강하거나 `/review`로 자가 검토를 진행하세요."라고 안내하라.
