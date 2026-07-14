---
description: Approved Airflow pipeline implementation workflow
---

# Title: 파이프라인 구현

# Description: 승인된 설계안을 기반으로 Airflow 파이프라인을 작은 수직 조각으로 구현하는 프로세스

1. `.agents/bin/refresh-rules`를 실행하여 pipeline 헌법 규칙을 읽어라.
2. 승인된 `implementation_plan.md`를 읽어라. 승인된 설계안이 없으면 "먼저 `/design`을 실행해주세요."라고 안내하고 멈춰라.
3. 작업 시작 전 공통 preflight를 수행하라.
   - 공통 Linear/track/source-of-truth 판단은 `../mate-docs/docs/architecture/workflow-preflight-policy.md`를 따른다.
   - 사용자 메시지, 대화 맥락, 현재 브랜치명에서 Linear issue/project track을 확인하라. 브랜치명에 `MAT-123` 같은 key가 있으면 우선 사용하라.
   - 사용자가 Linear issue를 직접 지정하지 않았다면 후보를 찾되, 순서는 `현재 브랜치 MAT key` -> `implementation_plan.md active_track` -> `현재 Cycle + repo:mate-pipelines + Ready + unblocked`이다. 후보가 여러 개면 due date, priority, dependency 순서로 좁힌다.
   - 후보가 하나면 "이 이슈로 진행하겠습니다"라고 보고하고 유저 확인을 받은 뒤 진행하라. 후보가 여러 개면 우선순위, blocking 관계, parent/child 순서 기준으로 추천 1개와 대안을 제시하라.
   - pipelines label이 없거나 blocked 상태인 issue는 구현 대상으로 선택하지 마라. blocked라면 무엇에 막혔는지 보고하고 선행 작업을 제안하라.
   - Linear issue를 끝내 식별할 수 없으면 현재 작업 상태의 원천이 없다고 보고하고, issue 생성 또는 지정이 필요하다고 말하라.
   - 작업 시작 시 Linear issue를 `In Progress`로 맞춘다. Linear 도구를 사용할 수 없으면 최종 응답에 필요한 상태 업데이트를 명시한다.
   - `../mate-docs/llms.md`는 목차로만 사용하고, 필요한 장기 문서 하나만 연다.
   - `implementation_plan.md`, Linear issue, 브랜치, `git status --short`, `git diff --stat`이 서로 다른 작업을 가리키면 구현 계획 전에 context mismatch로 보고하라.
4. 구현 조각을 제안하라.
   - `to-issues` 스킬을 활성화하여 설계안을 독립적으로 구현 가능한 작은 논리 조각으로 쪼개라.
   - 조각의 기준은 파일 개수가 아니라 논리적 완결성이다.
   - 각 조각은 유저가 리뷰하기 좋도록 작게 가져가라.
   - 좋은 DAG/module 구조를 유지하되, 한 번에 너무 많은 동작을 합치지 마라.
   - 조각을 유저에게 보여주고 승인을 받아라.
5. 각 조각을 구현하기 전에 코드 수정 없이 먼저 아래 내용을 유저에게 보고하라.
   - 영문/숫자/하이픈으로 된 짧은 slice label
   - 이번 slice 목표
   - 생성/수정할 파일 목록
   - 각 파일을 왜 건드리는지
   - 구현 방식
   - 대안과 선택 이유
   - 예상 리스크
   - 검증 명령
6. 유저가 구현 방향을 승인하면, 파일을 수정하기 전에 반드시 구현 방식 선택을 물어라.
   - 질문 예시: "이번 slice 코드는 직접 작성하실래요, 아니면 제가 파일에 적용할까요?"
   - 유저가 직접 작성한다고 하면 코드를 파일별/순서별로 제시하고, 실제 파일 편집은 하지 마라.
   - 유저가 에이전트 적용을 선택하면 그때만 파일을 수정하라.
   - 이 선택은 slice마다 다시 물어야 한다. 이전 slice의 선택을 다음 slice에 자동 적용하지 마라.
   - 에이전트 적용을 선택하면 `.agents/bin/workflow approve slice <slice-label>`을 기록하고 `.agents/bin/workflow guard edit <slice-label>`을 통과한 뒤 편집한다.
7. 수직 구현 루프를 조각 하나당 반복한다.
   - 한 번에 한 논리적 slice만 구현하라.
   - 파일 수를 맞추려고 구조를 비틀지 마라.
   - DAG 파일에는 orchestration만 두고, 커지는 비즈니스 로직은 테스트 가능한 Python 모듈로 분리하라.
   - Task는 멱등하게 작성하라. 재시도 시 중복 저장, 중복 API 호출 부작용, 부분 완료 상태가 깨지지 않게 하라.
   - 파일 작성 후 `pipeline-conventions-check` 스킬로 점검하라.
   - 가능한 경우 DAG import check, lint/format check, 또는 현재 slice에 맞는 범위 제한 검증을 실행하라.
   - 테스트 파일 작성과 테스트 매트릭스 확장은 `/test` workflow의 책임이다.
   - 에러가 나면 `diagnose` 스킬의 재현 -> 가설 -> 계측 -> 수정 절차를 따른다.
   - slice 완료 시 유저에게 변경 파일, DAG/동작 변경, backend 계약 영향, 검증 결과, 남은 리스크를 짧게 보고하라.
   - Wiki Update Check를 수행하라. 장기 결정/교훈/도메인 변경만 `../mate-docs/docs`에 남긴다.
   - 단순 명령 실행 결과나 Git diff로 충분한 내용은 기록하지 마라.
   - 유저에게 "다음 조각 진행할까?" 확인을 받아라.
8. 모든 조각이 완료되면 "모든 파이프라인 구현 조각이 완료되었습니다. `/test`로 테스트를 보강하거나 `/review`로 자가 검토를 진행하세요."라고 안내하라.
