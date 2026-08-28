# Mate Pipelines Codex Harness

이 저장소는 Airflow 변경을 Linear child PR slice로 전달한다.

```text
1 child issue = 1 worktree = 1 branch = 1 issue-specific plan = 1 PR
```

PR slice는 독립적으로 merge, test, review, revert 가능한 최소 pipeline 기능 완성 단위다.

## Entry point

```bash
.agents/bin/workflow design
.agents/bin/workflow implement
.agents/bin/workflow test
.agents/bin/workflow review
.agents/bin/workflow inspect
.agents/bin/workflow harness-maintenance
```

요청 단계에 맞는 launcher를 계획과 편집보다 먼저 실행한다. Workflow 시작과 재개 시 `check`, 편집 직전 `guard edit`, commit·push·PR 직전 `guard commit`을 사용한다.

## Workflow map

- `design`: 데이터 계약과 운영 경계를 합의하고 merge-safe child PR slice를 만든다.
- `implement`: 전체 구현 전략을 먼저 승인받고, 각 coding step의 상세 전략을 다시 승인받은 뒤 해당 step만 구현한다. Step마다 focused validation과 완료 보고를 끝내고 다음 step 전략에서 다시 대기하며, 마지막에 근거 기반 implementation self-audit을 완료한다.
- `test`: 실제 DAG·Python diff와 운영 위험을 분석해 PR-slice matrix를 실행한다.
- `review`: Python·Airflow, orchestration·인프라·책임, 데이터·보안, 검증 무결성을 검토한다.
- `inspect`: pre-PR full unittest/DAG QC와 PR 준비를 담당한다.
- `harness-maintenance`: 사용자 승인 아래 `AGENTS.md`, `.agents/**`, `.github/workflows/harness-ci.yml`만 변경하며 제품 경로가 섞이면 실패한다.

## Delivery state

```text
Ready
→ In Progress: implement / test / review / inspect
→ In Review: PR created
→ Ready to Merge: clean CI + user final diff check
→ Done: merge confirmed
```

## Pipeline rules

- Linear child의 `goal`, `done_when`, `non_goals`, `allowed_files`, `risk_checks`, `validation_commands`를 실행 계약으로 사용한다.
- Mate workspace의 다른 repository는 API·DTO·데이터 흐름 확인에 필요한 파일만 cross-repo read-only로 참조할 수 있다.
- 파일 수정·생성·삭제·포맷은 현재 repository/worktree의 승인된 범위에서만 수행하고, 제품 cross-repo 변경은 해당 repository의 별도 Linear slice로 분리한다. 단, inspect가 `UPDATE_REQUIRED`로 판정하고 final QC가 통과한 장기 문서는 현재 issue를 근거로 `../mate-docs/llms.md` 또는 `../mate-docs/docs/**`만 직접 갱신하며, 문서 commit과 PR은 `mate-docs`에 분리한다.
- 연동 검증에 필요한 로컬 의존 서비스는 해당 repository의 공식 launcher로 실행할 수 있다. Backend는 `.agents/bin/dev-server`를 사용하며, launcher가 만드는 build artifact와 local 개발 DB 변경만 실행 부수효과로 허용한다.
- 참조 repository에서 임의 build·test·dependency 설치·format 명령은 실행하지 않는다. 기존 로컬 서비스를 우선 사용하고, 현재 작업이 직접 시작한 process만 종료하며 사용자가 시작한 process는 종료하지 않는다.
- DAG 파일은 orchestration, reusable Python module은 task logic을 소유한다.
- DAG import에서는 외부 API, DB, filesystem I/O와 무거운 parsing을 실행하지 않는다. Import는 가벼운 선언과 dependency 구성을 수행한다.
- Task는 deterministic input, retry safety, idempotency, partial-success recovery를 제공한다.
- 원문 데이터는 Backend ingestion API 경계를 통해 보존한다.
- 외부 API 재처리, rate limit, pagination, timeout, secret, 조용한 실패를 risk checks에 연결한다.
- 모든 신규·의미 변경 production 함수의 주석 필요 여부를 검토하고, task·client·오케스트레이션·비직관적 helper에는 역할 중심의 한국어 docstring 또는 이유 주석을 남긴다.
- 현재 child 밖의 사용자 변경을 되돌리거나 삭제하거나 일괄 포맷하지 않는다.
- 비밀값, 실제 환경값, access token, private payload를 읽거나 출력하거나 파일·로그·commit에 기록하지 않는다.
- 공유 장기 맥락은 `../mate-docs/llms.md`에서 필요한 문서 하나를 선택한다.
- 장기 문서 갱신 여부는 inspect만 최종 판정한다. `../mate-docs/llms.md`와 `../mate-docs/docs/engineering/documentation.md`의 Wiki Update Check를 적용하며 기본값은 `NOT_REQUIRED`다.
- PR은 child에 `Fixes MAT-child`, parent에 `Refs MAT-parent`를 사용한다.
- 사용자 승인 전에는 commit, push, PR 생성과 외부 상태 변경을 수행하지 않는다.
- 구현 완료 보고 전 승인 계약과 실제 DAG graph·최종 diff를 `PASS`, `FAIL`, `N/A + 근거`로 대조하며, 미해결 `FAIL`이 있으면 test workflow로 인계하지 않는다.

## Learning

Airflow 학습 요청은 개념, component 위치, runtime 동작, Mate 적용, 확인 질문 순서로 설명한다. 개인 학습 폴더처럼 저장소 밖 경로에 의존하지 않는다.
