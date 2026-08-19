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
```

요청 단계에 맞는 launcher를 계획과 편집보다 먼저 실행한다. Workflow 시작과 재개 시 `check`, 편집 직전 `guard edit`, commit·push·PR 직전 `guard commit`을 사용한다.

## Workflow map

- `design`: 데이터 계약과 운영 경계를 합의하고 merge-safe child PR slice를 만든다.
- `implement`: 승인된 PR slice를 coding step으로 구현하고 focused validation과 근거 기반 implementation self-audit을 완료한다.
- `test`: 실제 DAG·Python diff와 운영 위험을 분석해 PR-slice matrix를 실행한다.
- `review`: Python·Airflow, orchestration·인프라·책임, 데이터·보안, 검증 무결성을 검토한다.
- `inspect`: pre-PR full unittest/DAG QC와 PR 준비를 담당한다.

## Delivery state

```text
Ready
→ In Progress: implement / test / review / inspect
→ In Review: PR created
→ Ready to Merge: clean CI + user final diff check
→ Done: merge confirmed
```

## Pipeline rules

- Linear child의 `done_when`, `non_goals`, `allowed_files`, `risk_checks`, `validation_commands`를 실행 계약으로 사용한다.
- 현재 repository/worktree와 명시된 `mate-docs` 공유 문서 밖의 파일에 접근하거나 편집하지 않는다. cross-repo 변경은 사용자와 Linear child가 명시한 repository별 slice에서 수행한다.
- DAG 파일은 orchestration, reusable Python module은 task logic을 소유한다.
- DAG import에서는 외부 API, DB, filesystem I/O와 무거운 parsing을 실행하지 않는다. Import는 가벼운 선언과 dependency 구성을 수행한다.
- Task는 deterministic input, retry safety, idempotency, partial-success recovery를 제공한다.
- 원문 데이터는 Backend ingestion API 경계를 통해 보존한다.
- 외부 API 재처리, rate limit, pagination, timeout, secret, 조용한 실패를 risk checks에 연결한다.
- 모든 신규·의미 변경 production 함수의 주석 필요 여부를 검토하고, task·client·오케스트레이션·비직관적 helper에는 역할 중심의 한국어 docstring 또는 이유 주석을 남긴다.
- 현재 child 밖의 사용자 변경을 되돌리거나 삭제하거나 일괄 포맷하지 않는다.
- 비밀값, 실제 환경값, access token, private payload를 읽거나 출력하거나 파일·로그·commit에 기록하지 않는다.
- 공유 장기 맥락은 `../mate-docs/llms.md`에서 필요한 문서 하나를 선택한다.
- PR은 child에 `Fixes MAT-child`, parent에 `Refs MAT-parent`를 사용한다.
- 사용자 승인 전에는 commit, push, PR 생성과 외부 상태 변경을 수행하지 않는다.
- 구현 완료 보고 전 승인 계약과 실제 DAG graph·최종 diff를 `PASS`, `FAIL`, `N/A + 근거`로 대조하며, 미해결 `FAIL`이 있으면 test workflow로 인계하지 않는다.

## Learning

Airflow 학습 요청은 `../mate-docs/docs/study/README.md`의 설명 구조를 따른다. 개념, component 위치, runtime 동작, Mate 적용, 확인 질문 순서로 설명한다.
