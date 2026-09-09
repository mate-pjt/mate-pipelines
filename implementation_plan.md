# MAT-222 실제 분기 증거 기반 완료 판정

status: approved
readiness: ready
active_track: MAT-222-branch-evidence
linear_issue: MAT-222
repository: mate-pipelines
parent_issue: none
workflow: design
phase: approved
baseline: 1782ab8
branch: codex/MAT-222-branch-evidence

## 계약 원천과 승인 경계

실행 계약은 [MAT-222](https://linear.app/mate-pjt/issue/MAT-222)의
goal, done_when, non_goals, allowed_files, risk_checks, validation_commands다.
이 문서는 구현 구조와 인계 계획이며 진행 상태 기록은 Linear만 사용한다.
MAT-203 후속 회귀 수정 하나를 하나의 PR로 전달한다. 테스트·리뷰·inspect는
별도 이슈로 분리하지 않는다. 사용자는 현재 대화에서 직접 진행하도록 요청했다.

사용자는 실제 분기 기록과 task 상태 대조, 미확인/실제 실패 보존,
실제 Airflow 실행 검증, Backend·수집 정책·기존 데이터 보존 설계를 승인했다.
전체 구현 전략과 각 coding step 편집, commit/push/PR/배포는 별도 승인이다.

## 실행 흐름과 책임

기존 통합 DAG와 수집 API 호출·Backend 원문 접수·정규화는 변경하지 않는다.
operation_finalization.py의 observer는 같은 실행의 task 상태와 필요한 XCom을
읽고, 순수 판정 함수는 선언된 분기 정의와 증거를 대조한다.

분기 증거는 일반 return_value 존재를 전제로 하지 않는다. Airflow가 기록하는
skipmixin_key의 followed 경로를 분기 정의의 collect_id/skip_id에 대조해
정확히 한쪽 선택만 허용한다. 공통 후속 observer/join은 경로 선택으로
오인하지 않는다. 기록 타입·경로 모순·누락은 성공 fallback 없이 미확인 처리한다.
일반 반환값도 관찰하는 경우 실제 기록과 모순된 값을 묵인하지 않는다.

분기 task 성공, 선택 경로의 필수 task 상태와 mapping cardinality,
Backend 완료 결과 확인을 유지한다. fail notification과 assertion은 기존
MAT-203 의미를 유지한다. Backend API/DB 직접 수정은 필요하지 않다.

## 운영 불변식과 위험

Schedule/window/pagination/retry/Pool/idempotency key를 바꾸지 않는다.
SDK XCom 읽기는 같은 Run/task/non-mapped index에 한정하며 과거 실행을
검색하거나 기존 값을 새로 써 넣지 않는다. 재시도·clear 시점의 오래된
증거를 성공 상태로 오인하지 않는지 실제 runtime 경계에서 확인한다.

Airflow provider의 분기 기록 형식에 의존하는 경계를 작은 helper/observer에
한정한다. 형식이 달라지면 미확인 실패로 닫히도록 하고, provider 변경 시
runtime 회귀 테스트로 탐지한다. 환경값이나 원문은 진단 출력하지 않는다.

## PR 내부 coding steps

1. branch-evidence: 실제 분기 기록의 읽기·정규화와 판정 연결을 하나의
   의미 변경으로 구현한다. 관련 기존 focused 검증의 fixture 계약을 함께
   맞춰서 정상 skip과 실제 실패 보존을 검사한다. 변경 모듈의 한국어
   docstring과 책임 분리를 대조한다.
2. test workflow: 실제 Airflow 실행 경계에 대한 회귀 검증을 보강한다.
   이 단계의 matrix와 편집 승인은 test workflow에서 받는다.
3. review와 inspect: 독립적인 반례 검토, full-suite/DAG import/diff 대조.

사용자의 명시적 위임 승인에 따라 현재 대화 안에서 구현·테스트·리뷰는
각 담당 서브에이전트가 수행하고, 총괄 에이전트가 피드백과 inspect를 담당한다.
별도 작업 대화는 생성하지 않는다. 새로운 production 파일 범위가 필요하면
Linear 계약 변경과 사용자 승인을 먼저 받는다.

## 검증·복구 인계

Focused 검증은 격리 Airflow 3.2.1 환경에서 기존 MAT-203 판정 및 통합
검증 모듈을 실행한다. Inspect는 components import 경로에서 전체 unittest,
DAG import, git diff --check를 수행한다. 구체 명령은 Linear를 따른다.

Compose 구성 검증은 `docker compose --env-file .env config --quiet`를 사용해
치환된 환경값·비밀값을 출력하지 않는다. `.env` 내용을 읽거나 공유하지 않으며,
이 안전 지침을 확인하는 문서 검증 자체는 실제 `.env`나 Compose 실행을 필요로 하지 않는다.

실제 branch 실행이 생성한 XCom을 observer까지 전달하는 연결을 검증해야
완료할 수 있다. fixture로 선택 결과를 미리 주입하거나 DagRun/task를 수동
성공 처리한 결과는 이 실행 검증의 대체 증거로 인정하지 않는다.

기존 격리 주간 수집 probe와 custom-format DB 백업은 그대로 보존한다.
코드 검증 뒤에는 같은 Run의 실패한 관찰/최종화 경로를 정확히 식별하여
필요한 노드만 재실행한다. 구매품목의 분기/통지/최종 검사도 함께 고려한다.
Airflow dependency/skip 복구 규칙을 확인하기 전에는 무조건 clear하지 않는다.
수집 task 재실행이나 외부 API 재호출이 필요하면 이유와 범위를 먼저 설명한다.

## 배포·롤백·문서

Backend migration이나 API 버전 변경 없이 pipelines 한 PR로 merge/revert
가능하다. 롤백 시 원래 분기 판정 문제가 다시 나타날 수 있으므로 성공
판정을 수동 덮어쓰는 운영 우회는 하지 않는다. 운영 배포는 별도다.
장기 문서 영향은 기존 실패 판정/수동 복구 설명 후보로 inspect에 인계하며
현재 설계 단계에서는 문서 갱신 여부를 확정하지 않는다.
