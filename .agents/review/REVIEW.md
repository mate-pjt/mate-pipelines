<!--
근거 요약 (초안, 2026-12-08)
- 지난 지적: `pr_review.py mine-findings` 결과 14건(PR 6개: #51·#52·#54·#55·#57·#61, 2026-12-03~12-08). 고침 9 · 반박 받아들임 4 · 진행 중 1.
  범주: nit 9, requirement_mismatch 3, correctness 2. 사람 확인 범주(security·auth·data·migration·concurrency) 0건.
- 고친 지적이 2번 이상인 묶음: 하네스(#51: 증거 파일 기본 경로가 .gitignore 밖 2건, Backend 전용 문구 잔여 3건).
  제품 코드(DAG·components) 지적은 3건뿐이다(#54·#57·#61, 모두 nit). 제품 쪽 기준은 지난 지적보다 규칙 파일에 근거한다.
- 반박이 받아들여진 묶음: ruff 시리즈 PR의 범위(#52 2건: `src` 설정은 지시서대로 뺌, #55 2건: 다음 PR에서 고칠 줄).
- 규칙 파일: AGENTS.md "반복 실수" 표의 "DAG import 가벼움, 멱등성, 코드 주석 — 없음(판단 필요) — AI 리뷰" 행, "프로젝트 규칙",
  .agents/rules/01_airflow_dag.md, 02_task_idempotency.md, 03_backend_boundary.md, 04_config_secrets_logging.md, 05_testing.md, 07_code_comments.md.
- main merge가 곧 운영 배포다(워크스페이스 규칙). 위험도는 base main이면 High(risk.yml prod_deploy_bases).
- 자세한 표: agent-briefs/2026-12-01-jisung-api/plans/review-drafts/findings-mate-pipelines.md
-->
# mate-pipelines 리뷰 기준

공통 체크리스트에 더해 이 저장소에서 특히 본다. Airflow는 수집 시점·재시도·페이지·backfill·원문 전달을 맡고,
Mate 도메인 정규화와 저장은 Backend가 맡는다(00_mindset.md, 03_backend_boundary.md). **main merge는 곧 운영 배포다.**

## 1. 다시 실행해도 같은 결과 (AGENTS.md: AI 리뷰 대상)

- 모든 task는 재시도·backfill·수동 실행될 수 있다. 다시 돌려도 한 가지 최종 상태로 모이는가(02_task_idempotency.md).
- 외부 원문 묶음의 request key가 입력(출처, 작업, 조회 구간, 페이지)만으로 정해지는가. 실행 시각·난수가 섞이지 않는가.
- 일부만 성공한 task가 기록된 상태에서 안전하게 이어 가는가. 이미 보낸 페이지를 다시 보내도 Backend가 중복으로 저장하지 않는가.
- 페이지 수집은 페이지 번호, 전체 건수(있으면), 조회 구간을 기록하는가. 구간 경계(시작·끝 포함 여부)에서 빠지거나 겹치는 건이 없는가.
- 깨진 외부 응답은 버리지 않고 보존하고 상태를 남기는가(조용한 실패 금지).

## 2. DAG 파일은 가볍게 (AGENTS.md: AI 리뷰 대상)

- DAG import 때 외부 API·DB·파일 I/O·무거운 파싱을 하지 않는가. 그런 일은 task 실행 안에서 한다(01_airflow_dag.md).
- `dag_id`, `start_date`, `catchup`, `tags`, `default_args`, task 이름이 명시돼 있는가. `max_active_runs`·`retries`·`execution_timeout`을 바꾸면 그 이유가 있는가.
- DAG 파일은 흐름만, 로직은 `components/mate_pipelines/`에 둔다(AGENTS.md "프로젝트 규칙").

## 3. 외부 호출과 Backend 경계

- 외부 HTTP 호출에 timeout과 재시도 횟수가 명시돼 있는가(04_config_secrets_logging.md). rate limit 응답을 다루는가.
- Mate 도메인 데이터는 Backend 수집 API로만 바꾼다. DB를 직접 쓰지 않는다(03_backend_boundary.md).
- Airflow는 전송 수준 검사만 한다(응답 모양, 필수 출처 정보, 직렬화, Backend 수락). 도메인 검증을 여기서 새로 만들지 않는다.
- Backend 수집 API의 요청·응답을 바꾸면 Backend Swagger와 짝 Backend PR이 있는가.

## 4. 운영 로그와 비밀값

- 로그에 작업 이름, 조회 구간, 페이지, request key, 건수, 상태, 걸린 시간이 남는가. 원문 payload·토큰·비밀값은 남기지 않는가(04_config_secrets_logging.md).
- 설정과 테스트는 안전한 자리표시 값만 쓰는가.

## 5. 테스트와 주석

- 위험 점검 목록(05_testing.md): DAG import, 의존 모양, 페이지, 빈·깨진 응답, timeout, rate limit, 재시도, 멱등성, 중복 전달, Backend 거절, 원문 보존, 비밀 로그, 조용한 실패.
  이 PR이 바꾼 것에 해당하는 항목에 테스트가 있는가.
- 테스트가 짝이 맞아야 하는 두 목록을 길이까지 확인하는가(#57 nit: `zip(strict=False)`로 개수 차이를 놓침).
- 재시도·멱등성·페이지·trigger rule·timeout·외부 API 계약을 담은 함수에 한국어 docstring이 있고 실제 동작과 맞는가(07_code_comments.md).
  주석의 수량·조건이 코드와 다르지 않은가(#61 nit: "공고당 5개 이하"가 실제로는 개찰 결과 건마다 생김).

## 6. 하네스(`.agents/**`)

- Backend에서 옮겨 온 경로·문구(`origin/dev`, Gradle 잠금, `build/` 기본 경로)가 이 저장소 기준으로 바뀌었는가(#51, 5건 고침).
  기본 산출물 경로가 `.gitignore`에 들어 있는가(#51 G1·C1).

## 지적하지 않는다

- 여러 PR로 나눈 정리 작업(ruff 등)에서, 다음 PR에서 고친다고 밝히고 그 브랜치에서 확인되는 줄(#55 반박 수용).
- 지시서가 정한 설정을 그대로 옮긴 것에 대한 설정 취향(#52: ruff `src` 설정, 반박 수용).
- CI가 강제하는 것: ruff, 전체 unittest·DAG 스위트(Airflow 깨끗한 환경), `harness-check`, `guard commit`.

## 렌즈

2차 상세 점검: `lenses/airflow-idempotency.md`.
