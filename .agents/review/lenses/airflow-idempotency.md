---
# 렌즈 형식 v1(A11이 읽는다). 앞머리는 risk.yml과 같은 YAML 부분집합(agent_review/risk.py parse_yaml)이다.
# 문자열은 그대로 쓰인다(YAML 이스케이프 없음). 본문 절: "## 고르는 기준"(렌즈 고르기 호출), "## 2차 점검"(상세 리뷰), "## 근거"(사람용).
name: Airflow 재실행·수집 구간
version: 1
category: data
triggers:
  paths: ["dags/**", "components/mate_pipelines/**"]
  added_lines: ["request_key|requestKey", "retries", "retry_delay", "execution_timeout", "max_active_runs", "catchup",
                "trigger_rule", "\.expand\(", "page_no|pageNo|page_number", "window|구간", "backfill",
                "timeout=", "requests\.", "httpx", "xcom"]
---
## 고르는 기준

수집 task의 입력·반복·완료 판정·Backend 전달을 바꾸면 고른다. 다시 실행했을 때 결과가 달라질 수 있는 변경이 대상이다.
- 규칙이 못 잡는 예:
  - 조회 구간 계산(시작·끝, 시간대, 포함 여부)만 바뀐 helper.
  - Backend client가 응답 상태를 해석하는 방식(수락·중복·거절)만 바뀐 변경.
  - 페이지 반복의 종료 조건이나 빈 페이지 처리만 바뀐 변경.
  - 동적 task(dynamic mapping) 개수나 대상 목록을 만드는 함수만 바뀐 변경.
- 고르지 않는다: 문서·주석만, 로그 문구만, 테스트 fixture만 바뀐 변경.

## 2차 점검

같은 DAG 실행을 (a) 중간 실패 후 재시도, (b) 같은 구간 backfill 두 번, (c) 수동 실행과 정기 실행이 겹침 — 세 경우로 따라가 본다.
- 먼저 수집 계약이 무엇을 같은 원문으로 보는지 확인한다. 회차별 수집(예: 업종 마스터 `build_industry_sync_page_key`)은 같은 회차·페이지,
  조회 구간별 수집은 같은 구간·페이지가 기준이다. 서로 다른 회차가 같은 내용을 각자 기록하는 것은 중복이 아니다.
- 그 기준으로 세 경우 모두 Backend에 같은 원문이 한 번만 저장되는가(request key가 결정적인가, Backend가 중복을 알아보는가).
- 일부 페이지만 보낸 뒤 실패하면, 다시 돌 때 어디서부터 이어 가는가. 그 기록은 어디에 있는가.
- 조회 구간이 이어지는 실행 사이에서 빈틈이나 겹침 없이 맞물리는가. 경계 시각의 건이 두 번 또는 0번 수집되지 않는가.
- 전체 건수와 받은 건수가 다르면 성공으로 끝내지 않는가. 빈 응답·깨진 응답을 조용히 넘기지 않는가.
- 외부 호출 timeout·재시도 횟수·rate limit 처리와 Airflow `retries`·`execution_timeout`이 서로 맞는가(재시도가 실행 제한 시간을 넘지 않는가).
- `max_active_runs`·동시 실행 수 변경이 같은 구간의 중복 실행을 허용하지 않는가.
- 이 경우들을 재현하는 테스트(중복 전달, 부분 성공 후 재실행, 빈·깨진 응답, Backend 거절)가 있는가(05_testing.md).
- main merge = 운영 배포다. 되돌리는 방법(이전 이미지·DAG로 되돌림, 이미 보낸 원문 처리)이 PR 본문에 있는가.

## 근거

- 지난 지적에는 이 범주 지적이 없다(14건 중 제품 코드 nit 3건: #54·#57·#61). 규칙 근거로 둔다.
- 규칙: .agents/rules/00_mindset.md("Design for reruns first"), 02_task_idempotency.md(전체), 01_airflow_dag.md(retries·task 모양),
  04_config_secrets_logging.md(timeout·재시도 명시), 05_testing.md(위험 점검 목록), AGENTS.md "반복 실수" 표의 멱등성 AI 리뷰 행.
- 코드: request key를 만드는 `components/mate_pipelines/nara/keys.py`와 이를 Backend에 전달·검증하는 client(`components/mate_pipelines/backend/*_client.py`), `max_active_runs`를 둔 DAG 6개(origin/main 756ba52).
