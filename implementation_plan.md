# MAT-84 업종 마스터 DAG 구조 리팩토링

```yaml
active_track: MAT-84-industry-master-dag-refactor
linear_issue: MAT-84
repository: mate-pipelines
workflow: design
status: approved
readiness: ready
approved_scope:
  - industry-master-dag-entry
  - industry-master-sync-flow
  - industry-master-sync-runtime
```

## 0. 승인된 결정

`nara_industry_master_sync`의 수집 동작과 외부 계약은 바꾸지 않고, 현재 243줄
DAG 파일에 함께 들어 있는 다음 책임을 업종 마스터 기능 패키지로 재배치한다.

```text
DAG metadata와 최상위 graph 조립
Airflow task와 dynamic task mapping
DAG Run params 및 logical date 해석
나라장터 업종 마스터 page 수집
Backend 원문 전달
환경 설정 조회와 안전한 결과 로그
```

이 작업은 동작 보존형 구조 리팩토링이다. 사용자가 보존할 계약과 비목표를
명시적으로 확정했고, 현재 코드와 관련 테스트 및 MAT-19를 대조한 결과 별도의
정책 결정이 필요한 충돌은 없다. 따라서 추가 인터뷰 없이 이 계획을 승인 및 구현
준비 상태로 확정한다.

현재 DAG는 이미 매일 한 번 업종 마스터 snapshot page를 수집한다. 그러나
MAT-19가 요구하는 전체 수집 성공 확인, 신규·변경 감지, 누락 업종 비활성화와 결과
요약 정책까지 구현한 것은 아니다. 이번 리팩토링은 현재 일일 수집을 그대로 옮길
뿐이며 MAT-19를 완료하거나 그 정책을 선반영하지 않는다.

## 1. 목적과 비목표

### 1.1 목적

- `dags/nara_industry_master_sync.py`에는 DAG ID, 설명, 시작일, schedule,
  catchup, default args, params, tags와 최상위 flow 호출만 남긴다.
- Airflow `@task`, dynamic mapping과 dependency는
  `industry_master/sync_flow.py`가 소유한다.
- params 정규화, logical date 처리, 환경 설정 조회, 나라장터 호출, Backend 원문
  전달과 결과 로그는 `industry_master/sync_runtime.py`가 소유한다.
- 나라장터 request/response 및 원문 envelope 계약은 기존
  `nara/industry_payloads.py`에 유지한다.
- Backend HTTP request/response 검증은 기존 `backend/client.py`에 유지한다.
- 기존 DAG metadata, 6개 Task ID, 6개 dependency, mapping 단위, XCom shape,
  retry, pool, priority, 빈 pagination과 실패 전파 계약을 보존한다.
- DAG parse 시 network, DB, 파일 다운로드, secret 조회 또는 runtime 환경값 검증을
  수행하지 않는다.

### 1.2 비목표

- MAT-19의 변경 감지, 비활성화, 전체 snapshot 확정 및 결과 요약 정책 구현
- Backend API, DB schema, request/response body 또는 상태 전이 변경
- 나라장터 endpoint, page 계산, snapshot date 의미 또는 request key 변경
- schedule, catchup, params, retry, timeout, pool, priority 또는 concurrency 변경
- readiness Sensor, collection complete API, Collection Run 또는 별도 finalizer 도입
- 원문 JSON의 XCom 제거 또는 수집과 Backend 전달 Task 통합
- 기존 일반 logger를 구조화 logging helper로 교체하거나 오류 분류를 변경
- 다른 수집 기능과 공통 registry, 설정 객체 또는 범용 flow factory 도입
- 신규 기능, 성능 정책, 운영 알림, 실질적인 과거 시점 backfill 구현

## 2. 현재 실행 계약

### 2.1 현재 책임 혼합

현재 `dags/nara_industry_master_sync.py`는 다음을 모두 직접 소유한다.

- DAG metadata와 params
- snapshot date, page number와 page size 정규화
- 첫 page 및 remaining page Task 정의
- 첫 page 결과를 이용한 remaining page 계획 생성
- 나라장터 URL, service key와 timeout 환경 설정 조회
- Backend ingest endpoint, 인증 token과 timeout 환경 설정 조회
- Backend 전달 결과의 page/item/status/duplicate 로그
- dynamic mapping과 dependency 조립

저수준 외부 계약은 이미 다음 파일에 분리되어 있다.

```text
backend/client.py
nara/client.py
nara/industry_payloads.py
nara/keys.py
nara/airflow_config.py
runtime_config.py
```

이번 작업은 이 책임을 복제하지 않고 DAG에 남은 orchestration과 task runtime만
이동한다.

### 2.2 현재 topology

```text
build_industry_collection_plan
  -> collect_first_industry_master_page
  -> build_remaining_industry_page_plans

collect_first_industry_master_page
  -> post_first_industry_source_payload_to_backend
  -> build_remaining_industry_page_plans

build_remaining_industry_page_plans
  -> collect_remaining_industry_master_page.expand(collection_plan)
      -> post_remaining_industry_source_payload_to_backend.expand(source_payload)
```

Task 수는 6개이고 dependency edge는 6개다. TaskGroup, Sensor, branch와 explicit
join은 없다.

`build_remaining_industry_page_plans`는 collection plan과 첫 page 원문을 모두
입력으로 받기 때문에 두 upstream dependency를 가진다. 첫 page Backend 전달과
remaining page 계획 생성은 같은 첫 page 원문에서 갈라져 서로를 기다리지 않는다.
따라서 첫 page Backend 전달 실패가 remaining page 수집을 직접 차단하지는 않지만
DagRun 전체는 실패한다. 이번 리팩토링에서 이를 직렬화하거나 합치지 않는다.

### 2.3 빈 pagination

첫 page의 `totalCount`가 0이거나 현재 시작 page 뒤에 남은 page가 없으면 remaining
page plan은 빈 목록이다. Airflow dynamic mapping은 mapped Task instance를 만들지
않고 정상적으로 종료한다. 이를 별도 branch, skip 또는 dummy Task로 바꾸지 않는다.

### 2.4 실패 전파

모든 dependency는 현재 기본 `all_success` 의미를 유지한다.

- collection plan 생성 실패: 나라장터 수집과 page 계획이 시작되지 않음
- 첫 page 수집 실패: 첫 page 전달과 remaining page 계획이 모두 시작되지 않음
- first page Backend 전달 실패: 해당 Task와 DagRun 실패, 별도 remaining 경로는 실행 가능
- remaining page 계획 실패: remaining mapped 경로 실패
- 특정 mapped 나라장터 호출 실패: 해당 mapped instance와 DagRun 실패
- 특정 mapped Backend 전달 실패: 해당 mapped instance와 DagRun 실패

성공한 다른 page 원문은 Backend에 남는다. 재실행 시 snapshot date, page number와
page size로 만든 기존 deterministic request key를 사용하며, 중복 판단은 Backend
ingest 계약에 맡긴다.

## 3. 제안 구조

```text
dags/
  nara_industry_master_sync.py

plugins/mate_pipelines/
  industry_master/
    __init__.py
    sync_flow.py
    sync_runtime.py

  backend/
    client.py                    # 기존 Backend HTTP 계약 유지

  nara/
    airflow_config.py            # 기존 Nara pool/retry 정책 유지
    client.py                    # 기존 나라장터 HTTP 계약 유지
    industry_payloads.py         # 기존 원문/pagination 계약 유지
    keys.py                      # 기존 request key 계약 유지
```

의존 방향은 다음으로 고정한다.

```text
DAG entry
  -> industry_master.sync_flow
       -> industry_master.sync_runtime
            -> backend.client
            -> nara.industry_payloads
            -> runtime_config
```

금지할 역방향은 다음과 같다.

- runtime이 flow 또는 DAG entry를 import
- Backend/Nara 계층이 industry master flow/runtime을 import
- module global에서 params, 환경 변수, source payload 또는 page plan을 계산
- runtime이 Airflow decorator, dependency 또는 dynamic mapping을 생성
- flow가 endpoint URL, auth token, 나라장터 payload JSON 또는 로그 field를 직접 조립

## 4. 파일별 책임

### 4.1 DAG entry

`dags/nara_industry_master_sync.py`에는 다음만 둔다.

- `DAG` 선언
- DAG metadata와 params
- DAG context 안의 `build_industry_master_flow()` 호출

보존할 metadata는 다음과 같다.

| 항목 | 현재 값 |
|---|---|
| DAG ID | `nara_industry_master_sync` |
| description | `Collect Nara industry master raw pages and send them to mate-backend.` |
| start date | `2026-01-01`, `Asia/Seoul` |
| schedule | `20 3 * * *` |
| catchup | `False` |
| owner | `mate-pipelines` |
| DAG default retries | `1` |
| params | `snapshot_date=""`, `page_no=1`, `num_of_rows=""` |
| tags | `mate`, `nara`, `industry-master` |

현재 명시하지 않은 `max_active_runs`, DAG timeout과 concurrency 값은 새로 추가하지
않는다.

### 4.2 Industry master flow

`industry_master/sync_flow.py`는 Airflow orchestration만 소유한다.

- 6개 `@task` 선언과 기존 Task ID
- `get_current_context()`에서 params와 logical date snapshot 획득
- remaining page 수집·전달의 dynamic task mapping
- 기존 6개 dependency 조립
- 나라장터 호출 Task에 기존 `build_nara_http_task_kwargs()` 적용

Task wrapper는 Airflow context 또는 Task 입력을 runtime 함수에 전달하고 결과를
그대로 반환한다. HTTP endpoint, environment variable, service key, auth token,
payload body와 결과 로그를 직접 조립하지 않는다.

현재 topology가 작고 단일 생명주기이므로 TaskGroup을 새로 만들지 않는다.
TaskGroup prefix가 붙으면 Task ID와 Airflow 운영 이력이 달라지기 때문이다.

### 4.3 Industry master runtime

`industry_master/sync_runtime.py`는 Task 실행 시점의 입력 해석과 외부 실행 경계를
소유한다.

- params와 logical date로 collection plan 생성
- snapshot date, page number와 page size의 현재 validation 유지
- `num_of_rows`가 빈 문자열일 때 환경 변수 fallback 유지
- 나라장터 URL, service key와 timeout 조회
- 기존 `collect_industry_master_source_payload()` 호출
- 기존 remaining page 계획 helper 호출
- Backend ingest URL, timeout과 optional auth token 조회
- 기존 `post_source_payload_to_backend()` 호출
- item count 계산과 현재 결과 로그 field 유지

runtime은 Task가 호출할 때만 환경 변수와 secret을 읽는다. import 시점에는 logger와
상수 정의 외의 runtime 작업을 수행하지 않는다.

현재 숫자 params는 `int(value)` 변환을 사용하므로 Python의 `True == 1` 특성처럼
관대한 입력이 일부 허용될 수 있다. snapshot date도 현재 `pendulum.parse()`가
수용하는 문자열을 KST 날짜로 정규화한다. 이번 구조 리팩토링에서는 validation을
강화하거나 예외 종류와 메시지를 바꾸지 않는다.

### 4.4 기존 저수준 코드

다음 책임은 이동하거나 복제하지 않는다.

- `nara.client.fetch_industry_master_page`: 나라장터 HTTP 요청과 오류 분류
- `nara.industry_payloads.collect_industry_master_source_payload`: 한 page 수집과 원문 envelope 생성
- `nara.industry_payloads.build_remaining_industry_master_page_plans`: `totalCount` 기반 page 계산
- `nara.keys.build_industry_master_request_key`: deterministic request key 생성
- `backend.client.post_source_payload_to_backend`: ingest 호출과 Backend 응답 검증
- `nara.airflow_config.build_nara_http_task_kwargs`: 공용 Nara pool과 retry 정책
- `runtime_config`: 환경 변수와 URL 조립

## 5. Task 입력·출력·저장 계약

| Task ID | 입력 | 출력/XCom | 외부 저장 |
|---|---|---|---|
| `build_industry_collection_plan` | DagRun params, logical date | collection plan dict | 없음 |
| `collect_first_industry_master_page` | collection plan | 원문 envelope dict | 없음 |
| `post_first_industry_source_payload_to_backend` | 첫 page 원문 envelope | Backend ingest result dict | Backend 원문/처리 상태 |
| `build_remaining_industry_page_plans` | collection plan, 첫 page 원문 | remaining page plan 목록 | 없음 |
| `collect_remaining_industry_master_page` | mapped page plan | 원문 envelope dict | 없음 |
| `post_remaining_industry_source_payload_to_backend` | mapped 원문 envelope | Backend ingest result dict | Backend 원문/처리 상태 |

현재 수집 Task의 원문 envelope에는 전체 `payloadJson`이 포함되고 XCom을 통과한다.
Backend 전달 Task도 응답 dict를 XCom에 남긴다. 이는 metadata DB 크기 관점에서 개선
후보지만 Task 결합과 page 계획 입력 계약을 바꾸는 동작 변경이다. MAT-84에서는
그대로 보존한다.

모든 Task의 `do_xcom_push` 기본값, trigger rule과 output shape도 변경하지 않는다.

## 6. 외부 계약과 설정

### 6.1 나라장터

기존 `getIndstrytyBaseLawrgltInfoList` endpoint를 사용한다.

```text
NARA_INDUSTRY_MASTER_URL
NARA_SERVICE_KEY
NARA_INDUSTRY_MASTER_HTTP_TIMEOUT_SECONDS
NARA_INDUSTRY_MASTER_NUM_OF_ROWS
```

나라장터 호출 Task에는 현재 공용 설정을 그대로 적용한다.

- pool: `nara_api`
- priority weight: `1`
- weight rule: `absolute`
- retries: `2`
- retry delay: 1분
- exponential backoff: 사용
- max retry delay: 2분
- execution timeout: 별도 지정 없음

Task-level 나라장터 retry 값이 DAG default retry 1회를 덮어쓴다.

### 6.2 Backend

```http
POST /internal/v1/nara/industry-master/source-payloads/ingest
```

설정은 다음을 사용한다.

```text
MATE_BACKEND_BASE_URL
MATE_BACKEND_HTTP_TIMEOUT_SECONDS
MATE_BACKEND_INGESTION_TOKEN       # optional
```

Backend 전달 Task에는 별도 retry override가 없으므로 DAG default인 retry 1회를
유지한다. 원문 envelope, endpoint와 응답 검증은 변경하지 않는다.

### 6.3 로그

현재 Backend 전달 성공 로그의 의미와 field를 유지한다.

```text
message: industry_source_payload_posted
request_key
operation
page_no
item_count
backend_status
backend_duplicate
```

service key, Backend token과 전체 원문 JSON은 로그에 남기지 않는다. 이번 작업에서
logger 종류나 event code를 새로 도입하지 않는다.

## 7. Schedule, 재실행과 backfill 의미

기본 실행은 매일 KST 03:20이며 `catchup=False`다. 스케줄러가 놓친 과거 날짜를
자동 생성하지 않는다.

수동 실행에서 `snapshot_date`를 지정할 수 있지만, 현재 나라장터 요청 자체에는
날짜 filter가 전달되지 않는다. 이 값은 Backend 추적 metadata와 request key의
snapshot 구분에 사용된다. 따라서 과거 날짜를 지정한다고 그 날짜 당시의 업종
목록을 조회하는 역사적 backfill이 되는 것은 아니다. 이번 리팩토링에서 이 의미를
바꾸거나 실제 backfill 기능을 추가하지 않는다.

같은 snapshot date, page와 page size를 재실행하면 동일한 request key가 생성된다.
Backend의 멱등 접수 계약이 중복 원문 저장과 처리를 방어한다.

## 8. 구현 Slice

### 단일 Slice: `mat-84-industry-master-dag-structure`

이 작업은 하나의 실행 가능한 수직 Slice로 구현한다.

```text
industry master runtime 추출
-> industry master flow 추출
-> DAG entry 축소
-> 이동한 import/patch 경계 최소 정리
-> 전체 실행 가능성 검증
```

중간 Slice로 나누면 기존 DAG 함수와 새 모듈이 동시에 runtime 책임을 소유하거나,
얇은 entry가 아직 존재하지 않는 flow를 참조하게 된다. 6개 Task의 단일 생명주기인
현재 규모에서는 한 번에 완결하는 편이 더 작고 안전하다.

예상 production 변경 파일은 다음과 같다.

```text
dags/nara_industry_master_sync.py
plugins/mate_pipelines/industry_master/__init__.py
plugins/mate_pipelines/industry_master/sync_flow.py
plugins/mate_pipelines/industry_master/sync_runtime.py
```

기존 테스트가 DAG 내부 함수의 global namespace를 patch하고 있으므로 구현 후 실제
호출 경계에 맞춘 최소 fixture 정리가 필요할 수 있다. 구체적인 테스트 시나리오와
테스트 매트릭스는 이 설계에 미리 지정하지 않는다.

## 9. 구현 검증 경계

Implement workflow에서는 신규 테스트 범위를 미리 확정하지 않고 다음 실행 가능성만
확인한다.

- Python source compile
- Airflow 3.2.1에서 전체 DAG import
- 기존 관련 회귀와 전체 회귀 실행
- Docker Compose 설정 해석
- `git diff --check`
- `.agents/bin/workflow check`

Test workflow는 승인 계약, 실제 production code, 기존 테스트와 diff를 독립적으로
분석해 필요한 검증을 결정한다.

## 10. 위험과 후속 작업

### 10.1 보존되는 현재 위험

- 원문 JSON이 XCom을 통과하므로 page 크기에 따라 Airflow metadata DB가 커질 수 있다.
- 나라장터 Task에 execution timeout이 별도로 없어 HTTP client timeout에 의존한다.
- first page Backend 전달과 remaining page 수집이 병렬이어서 일부 page만 Backend에
  남은 실패 실행이 가능하다.
- params의 관대한 숫자 변환과 snapshot date 파싱 규칙을 그대로 유지한다.
- 실제 나라장터와 Backend 통합 실행은 로컬 mock 회귀만으로 완전히 증명되지 않는다.

이 항목들은 MAT-84에서 조용히 수정하지 않는다.

### 10.2 MAT-19에 남기는 범위

- 모든 page 수집 성공을 기준으로 한 snapshot 완료 확정
- 신규·변경 업종 감지와 결과 요약
- 일부 page 실패 시 누락 업종 비활성화 방지
- 전체 snapshot 성공 후 missing/inactive 판단
- 운영 알림과 재수집 정책

## 11. Wiki Update Check

이번 작업은 기존 topology와 계약을 보존하는 코드 배치 변경이다. 장기 도메인 정책,
Backend 계약, 운영 장애 대응 또는 재사용 원칙을 새로 확정하지 않으므로 ADR,
architecture, domain, lesson 문서를 수정하지 않는다. MAT-84 Linear scope와 이 승인
계획으로 추적한다.

## 12. 완료 조건

- DAG entry가 metadata와 `build_industry_master_flow()` 호출만 소유한다.
- flow와 runtime의 의존 방향이 계획과 일치한다.
- 6개 Task ID와 6개 dependency가 유지된다.
- schedule, params, retries, `nara_api` pool, priority, XCom과 실패 전파가 유지된다.
- 빈 remaining page mapping이 정상 종료된다.
- DAG import 시 외부 호출, secret 조회와 환경 설정 검증이 발생하지 않는다.
- Backend, 나라장터 저수준 계약과 MAT-19 정책은 변경하지 않는다.
- 사용자 소유 `.agents/bin/workflow`, `.agents/workflows/implement.md` 변경을 건드리지 않는다.
