# MAT-82 면허제한 대상 DAG 구조 리팩토링

```yaml
active_track: MAT-82-license-limit-target-dag-refactor
linear_issue: MAT-82
repository: mate-pipelines
workflow: design
status: approved
readiness: ready
approved_scope:
  - license-limit-target-dag-entry
  - license-limit-target-flow
  - license-limit-target-runtime
```

## 0. 승인된 결정

`nara_bid_notice_license_limit_target_sync`의 실행 동작은 바꾸지 않고, 현재 하나의
307줄 DAG 파일에 섞여 있는 다음 책임을 면허제한 기능 패키지로 재배치한다.

```text
DAG metadata와 최상위 graph 조립
Airflow task와 dynamic task mapping
DAG Run params 해석
환경 설정과 Backend 대상 조회
나라장터 면허제한 단건 page 수집
Backend 원문 전달과 결과 로그
공고별 remaining page 계산
```

이 DAG는 Backend가 이미 저장한 공고 중 보충이 필요한 대상을 조회한 뒤, 공고별
면허제한 API를 호출하는 scheduled target 수집이다. `requestId + triggerGeneration`
claim과 `processingToken` fencing을 사용하는 정식 repair 요청 처리기는 아니다.
따라서 MAT-28/MAT-29에서 다룰 claim/token 기반 repair 계약을 이번 구조
리팩토링에 섞지 않는다.

MAT-79의 `bid_notice_enrichment` 구조는 DAG entry, flow, runtime의 책임 경계를
판단하는 참고 사례로 사용한다. 다만 MAT-79는 `collectionRun`과 Window page
생명주기를 소유하고, 이번 target DAG는 Backend가 선택한 여러 공고를 동적
매핑한다. 서로 다른 수명주기를 범용 factory나 공통 page lifecycle로 강제 통합하지
않는다.

사용자는 동작 보존형 구조 리팩토링의 세부 판단을 설계 에이전트에게 위임했다.
현재 코드와 관련 테스트를 대조한 결과 정책 변경이 필요한 충돌은 없으므로 이
계획을 승인·구현 준비 상태로 확정한다.

## 1. 목적과 비목표

### 1.1 목적

- `dags/nara_bid_notice_license_limit_target_sync.py`에는 DAG ID, 설명, 시작일,
  schedule, catchup, default args, params, tags와 최상위 flow 호출만 남긴다.
- Airflow `@task`, dynamic mapping과 dependency는
  `license_limit/target_flow.py`가 소유한다.
- DAG Run params 검증, 환경 설정 조회, URL 조립, Backend 대상 조회, 나라장터
  호출, Backend 원문 전달과 결과 로그는 `license_limit/target_runtime.py`가
  소유한다.
- 나라장터 request/response와 원문 envelope 계약은 기존
  `nara/license_limit_payloads.py`에 유지한다.
- Backend HTTP request/response 검증은 기존 `backend/client.py`에 유지한다.
- 기존 DAG metadata, 8개 Task ID, 8개 dependency edge, 동적 매핑 단위,
  XCom shape, retry, pool, priority와 실패 전파 계약을 보존한다.
- DAG parse 시 network, DB, 파일 다운로드, secret 조회나 입력값 기반 외부 작업을
  수행하지 않는다.

### 1.2 비목표

- Backend API, DB schema, request/response body 또는 상태 전이 변경
- `collectionRun`, readiness Sensor 또는 operation complete 도입
- MAT-28/MAT-29의 repair request claim, generation, processing token fencing 구현
- 관리자 즉시 재수집 또는 수동 trigger 전용 DAG로 변경
- schedule, catchup, 동시 실행 수, params, timeout, retry, pool 또는 priority 변경
- target 선정 조건, 공고별 pagination 또는 나라장터 endpoint 변경
- XCom에서 원문 JSON 제거 또는 fetch와 Backend 전달을 하나의 Task로 통합
- 구조화 로그 event code나 공통 `execute_remote_call()` 경계 도입
- MAT-79 Window 흐름, 구매품목, 기초금액과 범용 registry/factory로 통합
- 신규 기능, 성능 정책, 운영 알림, backfill 또는 문서 정책 변경

## 2. 현재 구조와 실행 계약

### 2.1 현재 책임 혼합

현재 `dags/nara_bid_notice_license_limit_target_sync.py`는 다음을 모두 직접
소유한다.

- DAG metadata와 params
- 문자열, boolean, 양의 정수 param 변환
- Backend target endpoint와 ingest endpoint 조립
- Backend 대상 조회
- target별 첫 page plan 생성
- 나라장터 공고번호별 면허제한 page 수집
- Backend 원문 전달과 결과 로그
- 첫 page 결과를 기반으로 remaining page plan 생성
- 두 단계 dynamic task mapping과 dependency

저수준 외부 계약은 이미 다음 파일에 분리되어 있다.

```text
backend/client.py
nara/license_limit_payloads.py
nara/airflow_config.py
runtime_config.py
```

이번 작업은 이 코드를 복제하지 않고 DAG에 남은 orchestration과 runtime 책임만
이동한다.

### 2.2 현재 topology

```text
build_license_limit_collection_plan
  -> fetch_license_limit_collection_targets
  -> build_license_limit_target_plans

fetch_license_limit_collection_targets
  -> build_license_limit_target_plans

build_license_limit_target_plans
  -> collect_first_license_limit_source_payload.expand(target_plan)

collect_first_license_limit_source_payload
  -> post_first_license_limit_source_payload_to_backend.expand(source_payload)
  -> build_remaining_license_limit_page_plans

build_remaining_license_limit_page_plans
  -> collect_remaining_license_limit_source_payload.expand(target_plan)
      -> post_remaining_license_limit_source_payload_to_backend.expand(source_payload)
```

Task 수는 8개이고 dependency edge는 8개다. TaskGroup과 Sensor는 없다.

첫 page Backend 전달과 remaining page plan 생성은 서로를 기다리지 않고 같은 첫
page 수집 결과에서 갈라진다. 따라서 첫 page 전달 실패가 remaining page 계획을
직접 차단하지는 않지만 DagRun 전체는 실패한다. 이번 리팩토링에서 이 dependency를
직렬화하거나 합치지 않는다.

### 2.3 빈 대상과 실패 전파

Backend가 빈 target 목록을 반환하면 첫 page mapped Task가 0개로 확장되고,
remaining page 목록도 비어 후속 mapped Task가 생성되지 않는다. 이 실행은 수집할
대상이 없는 정상 실행으로 종료된다. 별도 skip/branch Task를 추가하지 않는다.

모든 dependency는 현재 기본 `all_success` 의미를 유지한다.

- plan 또는 target 조회 실패: 이후 target 수집이 시작되지 않음
- 특정 mapped 나라장터 호출 실패: 해당 mapped 인스턴스와 DagRun 실패
- Backend 원문 전달 실패: 해당 mapped 인스턴스와 DagRun 실패
- 나머지 page 계산 실패: remaining page 경로 실패
- 성공한 다른 mapped 인스턴스의 원문은 Backend 멱등 계약에 따라 보존됨

Airflow Task retry가 재실행되면 동일한 공고번호, 공고차수, page와 page size로
동일한 request key가 만들어진다. Backend ingest의 중복 처리는 기존 request key
계약에 맡긴다.

## 3. 제안 구조

```text
dags/
  nara_bid_notice_license_limit_target_sync.py

plugins/mate_pipelines/
  license_limit/
    __init__.py
    target_flow.py
    target_runtime.py

  backend/
    client.py                         # 기존 저수준 Backend 계약 유지

  nara/
    airflow_config.py                 # 기존 Nara pool/retry 정책 유지
    license_limit_payloads.py         # 기존 Nara/원문/pagination 계약 유지
```

의존 방향은 다음으로 고정한다.

```text
DAG entry
  -> license_limit.target_flow
       -> license_limit.target_runtime
            -> backend.client
            -> nara.license_limit_payloads
            -> runtime_config
```

금지할 역방향은 다음과 같다.

- runtime이 flow 또는 DAG entry를 import
- Backend/Nara client가 license_limit flow/runtime을 import
- module global에서 params, target 목록 또는 source payload를 계산
- runtime이 Airflow dependency나 dynamic mapping을 생성
- flow가 HTTP endpoint, auth header 또는 나라장터 payload JSON을 직접 해석

## 4. 파일별 책임

### 4.1 DAG entry

`dags/nara_bid_notice_license_limit_target_sync.py`에는 다음만 둔다.

- `DAG` 선언
- DAG metadata와 params
- DAG context 안의 `build_target_flow()` 호출

보존할 metadata는 다음과 같다.

| 항목 | 현재 값 |
|---|---|
| DAG ID | `nara_bid_notice_license_limit_target_sync` |
| schedule | `40 3 * * *` |
| start date | `2026-01-01`, `Asia/Seoul` |
| catchup | `False` |
| default owner | `mate-pipelines` |
| default retries | `1` |
| params | `mode`, `business_type`, `limit`, `include_failed`, `only_open`, `from_bid_notice_date`, `to_bid_notice_date`, `num_of_rows` |
| tags | `mate`, `nara`, `bid-notice`, `license-limit` |

현재 명시하지 않은 `max_active_runs`, DAG-level timeout과 concurrency 값도 새로
추가하지 않는다. Airflow 기본값을 계속 사용한다.

### 4.2 Target flow

`license_limit/target_flow.py`는 Airflow orchestration만 소유한다.

- 8개 `@task` 선언과 기존 Task ID
- `get_current_context()`에서 params snapshot 획득
- 첫 page와 remaining page의 dynamic task mapping
- 기존 dependency 조립
- 기존 `build_nara_http_task_kwargs()` 적용

Task wrapper는 params나 Task 입력을 runtime 함수에 전달하고 결과를 그대로
반환한다. endpoint URL, auth token, timeout 환경 변수, 나라장터 request body와
Backend 로그 field를 직접 조립하지 않는다.

기존 topology가 평평하므로 TaskGroup을 새로 만들지 않는다. TaskGroup prefix는
Task ID와 Airflow UI/운영 이력을 바꾸기 때문이다.

### 4.3 Target runtime

`license_limit/target_runtime.py`는 Task 실행 시점의 정책 해석과 외부 경계를
소유한다.

- collection params 정규화와 현재 입력 허용 범위 유지
- `num_of_rows`의 환경 변수 fallback
- Backend target endpoint와 source ingest endpoint 조립
- Backend 대상 목록 조회
- target별 첫 page plan 생성
- target plan의 공고번호·차수 검증
- 나라장터 면허제한 source payload 수집 호출
- Backend source payload 전달
- 현재 형식의 안전한 결과 로그

현재 입력 변환에는 Python 숫자 변환의 관대한 동작이 일부 포함되어 있다. 예를
들어 양의 정수 param은 `int(value)`로 변환되고 boolean param은 현재 허용 token을
사용한다. 이번 리팩토링에서 validation을 강화하거나 오류 유형을 변경하지 않는다.
입력 계약 개선은 별도 기능 변경으로 다룬다.

runtime은 `get_current_context()`, Airflow decorator, dependency 연산과 dynamic
mapping을 사용하지 않는다. Airflow-specific exception으로 새 분류를 만들지 않고
기존 client와 payload helper의 예외를 그대로 전파한다.

### 4.4 기존 저수준 코드

다음 책임은 이동하거나 복제하지 않는다.

- `backend.client.fetch_license_limit_collection_targets`: target API 호출과 응답 목록 검증
- `backend.client.post_source_payload_to_backend`: ingest 호출, CommonResponse와 request key 검증
- `nara.license_limit_payloads.collect_license_limit_source_payload`: 나라장터 단건 호출과 원문 envelope 생성
- `nara.license_limit_payloads.build_remaining_license_limit_page_plans`: 공고별 remaining page 계산
- `nara.airflow_config.build_nara_http_task_kwargs`: Nara pool, retry와 priority 정책
- `runtime_config`: 환경 변수와 URL 조립

`bid_notice_enrichment/license_limit_*`는 Window/Collection Run 흐름 전용이므로 이번
target DAG의 flow/runtime을 그 패키지에 넣지 않는다.

## 5. Task 입력·출력·저장 계약

| Task ID | 입력 | 출력/XCom | 외부 저장 |
|---|---|---|---|
| `build_license_limit_collection_plan` | DagRun params | 정규화된 plan dict | 없음 |
| `fetch_license_limit_collection_targets` | plan | Backend target dict 목록 | 없음 |
| `build_license_limit_target_plans` | target 목록, plan | 공고별 첫 page plan 목록 | 없음 |
| `collect_first_license_limit_source_payload` | mapped target plan | 원문 envelope dict | 없음 |
| `post_first_license_limit_source_payload_to_backend` | mapped 원문 envelope | Backend ingest result dict | Backend 원문/Job |
| `build_remaining_license_limit_page_plans` | 첫 page 원문 envelope 목록 | remaining page plan 목록 | 없음 |
| `collect_remaining_license_limit_source_payload` | mapped remaining plan | 원문 envelope dict | 없음 |
| `post_remaining_license_limit_source_payload_to_backend` | mapped 원문 envelope | Backend ingest result dict | Backend 원문/Job |

현재 첫 page와 remaining page의 원문 envelope에는 `payloadJson`이 포함되고 XCom을
통과한다. 이는 MAT-79의 최신 Window 흐름과 다른 오래된 계약이지만, 제거하려면
Task 결합과 pagination 입력 계약이 바뀐다. 이번 리팩토링에서는 그대로 보존하고
운영 위험으로 명시한다.

## 6. Backend와 나라장터 계약

### 6.1 Backend target 조회

```http
GET /internal/v1/nara/bid-notices/license-limit-collection-targets
```

전달 query:

- `mode`
- `includeFailed`
- `limit`
- 선택적 `businessType`
- 선택적 `onlyOpen`
- 선택적 `fromBidNoticeDate`
- 선택적 `toBidNoticeDate`

응답은 CommonResponse의 `data.items` 목록이며 각 target의 `bidNtceNo`와
`bidNtceOrd`를 첫 page plan에 전달한다. target 선정, 상태 변경과 실패 이력 판단은
Backend 책임이다.

### 6.2 나라장터 면허제한 호출

기존 `getBidPblancListInfoLicenseLimit` 단건 조회를 사용한다.

- 공고번호 `bidNtceNo`
- 공고차수 `bidNtceOrd`
- `pageNo`
- `numOfRows`
- 서비스 키와 timeout

Airflow는 응답을 해석해 도메인 테이블에 쓰지 않고, 추적 metadata와 원문 JSON을
Backend ingest body로 감싼다.

### 6.3 Backend 원문 ingest

```http
POST /internal/v1/nara/bid-notice-license-limits/source-payloads/ingest
```

동일 공고번호·차수·page·page size는 기존 deterministic request key를 사용한다.
Backend가 원문 저장, 공통 Job 생성, 정규화와 멱등 처리를 담당한다. Airflow는
응답의 status와 duplicate 값을 현재 로그 형식으로 남긴다.

## 7. 설정, retry와 운영 동작

### 7.1 환경 변수

기존 이름과 기본값을 유지한다.

| 이름 | 용도 |
|---|---|
| `MATE_BACKEND_BASE_URL` | Backend endpoint base URL, 필수 |
| `MATE_BACKEND_INGESTION_TOKEN` | Backend 인증 token, 선택 |
| `MATE_BACKEND_HTTP_TIMEOUT_SECONDS` | target/ingest timeout, 기본 10초 |
| `NARA_SERVICE_KEY` | 나라장터 인증 key, 필수 |
| `NARA_LICENSE_LIMIT_URL` | 면허제한 endpoint override |
| `NARA_LICENSE_LIMIT_HTTP_TIMEOUT_SECONDS` | 나라장터 timeout, 기본 10초 |
| `NARA_LICENSE_LIMIT_NUM_OF_ROWS` | params가 비어 있을 때 page size, 기본 100 |

환경 변수와 secret은 DAG import가 아니라 각 Task 실행 시점에 읽는다. 서비스 키와
인증 token은 XCom과 로그에 넣지 않는다.

### 7.2 retry, pool과 priority

- 일반 Task: DAG default `retries=1`
- 나라장터 수집 Task 2개: `nara_api` pool
- 나라장터 수집 Task 2개: retry 2회, 1분 delay, exponential backoff,
  최대 delay 2분
- 나라장터 수집 Task 2개: 현재 기본 priority weight 1, absolute weight rule
- execution timeout은 새로 추가하지 않음

Backend client와 나라장터 client의 현재 오류 분류를 바꾸지 않는다. 재시도 가능
여부를 공통 실행기로 재분류하는 변경도 이번 범위에 포함하지 않는다.

### 7.3 schedule과 backfill

이 DAG는 매일 `03:40 KST`에 실행되고 `catchup=False`다. 과거 schedule interval을
자동 생성하지 않는다. 기간 재수집은 현재 params의 mode와 날짜 범위를 사용한
수동 trigger 동작을 유지한다. 별도 Backfill DAG나 claim/token repair 흐름으로
변환하지 않는다.

## 8. 단일 구현 Slice

### Slice: `mat-82-license-limit-target-flow-runtime`

하나의 실행 가능한 수직 Slice로 다음을 함께 완료한다.

1. `license_limit` 기능 패키지와 `__init__.py` 추가
2. Task, mapping, dependency를 `target_flow.py`로 이동
3. params, 환경 설정, 외부 호출과 로그를 `target_runtime.py`로 이동
4. 기존 DAG entry를 metadata와 `build_target_flow()` 호출로 축소
5. 구조 이동으로 깨지는 기존 test patch 경계만 실제 새 호출 위치에 맞게 정리

중간 상태에서 DAG entry가 존재하지 않는 함수나 module을 import하도록 Slice를
나누지 않는다. 이 Slice가 끝나면 scheduler가 DAG를 import하고 기존 8개 Task를
실행할 수 있어야 한다.

## 9. 기본 구현 검증

구현 workflow는 구체적인 신규 test matrix를 선결하지 않는다. 구현 후에는 다음
기본 실행 가능성과 기존 계약 회귀를 확인한다.

- Python source compile
- Airflow 3.2.1 DAG import
- 기존 저장소 test suite
- Docker Compose config 해석
- `git diff --check`
- `.agents/bin/workflow check`

기존 기대값이 승인된 동작 보존 계약과 충돌하면 구현에 맞춰 임의로 약화하지 않고
충돌을 보고한다. 새로운 반례와 테스트 범위 선정은 test workflow가 실제 코드와
diff를 보고 독립적으로 수행한다.

## 10. 로컬 실행과 운영 확인

로컬 Airflow는 기존 runbook대로 `.env`를 준비하고 Docker Compose를 사용한다.
DAG ID와 params가 바뀌지 않으므로 기존 trigger 절차를 유지한다.

```text
nara_bid_notice_license_limit_target_sync
```

운영 전 확인할 항목은 다음과 같다.

- 기존 schedule이 동일한 시각으로 로드되는지
- `nara_api` pool이 두 나라장터 mapped Task에 유지되는지
- 빈 target 실행이 정상 종료되는지
- 외부 오류가 기존 Task와 DagRun 실패 상태로 전파되는지
- 로그에 서비스 키, 인증 token, 원문 JSON이 노출되지 않는지

## 11. 위험과 후속 범위

### 11.1 원문 XCom

현재 구조는 나라장터 원문 envelope를 collect Task에서 post Task로 전달하므로 큰
원문 JSON이 Airflow metadata DB의 XCom에 저장될 수 있다. 제거하려면 수집과 전달
Task를 합치고 remaining page 계산용 작은 결과를 별도로 정의해야 한다. 이는
topology와 retry 단위 변경이므로 MAT-82에서 수행하지 않는다.

### 11.2 정식 repair fencing 부재

이 DAG는 Backend target 목록을 조회하지만 대상 snapshot, claim generation 또는
processing token으로 실행 소유권을 선점하지 않는다. 같은 target이 겹치는 실행에
포함될 수 있으며 최종 결과 확정도 별도 repair 요청 상태로 fencing되지 않는다.
이는 기존 기능의 한계이며 MAT-28/MAT-29에서 별도 설계한다.

### 11.3 로그와 외부 오류 경계

현재 Backend 전달 성공 로그는 일반 logger 문자열 형식을 사용하고, 외부 호출은
MAT-79의 공통 task execution 경계를 사용하지 않는다. 구조 리팩토링 중 이를 함께
바꾸면 retry와 관측 계약이 달라질 수 있으므로 그대로 둔다.

### 11.4 실제 외부 통신

로컬 compile, DAG import와 mock 기반 회귀만으로 실제 나라장터/Backend 네트워크,
인증과 운영 metadata DB 상태까지 증명할 수 없다. 운영 배포 전 실제 설정을 사용한
제한적 smoke run이 남는다.

## 12. Wiki Update Check

이번 작업은 기존 동작의 코드 배치만 바꾸며 새 도메인 정책, Backend 계약, 운영
결정이나 반복 가능한 장애 교훈을 만들지 않는다. 따라서 mate-docs의 ADR, domain,
architecture, lesson 문서는 수정하지 않는다. 코드와 현재 구현 계획만 갱신한다.

## 13. 완료 조건

- DAG entry가 metadata와 최상위 flow 호출만 소유한다.
- flow가 기존 Task, mapping과 dependency를 동일한 ID로 생성한다.
- runtime이 params, 환경 설정, 외부 호출과 결과 로그를 소유한다.
- 기존 schedule, retries, pool, priority, XCom과 빈 target 동작이 유지된다.
- MAT-28/MAT-29 기능이나 범용 factory가 추가되지 않는다.
- DAG import 시 외부 side effect가 없다.
- Backend/Nara 저수준 client 계약이 중복 구현되지 않는다.
- 구현 기본 검증과 독립 test/review workflow를 진행할 수 있는 상태다.
