# MAT-81 구매품목 Manual DAG 구조 리팩토링

```yaml
active_track: MAT-81-purchase-item-manual-dag-refactor
linear_issue: MAT-81
repository: mate-pipelines
workflow: design
status: approved
readiness: ready
approved_scope:
  - purchase-item-manual-dag-entry
  - purchase-item-manual-flow
  - purchase-item-manual-runtime
```

## 0. 승인된 결정

`nara_bid_notice_purchase_item_manual`의 실행 동작은 바꾸지 않고, 현재 하나의
421줄 DAG 파일에 섞여 있는 다음 책임을 구매품목 기능 패키지로 재배치한다.

```text
DAG metadata와 최상위 graph 조립
Airflow task와 sensor 정의 및 dependency
환경 설정과 Backend·나라장터 호출
processingToken fencing
readiness·terminal 상태 판단
구조화 로그와 실패 보고
```

현재 Manual DAG는 하나의 관리자 요청을 처리하는 trigger-only DAG이며 TaskGroup이나
dynamic task mapping을 사용하지 않는다. 따라서 이번 리팩토링에서도 새 TaskGroup이나
mapping을 만들지 않는다. 새 group prefix는 기존 Task ID를 변경하고 운영 이력과
관측 계약을 깨뜨리므로 도입하지 않는다.

MAT-79의 자동 구매품목 흐름과 MAT-80의 기초금액 flow/runtime 구조는 책임 경계를
판단하는 참고 사례로만 사용한다. 구매품목 Manual은 Backend가 생성한 단일 요청을
`requestId + triggerGeneration`으로 선점하고 `processingToken`으로 결과를 확정하는
별도 수명주기를 갖는다. 이를 자동 Window 흐름이나 기초금액 흐름과 플래그 기반
factory로 합치지 않는다.

사용자는 동작 보존형 구조 리팩토링의 세부 판단을 설계 에이전트에게 위임했다.
현재 코드와 Linear MAT-81을 대조한 결과 정책 변경이 필요한 충돌은 없으므로 이
계획을 승인·구현 준비 상태로 확정한다.

## 1. 목적과 비목표

### 1.1 목적

- `dags/nara_bid_notice_purchase_item_manual.py`에는 DAG ID, 설명, 시작일,
  schedule, catchup, max active runs, default args, tags와 최상위 flow 호출만 남긴다.
- Airflow `@task`, `@task.sensor`, current context 해석과 dependency는
  `purchase_item/manual_flow.py`가 소유한다.
- 환경 설정 조회, URL 조립, Backend claim/readiness/complete/failure 호출,
  나라장터 단건 수집 실행, 구조화 로그와 오류 변환은
  `purchase_item/manual_runtime.py`가 소유한다.
- 나라장터·Backend 저수준 request/response 검증은 기존
  `nara.purchase_item_payloads`, `backend.purchase_item_client`에 유지한다.
- 자동·수동 흐름이 실제로 공유하는 공고번호별 페이지 수집과 원문 전달은 기존
  `purchase_item_automatic.sync_unresolved_purchase_item_target()`를 재사용한다.
- 기존 DAG metadata, task graph, Task ID, XCom shape, retry, pool, priority,
  sensor, terminal 처리와 processing token fencing 계약을 보존한다.
- DAG parse 시 network, DB, 파일 다운로드, secret 조회와 입력값 기반 graph 생성을
  하지 않는다.

### 1.2 비목표

- Backend API, DB schema, request/response body 또는 상태 전이 변경
- 나라장터 endpoint, 조회 조건, pagination 또는 실패 분류 변경
- schedule, 동시 실행 수, timeout, retry 횟수, backoff, pool 또는 priority 변경
- MAT-79의 자동 Window·보완 대상 흐름 재구성
- Manual DAG에 TaskGroup, dynamic mapping 또는 pending-request batch 처리 추가
- 기초금액·면허제한 Manual 흐름과 범용 YAML/registry/feature-flag factory 통합
- `purchase_item_automatic.py`의 이름 변경이나 자동 흐름까지 포함한 패키지 재편
- Backfill 또는 관리자 화면 변경
- 신규 기능, 성능 정책 또는 운영 알림 추가
- test workflow가 독립적으로 판단해야 할 구체 테스트 시나리오 선결

## 2. 현재 구조

### 2.1 파일 책임 혼합

현재 `dags/nara_bid_notice_purchase_item_manual.py`는 421줄이며 다음을 모두 직접
소유한다.

- DAG metadata와 task graph
- DAG Run conf 검증
- Backend URL과 readiness URL 조립
- Backend claim, complete, failure 호출
- 나라장터 공고번호별 구매품목 수집 실행
- 환경 변수와 timeout 해석
- readiness 상태 판단
- terminal 응답 판단
- Airflow metadata DB의 task state와 XCom 조회
- orchestration failure 보고와 ownership conflict 처리
- 구조화 로그 context 생성

저수준 HTTP 계약과 원문 envelope 생성은 이미 다음 파일에 분리되어 있다.

```text
backend/purchase_item_client.py
nara/purchase_item_payloads.py
purchase_item_automatic.py
task_execution.py
pipeline_logging.py
runtime_config.py
```

이번 작업은 이 기존 계약을 복제하지 않고 DAG에 남은 orchestration과 runtime
책임만 분리한다.

### 2.2 현재 실행 topology

```text
resolve_request_id
  -> claim_manual_request
      -> collect_and_post_direct_pages
          -> wait_for_purchase_item_readiness
              -> complete_manual_request
                  -> assert_manual_terminal_status

resolve_request_id ------------------------------+
claim_manual_request ----------------------------+
collect_and_post_direct_pages -------------------+
wait_for_purchase_item_readiness ----------------+--> finalize_manual_orchestration_failure
complete_manual_request -------------------------+    trigger_rule=all_done
assert_manual_terminal_status -------------------+
```

`finalize_manual_orchestration_failure`는 정상 성공 경로의 마지막 task가 아니라,
필수 task 중 하나가 실패했을 때 Backend의 Manual 요청을 terminal failure로
확정하기 위한 관측·복구 경계다. 모든 필수 task가 성공했거나 Backend가 이미
terminal 결과를 반환했다면 중복 failure를 보고하지 않는다.

## 3. 제안 구조

```text
dags/
  nara_bid_notice_purchase_item_manual.py

plugins/mate_pipelines/
  purchase_item/
    __init__.py
    manual_flow.py
    manual_runtime.py

  backend/
    purchase_item_client.py        # 기존 저수준 Backend 계약 유지

  nara/
    purchase_item_payloads.py      # 기존 나라장터·원문 계약 유지

  purchase_item_automatic.py       # 기존 자동·수동 공고번호별 수집 helper 유지
```

의존 방향은 다음으로 고정한다.

```text
DAG entry
  -> purchase_item.manual_flow
       -> purchase_item.manual_runtime
            -> purchase_item_automatic
            -> backend.purchase_item_client
            -> nara.purchase_item_payloads
            -> task_execution / pipeline_logging / runtime_config
```

금지할 역방향은 다음과 같다.

- runtime이 flow 또는 DAG를 import
- Backend/Nara client가 purchase_item flow/runtime을 import
- `purchase_item_automatic`이 Manual request claim이나 Airflow task state를 소유
- module global에 claim context 또는 processing token 저장

## 4. 파일별 책임

### 4.1 DAG entry

`dags/nara_bid_notice_purchase_item_manual.py`에는 다음만 둔다.

- `DAG` 선언
- `dag_id`, description, start date, schedule, catchup, max active runs
- default args와 tags
- DAG context 안의 `build_manual_flow()` 호출

보존할 metadata는 다음과 같다.

| 항목 | 값 |
|---|---|
| DAG ID | `nara_bid_notice_purchase_item_manual` |
| schedule | `None` |
| catchup | `False` |
| max active runs | `4` |
| start date timezone | `Asia/Seoul` |
| default retries | `1` |
| tags | `mate`, `nara`, `bid-notice`, `purchase-item`, `manual` |

DAG import 시 `build_manual_flow()`는 task 객체와 정적 dependency만 생성한다.
환경 변수, DAG Run conf, Backend, 나라장터와 Airflow metadata DB는 task 실행
시점에만 읽는다.

### 4.2 Manual flow

`purchase_item/manual_flow.py`는 Airflow orchestration만 소유한다.

- `@task`와 `@task.sensor` 선언
- task ID와 task-level Airflow 설정
- `get_current_context()`로 DAG Run conf와 TaskInstance 획득
- finalizer가 관찰할 task state와 XCom 획득
- task dependency 구성
- runtime 결과를 `PokeReturnValue`로 변환

flow는 Backend endpoint, HTTP body, 환경 변수 이름, 구조화 로그 field 조합과
나라장터 payload 생성 규칙을 직접 알지 않는다. 각 task wrapper는 필요한 Airflow
context만 추출하고 runtime 함수에 명시적인 인자로 전달한다.

현재 topology에는 TaskGroup과 mapping이 없으므로 `build_manual_flow()`도 평평한
Task ID를 그대로 생성한다. 향후 여러 수동 요청을 한 DagRun에서 처리하는 정책이
별도로 승인되기 전에는 mapped TaskGroup으로 바꾸지 않는다.

### 4.3 Manual runtime

`purchase_item/manual_runtime.py`는 Manual 실행의 외부 경계와 정책 해석을 소유한다.

- DAG Run conf의 `requestId`, `triggerGeneration` 값 검증
- Backend base URL과 request/readiness endpoint 조립
- Backend timeout과 ingestion token 조회
- claim API 호출과 source operation 정합성 확인
- claim context에서 단건 target과 collection context 생성
- `sync_unresolved_purchase_item_target()` 실행
- readiness API 호출과 pending/failed/missing/ready 상태 판단
- complete API 호출과 terminal 결과 반환
- terminal status 검증
- orchestration failure API 호출
- ownership conflict만 멱등 종료하고 다른 오류는 전파
- Manual 구조화 로그 context 생성

runtime은 Airflow decorator, DAG 생성, dependency 연산과 TaskGroup을 만들지 않는다.
Airflow의 명시적 비재시도 실패가 필요한 계약 오류는 기존과 동일하게
`AirflowFailException`으로 변환할 수 있으나, task state와 XCom을 직접 조회하지
않는다.

### 4.4 기존 공용 코드

다음 책임은 이번 작업에서 이동하거나 복제하지 않는다.

- `backend.purchase_item_client`: Backend HTTP 요청·응답 body와 UUID/status 검증
- `nara.purchase_item_payloads`: 업무 유형별 endpoint와 원문 envelope 계약
- `purchase_item_automatic`: 공고번호별 첫 page, remaining page, 원문 전달과
  나라장터 최종 실패 결과 보고
- `nara.airflow_config`: `nara_api` pool과 공통 나라장터 retry 정책
- `task_execution`: retryable/non-retryable 외부 오류 처리와 공통 로그 실행 경계
- `pipeline_logging`: event code와 허용된 구조화 로그 field

Manual runtime은 기존 helper를 조합하며 같은 HTTP 계약을 다시 구현하지 않는다.

## 5. Task 계약

### 5.1 `resolve_request_id`

입력:

- `dag_run.conf.requestId`
- `dag_run.conf.triggerGeneration`

동작:

- conf가 object인지 확인한다.
- 두 값을 boolean이 아닌 양의 정수로 검증한다.

출력 XCom:

```json
{
  "requestId": 7,
  "triggerGeneration": 3
}
```

저장:

- Airflow metadata DB의 작은 제어 XCom만 사용한다.

### 5.2 `claim_manual_request`

입력:

- `resolve_request_id`의 control XCom

동작:

- Backend claim endpoint에 `triggerGeneration`을 전달한다.
- `requestId`와 generation echo, `MANUAL_REPAIR`, `PURCHASE_ITEM`, 업무 유형,
  source operation과 UUID token 계약은 기존 client가 검증한다.
- claim 성공 시 응답의 업무 유형에 맞는 나라장터 source operation을 한 번 더
  현재 source config와 대조한다.

출력 XCom:

- 미선점: `requestId`, `triggerGeneration`, `claimed=false`
- 선점: 위 값과 collection run, target, 공고, 업무 유형, request key,
  `processingToken`

Backend 저장:

- 요청 claim과 processing token 소유권은 Backend가 확정한다.

### 5.3 `collect_and_post_direct_pages`

입력:

- claim context XCom

동작:

- 미선점이면 외부 호출 없이 종료한다.
- 선점이면 Backend가 확정한 공고번호, 차수, 업무 유형과 direct request key로
  물품 또는 용역 구매품목 API를 조회한다.
- 첫 page의 `totalCount`로 page 수를 계산하고 같은 task 실행 안에서 remaining
  page를 순차 처리한다.
- 각 page 원문에는 Manual request ID와 processing token을 포함해 Backend에
  전달한다.
- 나라장터 호출이 Airflow retry까지 최종 실패하면 같은 request ID와 token을
  포함한 target failure 결과를 Backend에 보고한다.

출력:

- `do_xcom_push=False`; 원문 JSON이나 Backend 응답을 Airflow metadata DB에
  저장하지 않는다.

Airflow 실행 정책:

| 항목 | 값 |
|---|---|
| pool | `nara_api` |
| priority weight | `100` |
| weight rule | `absolute` |
| retries | `2` |
| retry delay | 1분 |
| exponential backoff | 활성 |
| max retry delay | 2분 |
| execution timeout | 30분 |

### 5.4 `wait_for_purchase_item_readiness`

입력:

- claim context XCom

동작:

- 미선점이면 즉시 완료한다.
- 선점이면 같은 collection run의 `PURCHASE_ITEM` readiness를 조회한다.
- failed payload가 있으면 즉시 실패한다.
- pending payload가 있으면 아직 완료되지 않은 sensor 결과를 반환한다.
- missing target이 있으면 대기로 숨기지 않고 불일치로 실패한다.
- pending, failed, missing이 없고 `readyToComplete=true`일 때만 완료한다.
- 나머지 조합은 Backend readiness 계약 모순으로 실패한다.

Sensor 정책:

| 항목 | 값 |
|---|---|
| mode | `reschedule` |
| poke interval | 60초 |
| timeout | 30분 |
| soft fail | `False` |

### 5.5 `complete_manual_request`

입력:

- claim context XCom

동작:

- 미선점이면 `NOT_CLAIMED` control result를 반환한다.
- 선점이면 Manual request ID와 claim에서 받은 동일한 processing token으로
  Backend complete endpoint를 호출한다.

출력 XCom:

- 미선점 control result 또는 Backend terminal response

### 5.6 `assert_manual_terminal_status`

입력:

- complete 결과 XCom

동작:

- `NOT_CLAIMED`, `SUCCEEDED`, `NO_DATA`는 성공으로 종료한다.
- `FAILED`는 Backend가 failure를 확정한 정상적인 terminal 응답이지만 Airflow
  DagRun은 실패해야 하므로 `AirflowFailException`을 발생시킨다.
- 미지원 status는 계약 오류로 실패한다.

Airflow 실행 정책:

- retries `0`
- `do_xcom_push=False`

### 5.7 `finalize_manual_orchestration_failure`

입력:

- 직접 task argument는 없다.
- TaskInstance에서 현재 run의 필수 terminal task state, claim XCom과 complete
  XCom을 읽는다.

동작:

- readiness, complete, terminal assertion이 모두 성공하면 종료한다.
- claim이 없거나 미선점이면 종료한다.
- complete 결과가 이미 `SUCCEEDED`, `NO_DATA`, `FAILED`면 Backend가 terminal
  authority를 갖고 있으므로 중복 failure를 보고하지 않는다.
- 그 밖의 orchestration 실패는 claim의 request ID와 동일 processing token으로
  Backend failure endpoint를 호출한다.
- Backend가 409 ownership conflict를 반환하면 오래된 worker가 소유권을 잃은
  정상 fencing 결과로 로그를 남기고 종료한다.
- ownership conflict 이외 오류는 숨기지 않고 전파한다.

Airflow 실행 정책:

- trigger rule `all_done`
- retries `0`
- `do_xcom_push=False`
- resolve, claim, collect, readiness, complete, terminal assertion 모두를 upstream으로
  유지한다.

## 6. processingToken fencing 계약

Manual request의 실행 권한은 Backend claim 응답의 `processingToken`이 증명한다.

```text
requestId + triggerGeneration
  -> Backend conditional claim
  -> processingToken 발급
  -> 각 원문 page에 manualCollectionRequestId + manualProcessingToken 전달
  -> complete 또는 orchestration failure에도 같은 token 전달
```

보존 원칙:

- token은 claim context XCom에서 task argument로 명시적으로 전달한다.
- token을 module global, Airflow Variable, 환경 변수 또는 별도 cache에 저장하지 않는다.
- 구조화 로그와 오류 메시지에 token을 기록하지 않는다.
- 이전 generation이나 오래된 worker가 token을 가지고 도착해도 Backend가 conditional
  update로 결과 반영을 거부할 수 있어야 한다.
- ownership conflict는 orchestration failure의 늦은 보고에서만 멱등 종료한다.
  claim, 원문 접수와 complete의 다른 계약 오류를 ownership loss로 넓게 숨기지 않는다.

## 7. Backend와 나라장터 API 계약

### 7.1 Backend

| 목적 | Method / Path | 주요 입력 |
|---|---|---|
| Manual claim | `POST /internal/v1/nara/purchase-item-collection-requests/{requestId}/claim` | `triggerGeneration` |
| 원문 접수 | `POST /internal/v1/nara/bid-notice-purchase-items/source-payloads` | 원문 envelope, target ID, Manual request ID/token |
| 나라장터 최종 실패 보고 | `POST /internal/v1/nara/bid-notice-purchase-items/collection-failures` | target, request key, safe error, Manual request ID/token |
| readiness | `GET /internal/v1/nara/collection-runs/{collectionRunId}/operations/PURCHASE_ITEM/readiness` | run ID |
| Manual complete | `POST /internal/v1/nara/purchase-item-collection-requests/{requestId}/complete` | Manual processing token |
| orchestration failure | `POST /internal/v1/nara/purchase-item-collection-requests/{requestId}/failure` | token, safe error code/message |

HTTP body와 response 검증은 기존 Backend client가 소유한다. Manual runtime은 endpoint를
조립하고 `execute_remote_call()`을 통해 호출하며 body validation을 복제하지 않는다.

### 7.2 나라장터

Backend claim의 `businessType`으로 기존 source config를 선택한다.

| businessType | source operation |
|---|---|
| `GOODS` | `getBidPblancListInfoThngPurchsObjPrdct` |
| `SERVICE` | `getBidPblancListInfoServcPurchsObjPrdct` |

공고번호별 `inqryDiv=2` 조회, page 번호, page 크기, request key와 원문 envelope 규칙은
`nara.purchase_item_payloads`를 그대로 사용한다.

## 8. 설정과 secret

task 실행 시에만 다음 설정을 읽는다.

| 설정 | 성격 |
|---|---|
| `MATE_BACKEND_BASE_URL` | 필수 Backend base URL |
| `MATE_BACKEND_INGESTION_TOKEN` | 선택 Bearer token |
| `MATE_BACKEND_HTTP_TIMEOUT_SECONDS` | Backend timeout, 기본 10초 |
| `NARA_SERVICE_KEY` | 필수 나라장터 service key |
| `NARA_GOODS_PURCHASE_ITEM_URL` | 물품 구매품목 endpoint override |
| `NARA_SERVICE_PURCHASE_ITEM_URL` | 용역 구매품목 endpoint override |
| `NARA_PURCHASE_ITEM_NUM_OF_ROWS` | page 크기, 기본 999 |
| `NARA_PURCHASE_ITEM_TIMEOUT_SECONDS` | 나라장터 timeout, 기본 10초 |

`nara_api` pool 정책은 기존 `nara.airflow_config`를 사용한다. service key, ingestion
token, 원문 JSON과 processing token은 로그에 남기지 않는다.

## 9. retry, 중복, 장애 복구

### 9.1 retry와 멱등성

- DAG 기본 retry `1`을 유지한다.
- 나라장터를 호출하는 collect task는 공통 나라장터 정책의 retry `2`와 지수
  backoff를 유지한다.
- Backend client와 task execution helper의 retryable/non-retryable 분류를 변경하지
  않는다.
- 같은 page는 Backend가 발급한 direct request key에 page 번호를 붙인 결정적
  request key를 사용한다.
- Backend 원문 접수와 실패 보고의 멱등성 계약을 유지한다.

### 9.2 Worker 중단과 오래된 실행

- task retry나 DagRun 재실행 시 Backend claim이 동일 request generation의 소유권을
  판정한다.
- 미선점 응답은 나라장터 호출과 terminal 변경 없이 정상 종료한다.
- processing token이 바뀐 뒤 도착한 이전 worker의 결과는 Backend fencing이 거부한다.
- readiness는 Backend processing Job이 terminal이 될 때까지 reschedule 방식으로
  worker slot을 반납한다.
- orchestration failure finalizer는 task failure를 Backend 요청 상태와 연결하되 이미
  terminal인 요청을 덮어쓰지 않는다.

### 9.3 Backfill

이 DAG는 관리자 단건 복구 전용이며 schedule과 catchup이 없다. 시간 window backfill,
자동 누락 탐지와 batch pending-request 처리는 이 DAG의 책임이 아니다.

## 10. XCom과 저장 경계

Airflow metadata DB에는 orchestration에 필요한 작은 제어 데이터만 저장한다.

| Task | XCom |
|---|---|
| resolve | request ID, trigger generation |
| claim | claim 여부와 선점된 control context/token |
| collect | 없음 |
| readiness | sensor control result |
| complete | terminal control result |
| assert | 없음 |
| finalizer | 없음 |

나라장터 원문 JSON은 task 메모리에서 Backend 원문 API로 전달하며 XCom에 저장하지
않는다. 도메인 데이터와 Manual request 상태, target 결과, processing Job 상태는
Backend가 소유한다. Airflow는 application DB에 직접 쓰지 않는다.

## 11. 구현 Slice

### 단일 Slice: `purchase-item-manual-flow-runtime`

하나의 실행 가능한 수직 Slice로 다음을 함께 완료한다.

1. `purchase_item` 패키지와 `manual_flow.py`, `manual_runtime.py`를 추가한다.
2. DAG의 task/sensor/dependency를 동일 ID와 동일 graph로 flow builder에 이동한다.
3. 환경 설정, Backend·나라장터 실행, 로그와 상태 판단을 runtime으로 이동한다.
4. flow finalizer는 Airflow task state와 XCom만 읽고, 실제 failure 보고와 ownership
   conflict 처리는 runtime에 위임한다.
5. DAG 파일을 metadata와 `build_manual_flow()` 호출 중심으로 축소한다.
6. 기존 저수준 client와 shared direct collection helper는 재사용하고 불필요한
   공통 factory를 만들지 않는다.

이 작업은 파일 이동 순서만 따로 완료할 수 없다. runtime만 옮기면 기존 DAG에 중복
wrapper가 남고, flow만 옮기면 외부 호출 코드가 다시 flow에 집중된다. 단일 DAG의
정적 graph이므로 두 책임과 DAG entry를 한 Slice에서 함께 연결해야 각 완료 시점이
import 가능하고 실행 가능한 상태가 된다.

## 12. 구현 검증 경계

설계 문서에서는 test workflow가 판단할 반례나 테스트 목록을 선결하지 않는다.
구현 단계는 동작을 새로 증명하는 테스트 설계가 아니라 구조 이동 후 저장소가 실행
가능한지 확인한다.

- Python source compile 성공
- Airflow 3.2.1 DagBag import error 없음
- DAG ID, schedule, task ID, dependency와 task-level 설정 보존
- parse-time network, DB, download, secret 조회 없음
- 기존 repository 회귀 실행 결과 확인
- Docker Compose 설정 해석 성공
- `git diff --check`와 workflow check 통과

동작 기대값과 충돌하는 기존 테스트가 있으면 production 계약을 테스트에 맞춰
되돌리지 않는다. test workflow가 승인 계획과 실제 diff를 독립적으로 판단한다.

## 13. 로컬 실행

필수 전제:

```text
Airflow 3.2.1 환경 실행
Mate Backend 실행
NARA_SERVICE_KEY 설정
MATE_BACKEND_BASE_URL 설정
nara_api pool 초기화
Backend에 해당 Manual request 존재
```

Backend의 정상 trigger 경로를 우선 사용한다. DAG를 직접 확인해야 할 때는 Backend가
발급한 현재 generation과 일치하는 값을 사용한다.

```bash
airflow dags trigger nara_bid_notice_purchase_item_manual \
  --conf '{"requestId": 7, "triggerGeneration": 3}'
```

임의 ID나 오래된 generation은 claim되지 않을 수 있으며 이는 정상 fencing 결과다.
로컬 runbook의 기존 DAG 이름과 실행 전제는 구조 리팩토링으로 바뀌지 않는다.

## 14. 운영 전환 고려사항

- Airflow UI에서 기존 DAG와 Task ID 이력이 끊기지 않아야 한다.
- Manual 요청은 schedule이 아니라 Backend trigger로만 시작한다.
- `max_active_runs=4`와 `nara_api` pool 제한을 함께 유지한다.
- collect task 하나가 대상의 전체 page를 순차 처리하는 현재 실행 시간을 보존한다.
- sensor는 `reschedule`로 worker를 장시간 점유하지 않는다.
- finalizer가 Backend failure 보고에 실패하면 DagRun 실패를 숨기지 않는다.
- 409 ownership conflict만 오래된 실행의 정상 종료로 취급한다.
- token, service key, 원문 JSON과 전체 endpoint query는 로그에 노출하지 않는다.

## 15. 예상 변경 파일

신규:

- `plugins/mate_pipelines/purchase_item/__init__.py`
- `plugins/mate_pipelines/purchase_item/manual_flow.py`
- `plugins/mate_pipelines/purchase_item/manual_runtime.py`

수정:

- `dags/nara_bid_notice_purchase_item_manual.py`
- `implementation_plan.md`

구조 이동에 따른 import 경로 정합성이 필요한 경우에만 기존 테스트의 import/fixture가
후속 workflow에서 조정될 수 있다. 다음 파일은 동작 계약의 원천이므로 이번
리팩토링에서 수정하지 않는 것을 기본으로 한다.

- `plugins/mate_pipelines/backend/purchase_item_client.py`
- `plugins/mate_pipelines/nara/purchase_item_payloads.py`
- `plugins/mate_pipelines/purchase_item_automatic.py`
- `README.md`
- `docs/nara-local-runbook.md`
- `.env.example`
- `docker-compose.yaml`

사용자 소유 변경인 다음 파일은 절대 수정하거나 되돌리지 않는다.

- `.agents/bin/workflow`
- `.agents/workflows/implement.md`

## 16. 남은 위험

### 16.1 Runtime 분리 후 patch 위치 변경

기존 일부 테스트가 task callable의 module global을 직접 patch한다. runtime 분리 후
patch 대상 모듈이 달라질 수 있다. 이는 production 동작 변화가 아니라 내부 경계가
명확해진 결과이며, 테스트가 DAG 파일 내부 구현에 과도하게 결합돼 있었는지는 test
workflow가 독립적으로 판단한다.

### 16.2 Task state 관측

failure finalizer는 Airflow metadata DB의 task state와 XCom에 의존한다. 이 코드를
runtime으로 숨기면 Airflow orchestration 책임이 섞이므로 state/XCom 획득은 flow에
남겨야 한다. 반대로 Backend failure HTTP 호출은 runtime에 둬야 한다.

### 16.3 자동·수동 helper 경계

`purchase_item_automatic.py`라는 현재 이름과 달리 공고번호별 direct helper는 자동과
수동이 함께 사용한다. 이번에 이름까지 바꾸면 MAT-79 자동 흐름의 import와 회귀 범위를
불필요하게 넓힌다. 이름 정리는 구매품목 전체 패키지 재편이 별도 track으로 승인될
때 수행한다.

### 16.4 실환경 외부 호출

구조 리팩토링은 실제 나라장터와 Backend의 가용성, 운영 token과 endpoint 설정을
변경하지 않는다. 저장소 검증이 통과해도 운영 환경의 실제 trigger와 외부 통신은
별도 배포 확인이 필요하다.

## 17. Wiki Update Check

이번 작업은 기존에 승인·문서화된 Manual 구매품목 수집 계약을 변경하지 않는
repository 내부 구조 리팩토링이다.

- 새 도메인 규칙 없음
- 새 Backend/Pipeline 경계 없음
- 새 운영 정책 없음
- 반복 가능한 새 장애 교훈 없음

따라서 `mate-docs` ADR, architecture, domain, lesson 문서는 수정하지 않는다.
Linear MAT-81이 현재 실행 track이며 MAT-62, MAT-79와 related 관계가 이미 연결돼
있으므로 추가 issue나 blocking 관계도 만들지 않는다.
