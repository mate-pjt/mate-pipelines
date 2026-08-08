# MAT-62 물품·용역 구매품목 원문 수집

```yaml
status: approved
readiness: in_progress
active_track: MAT-62-purchase-item-source
linear_issue: MAT-62
repo: mate-pipelines
workflow: implement
phase: cross_contract_alignment
owner: implement
baseline: origin/main@f1b08b7
backend_contract: MAT-61-purchase-item-sections
backend_contract_status: in_review-working-tree-available
```

## 0. 한눈에 보는 결정

공사·물품·용역 전체 상세를 한 번에 수집하지 않는다. 이번 Pipeline 작업은 물품·용역 상세 화면의 **구매대상 품목** 원문 수집과 Backend 비동기 처리 완료 연결을 완성한다.

기존 운영 DAG `nara_bid_notice_enrichment_sync` 안에서 공고 목록 완료 후 면허제한·참가가능지역과 병렬로 구매품목 TaskGroup을 시작한다.

```text
BID_NOTICE_LIST complete
├─ LICENSE_LIMIT
├─ PARTICIPATION_REGION
└─ PURCHASE_ITEM
   -> Backend target snapshot 생성
   -> GOODS·SERVICE Window API 병렬 수집
   -> 전달된 Window Job 처리 완료 대기
   -> Backend에서 미해결 target 조회
   -> target별 공고번호 단건 동적 Task
   -> 최종 readiness
   -> PURCHASE_ITEM complete
```

별도 업무 유형 DAG를 만들지 않는다. GOODS와 SERVICE는 독립 TaskGroup과 별도 source operation을 사용하지만 하나의 Collection Run과 `PURCHASE_ITEM` operation으로 집계한다.

## 1. 목적과 비목표

### 1.1 목적

- 나라장터 물품·용역 구매대상 품목 API 원문을 Backend에 즉시 보존한다.
- Window 대량 조회로 대부분의 target을 처리하고, 누락 target만 공고번호로 단건 보완한다.
- 원문 JSON을 XCom에 저장하지 않는다.
- Backend가 발급한 target와 requestKey를 사용해 성공·최종 외부 실패를 멱등 보고한다.
- Window 원문 처리와 최종 target 완료를 구분한 두 단계 readiness를 구현한다.
- 물품·용역 흐름을 병렬로 실행하되 기존 나라장터 공용 Pool로 전체 동시 호출을 제한한다.
- 관리자 수동 재수집 요청을 즉시 실행하는 별도 manual DAG를 제공한다.

### 1.2 비목표

- Backend 품목 정규화와 DB reconciliation
- 공사 내역·공종 API
- 첨부파일, 정정 이력, 개찰·낙찰 결과
- 화면과 FCM/toast 알림
- 면허제한·참가가능지역 수집 구조 변경
- custom deferrable trigger
- 원문 JSON의 S3 중간 저장

## 2. 외부 API와 Backend 계약

### 2.1 나라장터 source

| businessType | 나라장터 operation | 조회 기준 |
|---|---|---|
| GOODS | `getBidPblancListInfoThngPurchsObjPrdct` | `inqryDiv=1` Window, `inqryDiv=2` 공고번호 |
| SERVICE | `getBidPblancListInfoServcPurchsObjPrdct` | `inqryDiv=1` Window, `inqryDiv=2` 공고번호 |

구매품목 API에는 변경일시 Window 조회가 없다. 현재 Run의 변경 공고는 최초 등록 시각이 과거일 수 있으므로 Window 응답에 없을 수 있다. Backend snapshot과 단건 보완이 이 누락을 막는다.

### 2.2 Backend internal API

Pipeline은 MAT-61의 다음 계약을 사용한다.

```text
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/PURCHASE_ITEM/targets
POST /internal/v1/nara/bid-notice-purchase-items/source-payloads
GET  /internal/v1/nara/collection-runs/{collectionRunId}/operations/PURCHASE_ITEM/readiness
GET  /internal/v1/nara/collection-runs/{collectionRunId}/operations/PURCHASE_ITEM/unresolved-targets
POST /internal/v1/nara/bid-notice-purchase-items/collection-failures
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/PURCHASE_ITEM/complete
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/PURCHASE_ITEM/failure
```

모든 HTTP 응답은 `CommonResponse`를 벗겨낸 payload의 run ID, operation, business type, count와 boolean 타입을 검증한다. Python에서 `bool`이 `int`의 하위 타입인 점을 고려해 count·ID 검증에서 boolean을 명시적으로 거부한다.

## 3. Collection Run과 target snapshot

기존 Run 생성 요청의 operation 목록에 `PURCHASE_ITEM`을 추가한다.

```text
BID_NOTICE_LIST
LICENSE_LIMIT
PARTICIPATION_REGION
PURCHASE_ITEM
```

BID_NOTICE_LIST complete가 성공한 뒤 구매품목 TaskGroup이 Backend target snapshot API를 호출한다. Backend가 같은 Run의 물품·용역 공고를 선택하므로 Pipeline은 공고 목록을 다시 계산하거나 전달하지 않는다.

Snapshot 응답의 다음 작은 제어값만 XCom에 둔다.

```text
collectionRunId
selectedTargetCount
goodsTargetCount
serviceTargetCount
duplicate
```

- selectedTargetCount=0: 외부 구매품목 API를 호출하지 않고 최종 readiness로 이동
- goodsTargetCount=0: GOODS Window TaskGroup 생략
- serviceTargetCount=0: SERVICE Window TaskGroup 생략
- 동일 Run 재시도: duplicate 응답을 정상 멱등 성공으로 처리

## 4. Window 수집

GOODS와 SERVICE는 같은 TaskGroup factory를 사용하되 source 설정은 명시적으로 분리한다.

```text
collect_goods_purchase_items
collect_service_purchase_items
```

각 TaskGroup:

```text
first Window page 조회·Backend 전달
-> totalCount로 remaining page plan 생성
-> remaining page 동적 Task
-> business Window join
```

Window 범위는 현재 Collection Run의 `windowStart`, `windowEnd`를 사용하고 `inqryDiv=1`로 조회한다. page size와 timeout은 환경설정에서 읽는다.

한 page Task의 실행 순서:

```text
나라장터 API 호출
-> 정상적인 Backend envelope 구성 가능 여부 확인
-> 원문 JSON을 같은 Task에서 Backend에 전달
-> Backend 접수 성공
-> pagination용 totalCount 검증
-> 첫 page만 작은 page 결과 반환
```

깨진 `totalCount` 등 원문 내용 오류는 Backend 원문 보존 후 Airflow task를 실패시킨다. `payloadJson`이 객체가 아니어서 Backend 요청 자체를 구성할 수 없는 로컬 계약 오류는 전송하지 않는다.

첫 page는 `{pageNo, totalCount}`만 반환한다. remaining page Task는 `do_xcom_push=False`로 원문과 Backend 응답을 남기지 않는다.

두 business Window join은 zero-length dynamic mapping을 정상 허용해야 하지만 first/remaining page 실패를 성공으로 우회하면 안 된다. 기존 DAG에서 검증된 trigger rule과 join 패턴을 재사용한다.

## 5. 첫 번째 readiness: Window Job 처리 완료

두 Window TaskGroup의 모든 Backend POST가 끝난 뒤 reschedule Sensor를 실행한다.

이 Sensor의 질문은 최종 완료 가능 여부가 아니라 다음이다.

> 지금까지 전달한 Window 원문 Job의 Backend 비동기 처리가 끝났는가?

판단 순서:

```text
failedPayloadCount > 0
-> 페이지 전체 처리 실패
-> 즉시 DAG 실패, 단건 보완으로 숨기지 않음

pendingPayloadCount > 0
-> PokeReturnValue(false)
-> worker 반납 후 다음 주기에 다시 확인

pendingPayloadCount == 0
-> Window 처리 단계 종료
-> readyToComplete가 false여도 미해결 target 조회로 이동
```

`missingTargetCount>0`은 이 단계에서 정상이다. Window에 없었던 target을 이제 단건으로 보완하기 때문이다.

Sensor는 기존 운영 기준인 `mode="reschedule"`, 60초 간격, 최대 30분을 사용한다. 응답 전체는 XCom에 저장하지 않고 완료 boolean만 전달한다.

## 6. 미해결 target과 단건 보완

Window Job 처리가 끝난 뒤 Backend unresolved-targets API를 한 번 호출한다.

Backend 응답 target:

```text
targetId
bidNoticeId
bidNtceNo
bidNtceOrd
businessType
directRequestKey
```

`directRequestKey`는 target별 멱등 seed다. 단건 원문 페이지의 실제 `requestKey`는
`${directRequestKey}:page=${pageNo}`로 파생하며, 최종 외부 실패 보고에는 page suffix가
없는 seed를 그대로 사용한다.

자동 Run의 unresolved target 응답은 최대 1000건으로 제한한다. Pipeline은
`unresolved-targets?limit=1000`으로 호출하고 Backend와 Pipeline client가 모두 응답
길이를 검증한다. 1000건을 초과하면 truncate하거나 일부만 mapping하지 않고 계약
오류로 DAG를 실패시켜 operation failure finalizer가 terminal 상태를 기록하게 한다.

원문 JSON과 품목 목록은 포함되지 않는다. 이 작은 목록은 Airflow dynamic task mapping을 위해 XCom에 저장한다.

```python
sync_unresolved_purchase_item_target.expand(target=unresolved_targets)
```

각 mapped Task는 한 target만 담당한다.

```text
businessType으로 GOODS 또는 SERVICE 단건 API 선택
-> inqryDiv=2와 bidNtceNo로 나라장터 호출
-> Backend가 발급한 targetId·directRequestKey로 원문 전달
-> 페이지 requestKey를 `${directRequestKey}:page=${pageNo}`로 파생
-> 성공 종료
```

나라장터 단건 조회가 다른 공고차수를 함께 반환할 수 있으므로 Pipeline이 행을 삭제하지 않는다. 원문을 그대로 전달하고 Backend가 snapshot의 정확한 공고번호·차수와 매칭한다.

### 6.1 재시도와 최종 외부 실패

기존 `execute_remote_call_with_final_failure_outcome()` 계약을 사용한다.

```text
나라장터 retryable 오류 + 남은 Airflow retry
-> 예외 재발생
-> Airflow가 같은 target Task 재시도

나라장터 최종 실패
-> Backend target failure API에 directRequestKey와 안전한 오류 분류 보고
-> 해당 mapped Task는 결과 보고 완료

Backend 원문 POST 실패
-> 같은 directRequestKey로 Backend 전달 재시도
-> 나라장터 호출 실패로 보고하지 않음
```

Backend 전송 실패와 나라장터 실패를 섞지 않는다. serviceKey, Authorization, 전체 URL query, 원문 JSON은 로그에 남기지 않는다.

단건 응답도 정상 0건이면 원문을 Backend에 전달한다. Backend가 targetId가 포함된 성공 원문을 `NO_ROWS` 증거로 처리한다.

단건 한 공고의 품목 수가 page size를 넘는 경우 조용히 절단하지 않는다. 한 mapped Task 안에서 첫 응답의 totalCount로 전체 page 수를 계산하고 나머지 page를 순차 호출한다. 각 원문 request metadata에는 동일한 `targetPageCount`를 포함하며 원문을 XCom으로 반환하지 않는다.

Backend는 성공적으로 처리된 direct 원문 수가 `targetPageCount`에 도달해야 target를 `SOURCE_RECEIVED`로 확정한다. 후속 나라장터 page가 최종 실패하면 target 실패를 보고한다. 이미 Backend에 접수된 앞 page 원문은 증거로 보존되지만 target outcome은 `EXTERNAL_FAILED`이고 부분 staging은 현재 목록에 반영되지 않는다.

## 7. 두 번째 readiness와 complete

모든 단건 mapped Task가 끝난 뒤 같은 readiness API를 최종 완료 기준으로 사용한다.

판단 순서:

```text
failedPayloadCount > 0
-> Backend 페이지 처리 최종 실패
-> DAG 실패, complete 호출 안 함

pendingPayloadCount > 0
-> reschedule 대기

missingTargetCount > 0
-> 단건 Task가 끝났는데 결과가 도착하지 않은 계약 모순
-> 즉시 DAG 실패

readyToComplete == true
-> PURCHASE_ITEM complete 호출
```

`targetSummary`는 다음 등식을 만족해야 한다.

```text
selectedTargetCount
= sourcePayloadReceivedTargetCount
  + externalCallFailedTargetCount
  + skippedTargetCount
  + missingTargetCount
```

`NOTICE_DELETED` target은 `skippedTargetCount`에 포함된 terminal 결과다. 따라서
pending 원문 Job, failed 원문 Job, missing target이 모두 0이면 skipped target이 있어도
최종 readiness와 complete로 진행한다.

unresolved target가 0건이라 dynamic mapping이 `SKIPPED`되어도 최종 readiness는 실행돼야 한다. 반면 실제 mapped Task 실패는 최종 readiness로 우회하면 안 된다.

complete 응답 처리:

- `COMPLETED`: 정상 종료
- `PARTIALLY_FAILED`: 정상 데이터와 실패 기록이 모두 확정된 terminal 결과로 수용하고 WARNING 로그
- `FAILED`: Backend에 terminal 실패가 확정됐음을 남긴 뒤 Airflow DAG도 실패
- 다른 상태: 계약 오류

예상하지 못한 Task graph 실패로 complete까지 도달하지 못하면 기존 operation failure API를 호출하는 finalization 경로를 연결해 `PURCHASE_ITEM`을 무기한 PENDING으로 남기지 않는다.

## 8. 공고 목록 이후 병렬 구조

기존 의존성은 다음처럼 확장한다.

```text
BID_NOTICE_LIST readiness
-> BID_NOTICE_LIST complete
   ├─ LICENSE_LIMIT branch
   ├─ PARTICIPATION_REGION branch
   └─ PURCHASE_ITEM branch
```

세 보강 operation은 서로 기다리지 않는다. 구매품목 실패가 이미 시작된 면허제한·참가가능지역의 처리를 되돌리지 않는다. DAG 최종 상태는 각 branch의 terminal 결과를 모두 반영한다.

공사 공고는 구매품목 target snapshot에 포함되지 않으므로 구매품목 외부 호출 범위에 영향을 주지 않는다.

## 9. Request key와 멱등성

Window canonical key:

```text
NARA:{sourceOperation}:div=1:from={from}:to={to}:page={page}:rows={rows}
```

GOODS와 SERVICE는 source operation이 달라 같은 window와 page도 충돌하지 않는다.

단건 canonical key는 Backend snapshot이 생성해 응답한다. Pipeline은 재구성하지 않고 그대로 사용한다.

```text
NARA:{sourceOperation}:div=2:bid={bidNtceNo}:ord={bidNtceOrd}:target={targetId}
```

이 canonical key는 `directRequestKey` seed이며, 각 원문 페이지의 저장·Job 멱등 key는
`${directRequestKey}:page=${pageNo}`다.

동일 Task 재시도, Backend 응답 유실과 Airflow DAG Run 재시작은 같은 key로 기존 Job·원문 또는 target failure 결과를 돌려받는다.

## 10. 자원 제한과 실행 정책

모든 나라장터 Window·단건 Task는 기존 `nara_api` Pool을 사용한다. Backend target/readiness/complete 호출에는 이 Pool을 사용하지 않는다.

나라장터 Task는 기존 공용 설정을 유지한다.

- 공통 retries와 exponential backoff
- remote error의 retryable 분류
- absolute priority weight
- execution timeout

페이지 원문을 XCom에 저장하지 않으므로 Airflow metadata DB 크기가 API 원문 크기에 비례해 증가하지 않는다. XCom에는 Run context, pagination 제어값과 미해결 target metadata만 둔다.

## 11. 관리자 수동 재수집 DAG

신규 DAG:

```text
nara_bid_notice_purchase_item_manual
```

schedule 없이 Backend Airflow REST 호출로 즉시 실행한다. DAG Run conf에는 양의 정수
`requestId`와 `triggerGeneration`을 함께 전달한다. 둘 중 하나가 없거나 boolean 또는 0
이하이면 외부 호출 전에 DAG를 실패시킨다.

```text
Backend internal API로 request claim
-> target의 businessType에 맞는 공고번호 단건 API 호출
-> 성공 원문 Backend 전달 또는 최종 외부 실패 보고
-> 최종 readiness 대기
-> PURCHASE_ITEM complete
```

내부 request endpoint:

```text
POST /internal/v1/nara/purchase-item-collection-requests/{requestId}/claim
POST /internal/v1/nara/purchase-item-collection-requests/{requestId}/complete
POST /internal/v1/nara/purchase-item-collection-requests/{requestId}/failure
```

Backend가 PENDING 요청 탐색과 trigger recovery를 소유한다. `requestId`와
`triggerGeneration` 기반의 결정적 DAG Run ID
`mate-purchase-item-manual-{requestId}-g{triggerGeneration}`으로 generation별 제출을
분리한다. Pipeline manual DAG는 `requestId`를 claim path에, `triggerGeneration`을 POST
JSON body에 전달하고 응답의 generation이 요청값과 같은지 검증해 오래된 DAG Run을 fence한다.

claim 이후 원문 전달, 외부 실패 보고, complete와 failure callback은 Backend의 기존
`manualCollectionRequestId`와 `manualProcessingToken` 소유권 계약을 유지한다.
Backend DTO에 없는 `triggerGeneration`을 후속 callback에 추가하지 않는다.

수동 DAG도 자동 단건 helper, 오류 분류, `nara_api` Pool, 원문 비XCom 계약을 재사용한다. 별도 파서나 별도 저장 계약을 만들지 않는다.

## 12. 환경설정

신규 의미별 환경 변수:

```text
NARA_GOODS_PURCHASE_ITEM_URL
NARA_SERVICE_PURCHASE_ITEM_URL
NARA_PURCHASE_ITEM_NUM_OF_ROWS
NARA_PURCHASE_ITEM_TIMEOUT_SECONDS
```

Backend base URL, ingestion token, 나라장터 serviceKey와 공용 Pool 설정은 기존 값을 사용한다. Compose와 `.env.example`을 함께 갱신한다.

Backend에서 호출하는 manual DAG ID는 기존 기초금액 manual DAG ID와 분리해 명시적으로 설정한다.

## 13. Backfill과 장애 복구

통합 DAG의 수동 `window_start`, `window_end`, `collection_mode=BACKFILL` 실행에서도 동일한 target snapshot과 Window·단건 보완 흐름을 사용한다.

- Window API의 일시 오류: Airflow Task retry
- Backend 일시 오류: 같은 requestKey 전달 retry
- Window 페이지 최종 실패: operation failure finalizer, DAG 실패
- 단건 나라장터 최종 실패: target failure로 확정 후 나머지 target 계속 처리
- Airflow 재시작: Backend snapshot과 requestKey를 다시 사용
- Backend Job dispatch 유실: 공통 recovery scheduler가 RECEIVED Job 재제출

별도의 Pipeline 상태 DB를 만들지 않는다. Airflow는 Task 실행과 재시도를 소유하고, Backend는 target·원문·Job·도메인 결과 상태를 소유한다.

## 14. 구조화 로그

기존 `PipelineEventCode`와 task 실행 경계를 확장한다.

로그 문맥:

```text
operation=PURCHASE_ITEM
businessType=GOODS|SERVICE
collectionRunId
targetId
pageNo
itemCount
pendingPayloadCount
missingTargetCount
elapsedMs
willRetry
```

같은 외부 호출을 client와 task 경계에서 중복 기록하지 않는다. HTTP client는 오류를 분류하고 Airflow task 경계가 성공 또는 실패를 한 번 기록한다.

## 15. 구현 Slice

### Slice 1: `mat-62-purchase-item-automatic-flow`

source client와 payload helper, Backend client 계약, main DAG target snapshot, GOODS·SERVICE Window TaskGroup, Window processing Sensor, unresolved dynamic mapping, 최종 readiness와 complete/failure finalizer까지 자동 수집 수직 흐름을 완성한다.

client만 만들고 DAG에 연결하지 않거나 Window만 수집하고 단건 보완이 없는 상태를 Slice 완료로 인정하지 않는다.

### Slice 2: `mat-62-purchase-item-manual-flow`

Backend request claim과 target 단건 수집을 연결하는 수동 DAG를 추가한다. Slice 1의 client·payload·final failure helper를 재사용한다.

각 Slice 완료 시 Airflow 3.2.1에서 모든 DAG가 import 가능하고 기존 활성 DAG 동작이 유지되어야 한다.

## 16. 변경 예상 영역

- `plugins/mate_pipelines/nara/client.py`
- 신규 구매품목 payload helper
- Backend purchase item client 또는 기존 client의 도메인별 모듈
- `dags/nara_bid_notice_enrichment_sync.py`
- 신규 `dags/nara_bid_notice_purchase_item_manual.py`
- `pipeline_logging.py`
- `docker-compose.yaml`, `.env.example`
- 사용자에게 필요한 환경설정과 활성 DAG 역할이 바뀌는 경우에만 README 최소 수정

## 17. 구현 검증

구현 workflow에서는 Python compile, Airflow 3.2.1 DAG import, Task graph와 trigger rule 로드, Compose 해석, 저장소 형식 검사와 전체 회귀 실행으로 각 Slice의 실행 가능성을 확인한다. 구체적인 테스트 시나리오와 테스트 매트릭스는 이 계획에서 선결하지 않는다.

## 18. Cross-repo 순서

MAT-61 Backend working tree가 operation, target, 원문 접수, unresolved, readiness,
failure, complete와 generation claim 계약을 제공하고 두 이슈가 모두 In Review이므로
MAT-62의 교차 계약 보완은 진행 가능하다. 기존 `readiness: blocked` 표시는 현재 상태와
맞지 않아 `in_progress`로 갱신한다.

Backend MAT-61 배포 후 Pipeline MAT-62를 배포한다. main DAG에 `PURCHASE_ITEM` operation을 추가하는 변경은 Backend가 해당 enum과 API를 수용한 뒤 활성화한다.
