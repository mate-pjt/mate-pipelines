# MAT-42 나라장터 기초금액·A 수집 및 재확인 구현 계획

status: approved
readiness: ready
active_track: MAT-42-base-amount-pipeline
linear_issue: MAT-42
parent_issue: MAT-40
repo: mate-pipelines
branch: codex/MAT-42-base-amount-pipeline

## 0. 현재 상태와 선행 조건

MAT-42는 Backend가 제공하는 공통 Job과 기초금액/A 전용 계약을 Airflow의 실제 수집 흐름에 연결한다.

| 선행 작업 | MAT-42에서 사용하는 계약 |
|---|---|
| `MAT-41` | 기초금액/A 원문 접수, 비동기 처리, 단건 재확인과 수동 요청 |
| `MAT-55` | 단건 기술 실패 기록, 재확인 backoff, 수동 처리 token |
| `MAT-36` | operation readiness 조회 |
| `MAT-43` | 외부 호출 오류 분류와 구조화 로그 |
| `MAT-45` | `reschedule` readiness Sensor |
| `MAT-46` | 원문 JSON을 XCom에 저장하지 않는 수집·전달 Task |
| `MAT-57` | 자동 재확인 대상 선택·Run 생성·snapshot 저장과 target별 부분 실패 집계 |

`MAT-57`은 자동 재확인 Slice의 진입 조건이다. WINDOW 수집과 수동 재수집은 먼저 구현할 수 있지만, 자동 재확인은 MAT-57의 전용 Run 생성 API와 immutable target snapshot 계약이 반영된 뒤 연결한다.

## 1. 목적

공사 공고의 기초금액과 입찰가격산식 A 정보를 공개 시점에 맞춰 별도의 BASE_AMOUNT Collection Run으로 수집한다.

```mermaid
flowchart TD
    A["5분 주기 WINDOW"] --> D["기초금액 원문 수집"]
    B["5분 주기 자동 재확인"] --> E["기초금액 또는 A 단건 수집"]
    C["관리자 수동 요청"] --> E
    D --> F["Backend 원문 접수"]
    E --> F
    F --> G["공통 Job 비동기 처리"]
    G --> H["readiness 대기"]
    H --> I["complete 또는 failure"]
```

공고 등록 시각과 기초금액/A 공개 시각은 다를 수 있다. 따라서 기존 공고 목록 보강 DAG의 같은 30분 window에 끼워 넣지 않고 독립된 DAG로 운영한다.

## 2. 비목표

- Backend의 기초금액/A 정규화와 저장 규칙 변경
- A 합계 계산 또는 투찰가·낙찰가 예측
- 물품·용역 기초금액 수집
- 범용 stale Collection Run 자동 정리기
- 관리자 UI
- `catchup=true` 전환
- 원문 JSON을 Airflow 내부 저장소에 장기 보관

## 3. 전체 DAG 구성

### 3.1 WINDOW 수집 DAG

```text
DAG ID: mate-base-amount-window
schedule: 0,5,10,...분
max_active_runs: 1
```

```text
실행 구간 계산
-> BASE_AMOUNT Collection Run 생성
-> 공사 기초금액 첫 page 조회·Backend 전달
-> 나머지 page 계산
-> 나머지 page 조회·Backend 전달
-> readiness Sensor
-> complete
```

- 5분마다 최근 10분의 `inptDt` 구간을 조회한다.
- 연속 실행은 5분 겹치며, 같은 논리 요청은 requestKey로 멱등 처리한다.
- `catchup=False`를 유지한다.
- 과거 누락 구간은 같은 DAG를 `collectionMode=BACKFILL`과 명시적인 시작·종료 시각으로 수동 실행한다.

### 3.2 자동 재확인 DAG

```text
DAG ID: mate-base-amount-recheck
schedule: 2,7,12,...분
max_active_runs: 1
한 실행의 최대 대상: 100건
```

```text
Backend 자동 재확인 Run 생성 요청
-> Backend가 대상 선택·Run 생성·snapshot 저장을 한 transaction으로 확정
-> 대상 0건이면 Run 없이 정상 종료
-> 대상별 기초금액 또는 A API 조회·Backend 전달
-> 기술 실패 대상 Backend 보고
-> readiness
-> complete 또는 generic failure
```

- Airflow는 후보를 먼저 조회한 뒤 Backend에 다시 등록하지 않는다.
- Backend가 `nextCheckAt`이 지난 대상을 최대 100건 선택하고 Run별 snapshot과 canonical requestKey를 만든 뒤 확정 목록을 반환한다.
- 동일한 `collectionRunKey` 재요청은 새 대상을 선택하지 않고 기존 Run과 동일 snapshot을 반환한다.
- 100건을 초과한 대상은 다음 5분 실행에서 처리한다.
- `BASE_AMOUNT` 대상은 공사 기초금액 API를, `A_VALUE` 대상은 A 전용 API를 사용한다.
- 일부 대상의 외부 호출 실패는 다른 정상 대상의 처리를 취소하지 않는다.

### 3.3 수동 재수집 DAG

```text
DAG ID: mate-base-amount-manual
schedule: 4,9,14,...분
max_active_runs: 4
```

이 DAG는 두 진입 경로를 가진다.

```text
Backend 직접 trigger(requestId)
또는
5분 주기 pending request 조회
-> requestId claim
-> processingToken 획득
-> 기초금액 또는 A API 조회·Backend 전달
-> readiness
-> complete 또는 단계별 실패 처리
```

- Backend의 직접 trigger가 정상 경로다.
- 주기 조회는 trigger 유실이나 Airflow 일시 장애에 대비한 복구 경로다.
- 두 경로가 같은 requestId를 동시에 발견해도 Backend claim과 processingToken으로 한 실행만 처리권을 얻는다.
- claim에 실패한 실행은 외부 API를 호출하지 않고 정상 종료한다.

## 4. 나라장터 API 계약

### 4.1 공사 기초금액

```text
operation: getBidPblancListInfoCnstwkBsisAmount
default URL:
https://apis.data.go.kr/1230000/ad/BidPublicInfoService/getBidPblancListInfoCnstwkBsisAmount
```

WINDOW 요청:

```text
inqryDiv=1
inqryBgnDt=YYYYMMDDHHMM
inqryEndDt=YYYYMMDDHHMM
pageNo
numOfRows=999
type=json
```

단건 요청:

```text
inqryDiv=2
bidNtceNo
pageNo=1
numOfRows=999
type=json
```

### 4.2 입찰가격산식 A

조달청 `BidPublicInfoService` 1.2 문서의 전용 operation을 사용한다.

```text
operation: getBidPblancListBidPrceCalclAInfo
default URL:
https://apis.data.go.kr/1230000/ad/BidPublicInfoService/getBidPblancListBidPrceCalclAInfo
```

자동·수동 단건 복구 요청:

```text
inqryDiv=2
bidNtceNo
pageNo=1
numOfRows=999
type=json
```

이 API는 `bidPrceCalclAOpenDt`와 A 구성 금액을 반환한다. `sourceOperation=A_VALUE` 원문은 기초금액 자체를 덮어쓰지 않고 A 획득 상태와 구성 항목만 보완한다.

### 4.3 공통 응답 처리

- `resultCode=00`: 정상 응답
- `resultCode=03`: 정상 0건 응답
- 일시 오류: 공통 RemoteCallError 분류를 거쳐 Airflow 재시도
- 인증·요청값·응답 계약 오류: 재시도 없이 즉시 실패
- 미확인 업무 오류: 제한된 Airflow 재시도 후 실패

나라장터가 반환한 정상 envelope는 Backend에 먼저 보존한다. 첫 page의 `totalCount` 검증과 pagination 계산은 Backend 접수가 성공한 뒤 수행한다. `payloadJson` 자체가 객체가 아니어서 Backend 요청 구조를 만들 수 없는 경우에만 전달하지 않고 실패한다.

단건 조회의 `totalCount`가 `999`를 초과하면 조용히 잘라 처리하지 않는다. 첫 page 원문은 보존한 뒤 계약 오류로 실패해 운영자가 확인할 수 있게 한다.

## 5. Backend API 계약

### 5.1 WINDOW·수동 Collection Run 생성

```http
POST /internal/v1/nara/collection-runs
```

WINDOW와 수동 DAG는 범용 Run 생성 API에 operation `BASE_AMOUNT` 하나를 등록한다. 자동 재확인 DAG는 대상 선택과 Run 생성을 분리하지 않고 5.3의 전용 API를 사용한다.

```json
{
  "collectionRunKey": "...",
  "collectionMode": "INCREMENTAL | BACKFILL | MANUAL_REPAIR",
  "windowStart": "...",
  "windowEnd": "...",
  "operations": ["BASE_AMOUNT"]
}
```

같은 논리 실행은 같은 collectionRunKey를 사용한다. Backend가 이미 같은 키를 저장했다면 기존 run을 반환하며, Airflow는 이를 정상 멱등 응답으로 처리한다.

### 5.2 원문 접수

```http
POST /internal/v1/nara/bid-notice-base-amounts/source-payloads
```

공통 필드:

```text
requestKey
collectionRunId
collectionOperation=BASE_AMOUNT
sourceOperation=BASE_AMOUNT | A_VALUE
requestScope=WINDOW | BID_NOTICE
requestParams
fetchedAt
payload
```

`requestScope=WINDOW`이면 `pageNo`는 `requestParams.pageNo`와 별도로
Backend ingest DTO의 top-level 필드에도 같은 양의 정수로 전달한다.

WINDOW:

```text
sourceOperation=BASE_AMOUNT
requestScope=WINDOW
pageNo 필수
targetBidNoticeId 없음
nextCheckAt 없음
manualCollectionRequestId 없음
```

자동 단건:

```text
requestScope=BID_NOTICE
pageNo 없음
targetBidNoticeId, requestedBidNtceNo, requestedBidNtceOrd 필수
nextCheckAt 필수
manualCollectionRequestId 없음
```

수동 단건:

```text
requestScope=BID_NOTICE
pageNo 없음
targetBidNoticeId, requestedBidNtceNo, requestedBidNtceOrd 필수
nextCheckAt 없음
manualCollectionRequestId, manualProcessingToken 필수
```

`serviceKey`, Authorization, 전체 URL은 requestParams와 로그에 포함하지 않는다.

### 5.3 자동 재확인 Run 선택·생성

```http
POST /internal/v1/nara/base-amount-recheck-runs
```

요청:

```json
{
  "collectionRunKey": "base-amount-recheck:2026-08-04T03:02:00Z",
  "windowStart": "2026-08-04T12:00:00+09:00",
  "windowEnd": "2026-08-04T12:04:59+09:00",
  "limit": 100
}
```

Backend는 한 transaction에서 다음을 처리한다.

```text
동일 collectionRunKey 조회
-> 기존 Run이면 저장된 snapshot 멱등 반환
-> 신규이면 현재 재확인 대상 선택·잠금·재검증
-> 대상 0건이면 Run을 만들지 않고 빈 응답
-> 대상이 있으면 BASE_AMOUNT Run과 operation 생성
-> Run별 target snapshot과 canonical requestKey 저장
-> 확정된 target 목록 반환
```

Airflow는 응답의 다음 값만 후속 Task에 전달한다.

```text
collectionRunId
collectionRunKey
selectedTargetCount
bidNoticeId
bidNtceNo
bidNtceOrd
nextCheckAt
targetType=BASE_AMOUNT | A_VALUE
requestKey
```

Airflow는 대상을 다시 선택하거나 requestKey를 조합하지 않는다. Backend가 확정해 반환한 대상과 requestKey만 사용한다.

대상 0건은 HTTP 200과 `selectedTargetCount=0`, `targets=[]`, `duplicate=false`로 응답하며 `collectionRunId`, `runStatus`, `operationStatus`는 `null`이다. 이 경우 DAG는 나라장터 호출, readiness와 complete 없이 정상 종료한다.

대상이 있는 최초 생성은 HTTP 201, 동일 `collectionRunKey` 멱등 재요청은 HTTP 200이다. 응답 유실 뒤 재시도해도 Backend가 기존 snapshot을 그대로 반환하므로 실행 대상이 바뀌지 않는다.

기존 Pipeline용 `GET /internal/v1/nara/bid-notices/base-amount-collection-targets`는 제거한다. 운영자가 사용하는 `GET /api/v1/admin/nara/base-amount-collection-targets`와 상세 조회 API만 유지하며, 자동 재확인 DAG의 실행 진입점은 위 전용 POST 하나로 통일한다.

### 5.4 자동 단건 기술 실패 보고

```http
POST /internal/v1/nara/bid-notices/base-amount-collection-failures
```

Airflow의 외부 API 재시도가 모두 소진된 대상만 보고한다.

```text
requestKey
collectionRunId
bidNoticeId
targetType
nextCheckAt
errorCode
errorMessage
```

Backend는 기술 실패 횟수에 따라 다음 재확인 시각을 `10분 -> 30분 -> 2시간`으로 늦추고, 허용 횟수를 넘으면 운영 검토 상태로 전환한다.

### 5.5 수동 요청 조회와 claim

```http
GET /internal/v1/nara/base-amount-collection-requests/pending?limit=50
POST /internal/v1/nara/base-amount-collection-requests/{requestId}/claim
```

claim 성공 응답의 `collectionRunId`, 공고 식별값, `targetType`, `requestKey`, `processingToken`을 이후 원문 접수와 실패 보고에 사용한다.

### 5.6 readiness, complete, failure

```http
GET  /internal/v1/nara/collection-runs/{collectionRunId}/operations/BASE_AMOUNT/readiness
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/BASE_AMOUNT/complete
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/BASE_AMOUNT/failure
```

failure 응답은 `collectionRunId`, `runStatus`, `operation`, `operationStatus`,
`skippedOperations`, `abortedOperations`, `duplicate`를 반환한다. Pipeline은
요청한 Run과 operation의 일치 여부와 각 필드의 최소 타입 계약을 검증하되,
이미 terminal인 Run에 대한 멱등 응답의 status 값 자체는 허용한다.

readiness Sensor:

```text
mode=reschedule
poke_interval=60초
timeout=30분
```

WINDOW와 수동 Run의 readiness 판정:

```text
pendingPayloadCount > 0
-> worker 반납
-> 60초 뒤 다시 조회

failedPayloadCount > 0
-> complete 호출 금지
-> DAG 실패

WINDOW는 all_done failure finalizer가 generic operation failure를 호출한다. 수동은
Backend Job terminal 처리에서 수동 요청과 operation을 함께 실패로 확정하므로
generic operation failure를 호출하지 않는다.

readyToComplete=true
-> complete 호출

pending=0, failed=0, ready=false
-> 계약 모순
-> operation failure 호출
```

Sensor timeout도 성공으로 우회하지 않는다. safe errorCode와 요약 메시지로 operation failure를 호출한다.

자동 재확인 Run의 readiness 응답에는 MAT-57의 `targetSummary`가 반드시 있어야 한다.

```text
selectedTargetCount
= sourcePayloadReceivedTargetCount
 + externalCallFailedTargetCount
 + missingTargetCount
```

`sourcePayloadReceivedTargetCount`는 원문이 Backend에 도착한 대상 수이지 처리 성공 수가 아니다. 자동 재확인은 target 도착 검산과 Processing Job 검산을 분리해 다음 순서로 판단한다.

mapped target Task가 모두 terminal이 된 뒤 `all_done` readiness를 실행한다. mapped Task의 `FAILED` 상태 자체는 generic operation failure 근거로 사용하지 않으며, 응답 유실 뒤에도 Backend snapshot의 `targetSummary`가 실제 도착·미도착을 최종 판정한다.

```text
targetSummary 누락 또는 집계 등식 불일치
-> 계약 오류
-> operation failure 호출

missingTargetCount > 0
-> mapped target Task가 모두 끝난 뒤에도 결과 보고가 빠진 상태
-> operation failure 호출

pendingPayloadCount > 0
-> worker 반납
-> 60초 뒤 다시 조회

failedPayloadCount > 0
-> complete 호출 금지
-> generic operation failure 호출

readyToComplete=true
-> complete 호출
-> Backend가 외부 호출 실패 수와 item 일부 실패를 반영해 최종 상태 확정

pending=0, failed=0, missing=0, ready=false
-> 계약 모순
-> operation failure 호출
```

일부 또는 전체 대상의 나라장터 호출 실패는 snapshot에 `external failure`로 모두 연결됐다면 미도착이 아니다. Pipeline이 최종 상태를 계산하지 않고 complete를 호출하며, Backend가 `COMPLETED`, `PARTIALLY_FAILED`, `FAILED` 중 하나로 확정한다.

complete 응답이 `COMPLETED` 또는 `PARTIALLY_FAILED`이면 모든 대상 결과가 보존된 terminal 실행으로 보고 Task를 정상 종료한다. `FAILED`이면 Backend의 상태 확정은 완료됐지만 자동 재확인 실행 전체가 실패한 것이므로, 응답을 확인한 뒤 Airflow Task도 실패시켜 DAG Run에 실패를 드러낸다.

## 6. 성공·부분 실패·전체 실패

### 6.1 WINDOW

- 정상 0건 원문: Job `PROCESSED`, operation `COMPLETED`
- item 일부 파싱 실패: 정상 데이터 보존, Job `PARTIALLY_PROCESSED`, operation `PARTIALLY_FAILED`
- page 전체 호출/처리 실패: 빠진 page가 생기므로 operation `FAILED`

### 6.2 자동 재확인

- 모든 대상 성공: target 결과 도착과 Job terminal 확인 후 complete, Backend가 `COMPLETED` 확정
- 정상 대상과 외부 호출 실패 대상 혼합: 성공 데이터와 대상 실패 기록을 보존하고 complete, Backend가 `PARTIALLY_FAILED` 확정
- 모든 대상의 외부 호출 실패: 모든 snapshot에 failure event가 연결됐는지 확인한 뒤 complete, Backend가 `FAILED` 확정; 그 응답을 보존한 뒤 DAG도 실패
- 일부 대상 결과 미도착: complete 금지, operation failure 호출
- 원문이 접수된 뒤 Backend Job이 최종 실패: complete 금지, generic operation failure 호출

Pipeline은 target별 작은 실행 결과를 다시 합산해 operation 상태를 추측하지 않는다. 최종 판단의 원천은 Backend의 immutable snapshot, failure event와 Processing Job 집계다.

### 6.3 수동 재수집

- claim 전 실패 또는 `claimed=false`: Backend terminal API를 호출하지 않는다.
- 나라장터 단건 호출의 영구 오류 또는 Airflow 재시도 소진: enum 기반의 정제된
  `errorCode`와 `errorMessage`만 수동 `base-amount-collection-failures` API로
  보고한다. Backend가 수동 요청 FAILED와 BASE_AMOUNT operation FAILED를 한
  transaction으로 확정하고, DAG도 최종 FAILED를 유지한다.
- 나라장터 성공 후 source payload POST 실패 또는 응답 유실: NARA_CALL 실패나
  generic operation failure를 보고하지 않는다. DAG를 실패시키고 Backend의 30분
  stale recovery가 `processingJobId` 존재 여부를 기준으로 복구하거나 정합화한다.
- source 접수 후 readiness의 `failedPayloadCount > 0`: Backend Job terminal 경로가
  수동 요청과 operation을 이미 FAILED로 확정하므로 complete를 호출하지 않고 DAG만
  실패시킨다.
- readiness 또는 complete의 네트워크 오류·timeout·응답 유실: terminal 상태가
  불확실하므로 generic operation failure로 덮지 않는다. 멱등 API 재시도 후에도
  실패하면 DAG를 실패시키고 Backend 상태와 recovery 계약을 보존한다.
- 정상 원문 접수와 처리 완료: operation complete를 멱등 호출한다.

### 6.4 WINDOW 실패 확정 Task

WINDOW Collection Run을 만든 뒤 필수 Task가 실패하면 downstream 실패 확정
Task가 실행된다. 이 구조는 수동 DAG에는 적용하지 않는다.

```text
Collection Run 생성 전 실패
-> Backend에 닫을 run이 없음
-> DAG 실패

Collection Run 생성 후 실패
-> 모든 필수 Task와 mapped page가 terminal이 될 때까지 all_done barrier 대기
-> FAILED 또는 UPSTREAM_FAILED가 있으면 실패 경로 선택
-> operation failure 호출
-> DAG 실패
```

0개 dynamic mapping이 만드는 `SKIPPED`는 실패로 보지 않는다. 정상 경로는
failure Task를 선택하지 않으며 operation failure API도 호출하지 않는다.

실패 확정 Task 자체도 Backend 일시 장애에는 공통 재시도 정책을 적용한다. Backend가 재시도 기간 전체에서 응답하지 않으면 operation이 남을 수 있으며, 이 경우 DAG 재실행 또는 운영자 복구가 필요하다. 범용 stale run sweeper는 이번 범위에 포함하지 않는다.

## 7. Airflow 재시도와 자원 제한

### 7.1 공통 외부 호출 재시도

MAT-42에서 새로 만드는 DAG와 기존 나라장터 DAG의 공통 기본값을 다음으로 통일한다.

```python
retries = 2
retry_delay = 1분
retry_exponential_backoff = True
max_retry_delay = 2분
```

이는 최초 실행과 두 번의 재시도를 합쳐 최대 세 번 호출한다.

```text
최초 호출
-> 약 1분 뒤 재시도
-> 약 2분 뒤 마지막 재시도
```

Task 내부 반복문과 `sleep()`은 사용하지 않는다. 영구 오류는 `AirflowFailException`으로 즉시 종료해 남은 재시도를 소비하지 않는다.

Airflow 외부 호출 재시도, Backend 공통 Job 재시도, 단건 대상의 10분/30분/2시간 재확인은 서로 다른 실패 구간을 담당하므로 중복 책임이 아니다.

### 7.2 나라장터 공용 Pool

```text
pool: nara_api
slots: 4
weight_rule: absolute
```

우선순위:

```text
수동 재수집: 100
WINDOW 수집: 50
자동 재확인: 10
```

기존 공고, 면허제한, 참가가능지역, 업종 등 나라장터 HTTP Task도 같은 Pool을 계속 사용한다. Pool은 특정 DAG 내부 제한이 아니라 Airflow 전체의 나라장터 동시 호출 상한이다.

### 7.3 DAG 전체 timeout

MAT-42 DAG에는 별도 DAG-wide timeout을 두지 않는다.

- HTTP 호출 자체 timeout이 있다.
- Task 재시도 횟수와 간격이 제한돼 있다.
- readiness Sensor는 30분 timeout이 있다.
- DAG 전체 timeout이 먼저 발생하면 operation failure Task가 실행될 기회를 잃을 수 있다.

## 8. XCom과 로그

원문 JSON과 Backend 전체 응답은 XCom에 저장하지 않는다.

WINDOW:

```text
첫 page Task: {pageNo, totalCount}
나머지 page Task: 반환값 없음, do_xcom_push=False
```

자동 재확인:

```text
Run 선택 Task: collectionRunId와 Backend가 확정한 target 목록만 반환
mapped target Task: Backend에 성공 원문 또는 최종 외부 실패를 직접 보고하고 반환값 없음
```

Run 선택 Task의 XCom에는 최대 100개의 `bidNoticeId`, 공고번호·차수, `targetType`, `nextCheckAt`, canonical `requestKey`만 둔다. Backend 전체 응답과 target 실행 결과 배열을 별도로 저장하지 않는다.

수동 재수집:

```text
requestId, collectionRunId, processingToken 등 다음 Task에 필요한 작은 제어 정보만 전달
```

구조화 로그에는 eventCode, operation, requestScope, collectionRunId, pageNo, itemCount, targetType, elapsedMs와 안전한 오류 분류만 남긴다. service key, Authorization, 전체 URL query, 원문 JSON은 남기지 않는다.

## 9. 설정

추가 환경 변수:

```text
NARA_CONSTRUCTION_BASE_AMOUNT_URL
NARA_BID_PRICE_CALCULATION_A_URL
NARA_BASE_AMOUNT_NUM_OF_ROWS=999
NARA_BASE_AMOUNT_TIMEOUT_SECONDS
MATE_BACKEND_BASE_URL
```

공통 재시도 기본값과 `NARA_API_POOL`은 `plugins/mate_pipelines/nara/airflow_config.py`에서 관리한다. 비밀값은 Airflow Connection 또는 배포 환경의 secret으로 주입하고 저장소 기본값에 넣지 않는다.

## 10. 구현 Slice

각 Slice는 API client나 helper만 추가하고 끝내지 않는다. 한 가지 사용자·운영 흐름이 실제 DAG에서 끝까지 실행되는 수직 경계로 구성한다.

### Slice 1: WINDOW 수집 완료 흐름

목표:

```text
5분 schedule
-> 최근 10분 구간
-> 기초금액 page 수집·원문 접수
-> readiness
-> complete/failure
```

주요 변경:

- 공사 기초금액 client와 payload envelope
- WINDOW Collection Run과 requestKey 생성
- 첫 page와 mapped remaining page
- 원문 선보존 후 pagination 검증
- readiness와 operation 종료
- 공통 재시도 설정과 기존 나라장터 DAG 적용
- 기초금액 URL·page size 환경 설정

Slice 종료 시 WINDOW DAG는 다른 Slice 없이 실행 가능해야 한다.

### Slice 2: 수동 요청 완료 흐름

목표:

```text
직접 requestId 또는 pending request
-> claim/token
-> BASE_AMOUNT/A_VALUE 단건 조회
-> 원문 접수
-> readiness
-> complete 또는 단계별 실패 처리
```

주요 변경:

- A 전용 API client와 payload envelope
- `mate-base-amount-manual` DAG
- 직접 trigger와 주기 복구 진입 분기
- 수동 claim과 processingToken 전달
- 수동 우선순위 100 적용

Slice 종료 시 Backend 관리자 요청이 실제 나라장터 호출과 결과 확정까지 이어져야 한다.

### Slice 3: 자동 재확인과 부분 실패

진입 조건: MAT-57 완료

목표:

```text
자동 재확인 Run 생성 요청
-> Backend가 대상 최대 100건과 snapshot 확정
-> target별 BASE_AMOUNT/A_VALUE 수집
-> 기술 실패 개별 보고
-> readiness
-> Backend complete가 COMPLETED/PARTIALLY_FAILED/FAILED 확정
```

주요 변경:

- `mate-base-amount-recheck` DAG
- 대상 0건 조기 종료
- 전용 POST 응답의 확정 target을 사용한 동적 실행
- Backend canonical requestKey 전달
- 성공 원문 또는 외부 호출 최종 실패를 snapshot에 연결
- targetSummary와 Processing Job의 2단계 readiness 판정
- Pipeline의 target 결과 재집계 제거
- 자동 재확인 우선순위 10 적용

Slice 종료 시 한 대상의 외부 장애가 다른 성공 결과를 버리지 않아야 하며, 모든 대상 실패도 operation을 PENDING에 남기지 않아야 한다.

## 11. 예상 변경 파일

신규 후보:

```text
dags/nara_bid_notice_base_amount_window_sync.py
dags/nara_bid_notice_base_amount_recheck.py
dags/nara_bid_notice_base_amount_manual.py
plugins/mate_pipelines/nara/base_amount_client.py
plugins/mate_pipelines/nara/base_amount_payloads.py
plugins/mate_pipelines/backend/base_amount_client.py
```

수정 후보:

```text
plugins/mate_pipelines/nara/airflow_config.py
plugins/mate_pipelines/backend/client.py
plugins/mate_pipelines/pipeline_logging.py
plugins/mate_pipelines/task_execution.py
dags/nara_bid_notice_enrichment_sync.py
dags/nara_bid_incremental_sync.py
dags/nara_bid_backfill_sync.py
dags/nara_bid_notice_license_limit_sync.py
dags/nara_industry_master_sync.py
docker-compose.yaml
.env.example
docs/nara-local-runbook.md
```

구현 중 기존 client 구조와 책임이 맞으면 파일 수를 줄일 수 있다. 다만 세 DAG의 흐름을 하나의 거대한 DAG 파일로 합치거나, 도메인 원문을 범용 dict helper 하나에 몰아넣지는 않는다.

## 12. 로컬 실행과 구현 검증

로컬 Airflow에서 다음 환경을 준비한다.

```text
나라장터 service key
기초금액 URL
A값 URL
Backend base URL과 인증값
nara_api Pool 4 slots
```

구현 단계에서는 다음을 확인한다.

```text
Python 전체 compile
Airflow 3.2.1에서 DAG import error 0
세 DAG schedule, max_active_runs, pool과 우선순위 로드
Task graph의 readiness -> complete/failure 순서
Docker Compose 설정 해석
git diff --check
.agents/bin/workflow check
```

## 13. 운영 전환 고려사항

- MVP에서는 `catchup=false`, 5분 overlap, 수동 BACKFILL 조합을 사용한다.
- `catchup=true`는 interval 결정성, 안전한 start date, 멱등성, 부하 한도를 운영에서 검증한 뒤 별도 결정한다.
- Pool 4칸은 Airflow 전체 나라장터 요청량을 제한하지만 외부 기관의 실제 TPS 보장은 아니다. 429와 응답 지연을 관찰해 조정한다.
- failure endpoint까지 Backend 장애로 실패하면 operation이 남을 수 있다. 초기에는 실패 DAG 재실행과 관리자 복구로 처리하고, 반복된다면 stale run 감지 이슈를 별도로 만든다.
- 공사 이외 업무 확장은 API operation, parser, Backend 저장 계약을 함께 검토한 별도 작업으로 진행한다.
