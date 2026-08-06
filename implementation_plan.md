# MAT-35 공사·물품·용역 공고 목록 통합 수집

```yaml
status: approved
readiness: ready
active_track: MAT-59-pipeline-business-groups
linear_issue: MAT-59
repo: mate-pipelines
workflow: design
phase: approved
owner: design
baseline: origin/main@f27daae
```

## 0. 한눈에 보는 결정

공사·물품·용역을 업무별 DAG로 분리하지 않는다. 기존 운영 주수집 DAG인 `nara_bid_notice_enrichment_sync` 안에서 세 업무 유형을 독립 TaskGroup으로 실행한다.

```text
Collection Run 생성
├─ CONSTRUCTION
│  ├─ REGISTERED_AT 전체 페이지
│  └─ CHANGED_AT 전체 페이지
├─ GOODS
│  ├─ REGISTERED_AT 전체 페이지
│  └─ CHANGED_AT 전체 페이지
└─ SERVICE
   ├─ REGISTERED_AT 전체 페이지
   └─ CHANGED_AT 전체 페이지

6개 query 흐름 전달 완료
-> BID_NOTICE_LIST readiness 한 번
-> BID_NOTICE_LIST complete 한 번
-> 면허제한과 참가가능지역 병렬 시작
```

Backend 요청에는 기존 `operation`을 사용한다. 별도 `businessType` 필드는 보내지 않는다.

## 1. 목적과 비목표

### 1.1 목적

- 같은 시간 범위의 공사·물품·용역 등록 공고와 변경 공고를 모두 수집한다.
- 업무 유형별 source operation으로 Backend가 정확한 `BidType`을 결정하게 한다.
- 각 page를 기존 source payload HTTP API로 전달해 공통 Processing Job을 생성한다.
- 세 업무 유형의 모든 page 전달과 Backend 처리가 끝난 뒤에만 목록 operation을 완료한다.
- 공고 목록 완료 후 기존 면허제한·참가가능지역 수집을 시작한다.
- 원문 JSON을 XCom에 저장하지 않고 같은 Task 안에서 Backend로 전달한다.
- 모든 나라장터 HTTP page task가 기존 `nara_api` Pool을 사용하게 한다.

### 1.2 비목표

- 공사·물품·용역별 DAG 분리
- 업무 유형별 Collection Run operation 추가
- 물품·용역 구매 품목 API
- 물품·용역 기초금액 API
- 첨부파일, 정정 이력, 개찰·낙찰 결과 수집
- 기존 면허제한·참가가능지역 수집 정책 변경
- custom deferrable trigger 도입
- 원문 JSON의 S3 중간 저장
- 최소 구현 상태인 별도 backfill DAG의 전면 재설계

## 2. Backend 공통 계약

세 업무 유형 모두 기존 endpoint를 사용한다.

```http
POST /internal/v1/nara/source-payloads
```

업무별 operation:

| 업무 유형 | 나라장터 operation | Backend 요청 operation |
|---|---|---|
| 공사 | `getBidPblancListInfoCnstwk` | `GET_BID_PBLANC_LIST_INFO_CNSTWK` |
| 물품 | `getBidPblancListInfoThng` | `GET_BID_PBLANC_LIST_INFO_THNG` |
| 용역 | `getBidPblancListInfoServc` | `GET_BID_PBLANC_LIST_INFO_SERVC` |

`source`, `collectionMode`, `requestKey`, `requestParams`, `payloadJson`, `fetchedAt`, `collectionRunId`, `collectionOperation=BID_NOTICE_LIST`는 기존 계약을 유지한다.

Backend는 operation에서 업무 유형을 파생한다. Pipeline 내부에서는 URL·operation·로그 문맥을 선택하기 위한 업무 유형 값을 사용할 수 있지만 HTTP body에 별도 `businessType`을 추가하지 않는다.

## 3. 업무 유형 설정

공고 목록 source 설정은 한 곳에서 다음 값을 제공한다.

```text
business type
source operation
환경 변수 이름
기본 나라장터 URL
TaskGroup ID
```

업무별 기본 URL:

```text
CONSTRUCTION -> .../getBidPblancListInfoCnstwk
GOODS        -> .../getBidPblancListInfoThng
SERVICE      -> .../getBidPblancListInfoServc
```

환경 변수는 의미가 드러나는 세 이름으로 분리한다.

```text
NARA_BID_NOTICE_CONSTRUCTION_LIST_URL
NARA_BID_NOTICE_GOODS_LIST_URL
NARA_BID_NOTICE_SERVICE_LIST_URL
```

공용 설정은 유지한다.

- `NARA_SERVICE_KEY`
- `NARA_HTTP_TIMEOUT_SECONDS`
- `NARA_NUM_OF_ROWS`
- Backend base URL과 ingestion token
- `nara_api` Pool

현재 MVP 운영 데이터와 별도 배포 설정이 없다는 전제에서 모호한 `NARA_BID_NOTICE_LIST_URL`을 새 명시적 이름으로 교체한다. Compose 기본값과 `.env.example`을 함께 갱신한다.

## 4. requestKey와 page 계획

기존 canonical 형식을 유지한다.

```text
NARA:{sourceOperation}:div={inqryDiv}:from={from}:to={to}:page={pageNo}:rows={numOfRows}
```

source operation이 다르므로 같은 시간 범위·query type·page 번호의 공사, 물품, 용역 requestKey는 충돌하지 않는다.

page plan에는 Task 실행에 필요한 작은 제어값만 둔다.

```text
queryWindow
sourceOperation 또는 업무 유형 scope
inqryDiv
pageNo
numOfRows
collectionRunId
collectionOperation
```

첫 페이지 Task는 Backend 접수 성공 후 `{pageNo, totalCount}`만 반환한다. 나머지 페이지 Task는 downstream이 사용할 데이터가 없으므로 XCom 값을 만들지 않는다.

```text
나라장터 page 조회
-> source payload request 구성
-> 같은 Task 안에서 Backend 전달
-> Backend 접수 성공
-> 첫 page만 pagination 제어값 반환
```

Backend 전달이 일시 실패해 Airflow가 Task를 재시도하면 같은 조건으로 나라장터를 다시 조회한다. operation을 포함한 같은 requestKey 덕분에 Backend 접수는 멱등하다.

## 5. DAG와 TaskGroup 구조

기존 `nara_bid_notice_enrichment_sync`의 Collection Run 생성과 보강 흐름을 유지한다.

업무 유형마다 하나의 TaskGroup을 만든다.

```text
collect_construction_bid_notices
collect_goods_bid_notices
collect_service_bid_notices
```

각 TaskGroup은 동일한 구조를 사용한다.

```text
REGISTERED_AT first page
-> remaining page plan
-> dynamic mapped remaining page sync
-> registered join

CHANGED_AT first page
-> remaining page plan
-> dynamic mapped remaining page sync
-> changed join

registered join + changed join
-> business type join
```

query join은 첫 페이지가 성공하고 remaining mapping이 0건으로 `SKIPPED`된 정상 상황을 허용해야 한다. 반면 first 또는 remaining page가 실패하면 join을 통과하지 않아야 한다. 기존 zero-length dynamic mapping 경험을 반영해 skip 전파와 실패 전파를 구분하는 trigger rule을 사용한다.

세 business type join을 하나의 목록 전달 완료 join으로 모은다.

```text
construction join
goods join
service join
-> all bid notice pages delivered
-> BID_NOTICE_LIST readiness Sensor
```

readiness는 모든 page task가 끝나기 전에 실행될 수 없다. Backend readiness는 이미 등록된 Job만 집계하므로 이 DAG dependency가 세 업무 유형의 수집 범위를 완성하는 핵심 계약이다.

readiness 통과 후 기존 complete를 한 번 호출한다. 그 결과의 `totalNoticeCount`를 기준으로 면허제한과 참가가능지역의 기존 0건 branch를 실행한다.

## 6. 오류, 재시도와 자원 제한

나라장터 page task는 기존 `build_nara_http_task_kwargs()`를 사용한다.

- 공용 `nara_api` Pool
- 기존 priority weight와 absolute weight rule
- 기존 지수 backoff와 retry 횟수

Backend POST는 같은 page Task 안에 있으므로 Backend 일시 장애도 page Task 전체 재시도가 된다. 외부 API 오류 분류와 `execute_remote_call()` 계약은 변경하지 않는다.

페이지 하나가 최종 실패하면 해당 business/query join과 전체 목록 전달 join이 실행되지 않는다. readiness와 complete, 보강 수집도 시작되지 않는다.

Backend가 접수한 Job의 item 일부만 실패한 경우 readiness 응답의 partially processed/failed item 건수와 기존 complete 정책을 사용한다.

`max_active_runs`와 DAG schedule은 이번 작업에서 변경하지 않는다. 서로 다른 Run은 DB 식별자와 requestKey가 분리되고 나라장터 동시 호출은 Pool이 제한한다.

## 7. 0건 처리

각 업무 유형의 각 query는 첫 페이지를 반드시 Backend에 전달한다. 나라장터 `resultCode=03` 또는 `totalCount=0`이면 itemCount 0인 Job이 생성된다.

따라서 여섯 query가 모두 0건이어도 Backend는 다음 사실을 확인할 수 있다.

```text
공사 등록/변경 조회 완료
물품 등록/변경 조회 완료
용역 등록/변경 조회 완료
모든 Job terminal
실제 공고 0건
```

이 경우 `BID_NOTICE_LIST`는 정상 빈 실행으로 완료하고 면허제한·참가가능지역 외부 호출은 기존 branch에서 생략한다.

## 8. backfill과 운영 범위

통합 DAG는 기존 `window_start`, `window_end`, `collection_mode` 수동 파라미터를 유지하므로 지정 범위의 BACKFILL 실행에서도 세 업무 유형을 동일하게 수집한다.

별도 `nara_bid_backfill_sync`는 schedule이 없는 초기 최소 구현이며 이번 Slice에서 전면 재설계하지 않는다. 운영 주수집과 수동 범위 재수집의 권장 진입점은 통합 DAG로 둔다. 전용 backfill DAG의 장기 역할은 레거시 DAG 정리/복구 작업에서 별도로 확정한다.

## 9. 로깅과 XCom

기존 구조화 로그 필드에 업무 유형 문맥을 추가해 같은 `BID_NOTICE_LIST` operation 안에서도 공사·물품·용역을 구분할 수 있게 한다.

로그에는 다음을 넣지 않는다.

- service key
- authorization token
- 전체 URL query string
- 원문 JSON
- Backend 전체 응답

XCom에는 Collection Run context, page 계획과 첫 페이지 pagination 제어값만 남긴다. 원문 JSON과 나머지 page Backend 응답은 남기지 않는다.

## 10. 구현 Slice

### 단일 수직 Slice: `mat-35-pipeline-business-groups`

업무 유형 설정, payload helper, requestKey operation, 환경설정, 세 TaskGroup, 전체 전달 join, readiness/complete 의존성을 한 번에 완성한다.

helper만 추가하고 실제 DAG가 공사만 수집하는 중간 상태나, 세 API를 호출하지만 readiness가 일부 흐름보다 먼저 실행되는 상태를 Slice 완료로 인정하지 않는다.

## 11. 변경 예상 영역

- `plugins/mate_pipelines/nara/payloads.py`
- 필요한 경우 업무 유형 source 설정 모듈
- `dags/nara_bid_notice_enrichment_sync.py`
- 구조화 로그 context 허용 필드
- `docker-compose.yaml`
- `.env.example`
- 로컬 실행 문서의 환경설정·활성 DAG 설명

README에는 내부 구현 절차를 장황하게 쓰지 않고, 사용자가 알아야 하는 업무별 환경설정과 운영 DAG 역할이 달라질 때만 최소 반영한다.

## 12. 구현 검증

구현 workflow에서는 Python compile, Airflow 3.2.1 DAG import, Task graph/설정 로드, Compose 해석, 저장소 형식 검사와 기존 전체 회귀 실행으로 Slice의 실행 가능성을 확인한다. 구체적인 테스트 시나리오와 테스트 매트릭스는 이 계획에서 선결하지 않는다.

## 13. Cross-repo 계약과 배포 순서

Backend는 먼저 다음을 수용해야 한다.

- 물품·용역 source operation
- Job business type
- 업무 유형별 parser/mapper 저장

Backend와 Pipeline 구현은 저장소가 달라 병렬로 진행한다. 실제 배포와 기능 활성화는 Backend 이후 Pipeline 순서로 수행한다.
