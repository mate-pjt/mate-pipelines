# MAT-11 나라장터 참가가능지역 window 수집 구현 계획

status: approved
readiness: ready
active_track: MAT-11-participation-region-source-collection
linear_issue: MAT-11
parent_issue: MAT-15
repo: mate-pipelines
branch: codex/MAT-11-participation-region-collection

## 0. 현재 상태

MAT-11의 기존 설계가 기다리던 Backend 선행 작업은 모두 완료됐다.

| 기반 작업 | 현재 MAT-11에서 재사용하는 계약 |
|---|---|
| `MAT-37` | 공통 Job의 DB 선점, 처리 토큰, 재시도와 복구 |
| `MAT-38` | 공고 목록 원문의 공통 Job 처리 |
| `MAT-39` | 면허제한 원문의 공통 Job 처리 |
| `MAT-36` | operation별 공통 readiness 조회 API |
| `MAT-43` | 외부 호출 오류 분류와 구조화 로그 |
| `MAT-45` | readiness Sensor와 공고 0건 분기 |
| `MAT-46` | 원문 JSON을 XCom에 넣지 않는 수집·전달 통합 Task |

따라서 MAT-11은 Backend 처리 모델을 새로 만들지 않는다. 최신 `nara_bid_notice_enrichment_sync` DAG의 공고 목록·면허제한 패턴에 참가가능지역 operation을 연결하는 작업이다.

## 1. 목적

기존 30분 단위 공고 보강 DAG에 참가가능지역 window 수집을 추가한다.

```mermaid
flowchart LR
    A["Collection Run 생성"] --> B["공고 목록 수집·전달"]
    B --> C["BID_NOTICE_LIST readiness·complete"]
    C --> D["면허제한 수집·전달"]
    C --> E["참가가능지역 수집·전달"]
    D --> F["LICENSE_LIMIT readiness·complete"]
    E --> G["PARTICIPATION_REGION readiness·complete"]
```

공고 목록이 확정된 뒤 면허제한과 참가가능지역은 서로 기다리지 않고 독립적으로 실행한다. 두 operation 모두 같은 `collectionRunId`와 같은 조회 window를 사용한다.

## 2. 책임 경계

### 2.1 Airflow

- 30분 수집 window와 수동 backfill window를 결정한다.
- 나라장터 참가가능지역 API를 page 단위로 호출한다.
- 받은 원문과 요청 메타데이터를 같은 Task 안에서 Backend에 전달한다.
- 첫 page의 작은 pagination 정보만 다음 Task에 전달한다.
- 해당 operation의 공통 Job이 끝날 때까지 readiness를 확인한다.
- 전체 page Job이 정상적인 terminal 상태가 되면 complete를 호출한다.

### 2.2 Backend

- 원문 JSON을 `requestKey` 기준으로 멱등 저장한다.
- 원문과 공통 처리 Job을 하나의 트랜잭션으로 연결한다.
- 이번 Collection Run에 속한 공고만 참가가능지역 처리 대상으로 삼는다.
- 지역명 파싱, 지역 마스터 매칭, 결과와 item 실패를 저장한다.
- 공통 Job의 처리 상태와 성공·실패·제외 건수를 관리한다.
- complete에서 공고별 `HAS_ROWS`, `NO_ROWS`, `FETCH_FAILED`와 operation 결과를 확정한다.

Airflow는 참가가능지역 이름을 해석하거나 공고-지역 관계를 직접 만들지 않는다.

## 3. 확정 동작

### 3.1 기존 DAG 확장

새 운영 DAG를 만들지 않고 다음 DAG를 확장한다.

```text
dags/nara_bid_notice_enrichment_sync.py
```

운영 schedule은 현재와 같이 30분마다 실행하며 `catchup=False`를 유지한다. 수동 실행의 `window_start`, `window_end`, `collection_mode` 처리도 바꾸지 않는다.

Collection Run 생성 시 operation 목록은 다음 세 개가 된다.

```text
BID_NOTICE_LIST
LICENSE_LIMIT
PARTICIPATION_REGION
```

### 3.2 면허제한과 참가가능지역 병렬 실행

두 보강 작업은 공고 목록 완료 결과만 공유하고 서로의 결과에는 의존하지 않는다.

```text
BID_NOTICE_LIST complete
├─ LICENSE_LIMIT
└─ PARTICIPATION_REGION
```

한 branch의 실패가 다른 branch의 실행 순서를 막는 의존성을 만들지 않는다. 다만 Airflow DAG Run 자체는 어느 필수 branch든 최종 실패하면 실패로 끝난다.

### 3.3 수집과 Backend 전달을 하나의 Task로 처리

각 page Task는 다음 순서로 실행한다.

```text
나라장터 page 조회
-> source payload envelope 생성
-> Backend 원문 접수 API 호출
-> Backend 접수 성공
-> pagination에 필요한 작은 값만 반환
```

원문 JSON은 Task의 지역 변수에만 존재하며 XCom이나 로그에 넣지 않는다.

- 첫 page Task 반환: `pageNo`, `totalCount`
- 나머지 mapped page Task: 반환값 없음, `do_xcom_push=False`

Backend 전달이 실패하면 Task 전체가 실패하고 Airflow 재시도는 같은 window와 page를 나라장터에서 다시 조회한다. 동일한 요청은 같은 `requestKey`를 사용하므로 Backend가 중복 원문과 중복 Job 생성을 막는다.

### 3.4 공고 0건

`BID_NOTICE_LIST complete` 응답의 `totalNoticeCount`가 0이면 참가가능지역 외부 API를 호출하지 않고 원문 Job도 만들지 않는다.

```text
기준 공고 0건
-> 참가가능지역 외부 API 생략
-> 참가가능지역 원문 POST 없음
-> branch join
-> PARTICIPATION_REGION readiness 조회
-> Backend의 "기준 공고 0건 + Job 0건" 정상 빈 작업 판정
-> PARTICIPATION_REGION complete
```

기준 공고 0건인데 참가가능지역 Job이 존재하는 상태는 Backend가 데이터 불변식 오류로 거부한다. Airflow는 이런 상태를 정상 빈 결과로 우회하지 않는다.

### 3.5 readiness와 complete

현재 공통 Sensor를 참가가능지역에도 재사용한다.

```text
mode: reschedule
poke interval: 60초
timeout: 30분
```

판정은 현재 공고 목록·면허제한과 동일하다.

```text
failedPayloadCount > 0
-> 즉시 DAG 실패
-> complete 호출 안 함

pendingPayloadCount > 0
-> worker slot 반납
-> 다음 주기에 다시 조회

pendingPayloadCount = 0, readyToComplete = true
-> Sensor 성공
-> complete 호출

pendingPayloadCount = 0, readyToComplete = false
-> 계약상 모순
-> 즉시 DAG 실패
```

`PARTIALLY_PROCESSED`는 정상 결과와 item 실패가 함께 보존된 terminal 상태다. 이는 `failedPayloadCount`가 아니므로 readiness가 허용하고 Backend complete가 최종 operation 결과를 확정한다.

## 4. 나라장터 계약

### 4.1 Operation과 URL

```text
operation: getBidPblancListInfoPrtcptPsblRgn
default URL:
https://apis.data.go.kr/1230000/ad/BidPublicInfoService/getBidPblancListInfoPrtcptPsblRgn
```

운영 환경에서는 다음 환경변수로 URL을 바꿀 수 있게 한다.

```text
NARA_PARTICIPATION_REGION_URL
```

### 4.2 Window 요청 파라미터

```text
serviceKey
inqryDiv = 1
inqryBgnDt
inqryEndDt
pageNo
numOfRows
type = json
```

`serviceKey`는 나라장터 호출에만 사용하고 Backend의 `requestParams`와 로그에는 포함하지 않는다.

기본 page 크기는 기존 승인안과 같이 `999`로 두며 다음 값을 지원한다.

```text
DAG param: participation_region_num_of_rows
env: NARA_PARTICIPATION_REGION_NUM_OF_ROWS
```

첫 page의 `totalCount`로 page 수를 계산하고 page 2 이상을 Dynamic Task Mapping으로 실행한다. 나라장터 `resultCode=03`은 원문을 바꾸지 않은 채 정상 0건으로 해석한다.

### 4.3 오류 분류

나라장터 HTTP·JSON·업무 오류는 MAT-43에서 확정한 `NaraApiError`와 `RemoteCallError` 분류를 그대로 사용한다.

- timeout, 연결 실패, 재시도 가능한 HTTP/업무 오류: Airflow Task 재시도 대상
- 잘못된 요청, 인증, 응답 계약 오류: 즉시 실패
- 원문 객체를 정상적으로 만들 수 있으면 Backend에 먼저 보존한 뒤 `totalCount` 계약을 확인한다.

## 5. Backend 접수 계약

### 5.1 Endpoint

```http
POST /internal/v1/nara/bid-notice-participation-regions/source-payloads
```

Backend의 현재 request DTO에 맞춰 다음 형태로 전달한다.

```json
{
  "source": "NARA",
  "operation": "getBidPblancListInfoPrtcptPsblRgn",
  "requestKey": "NARA:getBidPblancListInfoPrtcptPsblRgn:div=1:from=202607180000:to=202607180029:page=1:rows=999",
  "requestParams": {
    "inqryDiv": "1",
    "inqryBgnDt": "202607180000",
    "inqryEndDt": "202607180029",
    "pageNo": 1,
    "numOfRows": 999,
    "type": "json"
  },
  "payloadJson": {
    "response": {
      "header": {},
      "body": {}
    }
  },
  "fetchedAt": "2026-07-18T00:30:02+09:00",
  "requestScope": "WINDOW",
  "collectionRunId": 101,
  "collectionOperation": "PARTICIPATION_REGION"
}
```

`collectionMode`, `serviceKey`, 전체 URL은 Backend request에 추가하지 않는다. `bidNtceNo`, `bidNtceOrd`는 `BID_NOTICE` 단건 scope에서만 필요하므로 window 수집에서는 보내지 않는다.

### 5.2 Request key

동일 window와 page는 항상 같은 key를 생성한다.

```text
source
operation
inqryDiv
window 시작과 종료
pageNo
numOfRows
```

현재 `keys.py`의 window request key 규칙을 재사용해 별도의 임의 포맷을 만들지 않는다.

### 5.3 접수 응답

현재 공통 Backend client의 허용 상태를 그대로 사용한다.

```text
RECEIVED
PROCESSED
PARTIALLY_PROCESSED
```

접수 HTTP 성공은 원문과 Job이 안전하게 저장됐다는 뜻이며, 지역 정규화 완료를 뜻하지 않는다. 최종 처리 여부는 readiness로 확인한다.

## 6. DAG Graph

```mermaid
flowchart TD
    A["BID_NOTICE_LIST complete"] --> B{"totalNoticeCount > 0?"}
    A --> C{"totalNoticeCount > 0?"}

    B -->|Yes| D["면허제한 first page 수집·전달"]
    B -->|No| E["면허제한 외부 호출 생략"]
    D --> F["면허제한 remaining pages 수집·전달"]
    E --> G["면허제한 join"]
    D --> G
    F --> G
    G --> H["LICENSE_LIMIT readiness"]
    H --> I["LICENSE_LIMIT complete"]

    C -->|Yes| J["참가가능지역 first page 수집·전달"]
    C -->|No| K["참가가능지역 외부 호출 생략"]
    J --> L["참가가능지역 remaining pages 수집·전달"]
    K --> M["참가가능지역 join"]
    J --> M
    L --> M
    M --> N["PARTICIPATION_REGION readiness"]
    N --> O["PARTICIPATION_REGION complete"]
```

참가가능지역 branch의 join과 Sensor는 면허제한에서 이미 검증된 `none_failed_min_one_success` 구조를 따른다. 선택되지 않은 branch의 `SKIPPED`가 readiness까지 전파되지 않도록 하고, 실제 수집 Task 실패가 skip 경로를 통해 성공으로 우회되지 않게 한다.

## 7. 나라장터 호출 동시성

참가가능지역 branch가 추가되면 한 DAG 안에서 면허제한과 참가가능지역 mapped Task가 동시에 나라장터를 호출할 수 있다. 또한 별도 schedule과 수동 실행을 가진 기존 나라장터 DAG도 같은 Airflow 환경에서 실행될 수 있으므로, 저장소의 모든 나라장터 HTTP Task에 공용 Pool을 적용한다.

```text
pool name: nara_api
initial slots: 4
```

Pool은 실제 나라장터 HTTP 호출을 수행하는 Task에만 적용한다.

- 공고 목록 first/remaining page sync
- 면허제한 first/remaining page sync
- 참가가능지역 first/remaining page sync
- 기존 증분 공고의 등록/변경 page 수집
- 수동 backfill 공고 page 수집
- 기존 단건 면허제한 first/remaining page 수집
- 업종 마스터 first/remaining page 수집

Backend POST는 page Task 안에 함께 있지만 Pool slot은 나라장터 호출과 Backend 전달이 끝날 때까지 같은 Task가 보유한다. 현재 Task를 다시 분리해 XCom 원문을 만들지 않기 위한 보수적인 선택이다.

page 계획, branch, Backend target 조회, Backend POST, readiness, complete에는 Pool을 적용하지 않는다. Pool이 없는 환경에서 Task가 무기한 queued 상태가 되지 않도록 현재 로컬 Docker Compose 초기화에서 `nara_api` Pool 생성을 보장한다. 운영 배포 구성과 Pool provisioning은 운영 환경을 분리할 때 별도 작업으로 다룬다.

## 8. 구현 파일과 책임

### 8.1 신규 참가가능지역 payload 모듈

```text
plugins/mate_pipelines/nara/participation_region_payloads.py
```

다음을 한 모듈에 둔다.

- operation, Backend endpoint, 기본 나라장터 URL과 page 크기
- window request metadata 생성
- 나라장터 참가가능지역 window page 호출
- source payload envelope 생성
- `totalCount` 해석
- 첫 page 결과로 remaining page plan 생성

면허제한 window payload 모듈의 구조와 오류 타입 경계를 따른다.

### 8.2 나라장터 client

```text
plugins/mate_pipelines/nara/client.py
```

참가가능지역 window params와 page fetch 함수를 추가한다. HTTP 처리와 resultCode 분류는 기존 `_fetch_nara_json`을 재사용한다.

### 8.3 Request key

```text
plugins/mate_pipelines/nara/keys.py
```

기존 window key 생성 규칙으로 참가가능지역 key를 만들 수 있으면 그대로 사용한다. 이름이 있는 얇은 wrapper가 호출부 의미를 명확하게 만드는 경우에만 추가한다.

### 8.4 Enrichment DAG

```text
dags/nara_bid_notice_enrichment_sync.py
```

- Collection Run operation에 `PARTICIPATION_REGION` 추가
- 참가가능지역 page 크기 param/env 반영
- 공고 0건 branch와 join 추가
- first/remaining page 수집·전달 Task 추가
- 기존 공통 readiness Sensor 연결
- 참가가능지역 complete Task 추가
- 면허제한과 참가가능지역을 공고 완료 뒤 병렬 연결
- 나라장터 호출 Task에 공용 Pool 적용
- DAG 설명과 태그를 실제 세 operation에 맞게 갱신

### 8.5 실행 환경

```text
docker-compose.yaml의 로컬 Airflow 초기화 경계
```

현재 로컬 초기화 구조를 확인해 중복 생성에도 안전한 방식으로 `nara_api` Pool을 보장한다. DAG import 시 DB를 변경하는 방식은 사용하지 않는다. 운영 배포 구성은 이번 계획의 비목표다.

Backend client, readiness client, 로깅 helper는 현재 generic 구현으로 계약을 만족하므로 변경하지 않는다. 실제 구현 중 Backend 응답 계약 차이가 확인될 때만 범위를 다시 보고한다.

## 9. 구현 단위

이번 작업은 하나의 실행 가능한 수직 Slice로 완료한다.

```text
참가가능지역 source contract
-> page 수집과 source payload 생성
-> Backend 전달
-> 공고 0건 분기와 dynamic mapping
-> readiness
-> complete
-> 병렬 graph와 Pool 적용
```

payload helper만 만들고 DAG에서 호출하지 않거나, DAG가 신규 operation을 등록했는데 실행 handler가 없는 중간 상태로 종료하지 않는다. 구현 agent는 내부 작업 순서를 나눌 수 있지만 Slice 완료 시점에는 DAG import와 실제 실행 graph가 모두 완결돼야 한다.

## 10. 실패와 재실행

### 10.1 나라장터 또는 Backend 전달 실패

해당 page Task가 실패한다. downstream readiness와 complete는 실행되지 않는다. Airflow 재시도는 동일한 window/page 조건과 requestKey로 page 전체를 다시 실행한다.

### 10.2 Backend 비동기 처리 지연

공통 Sensor가 worker slot을 반납하고 다시 조회한다. complete API의 오류 응답을 대기 신호로 사용하지 않는다.

### 10.3 Page 전체 처리 실패

공통 Job이 `FAILED`가 되면 `failedPayloadCount`가 증가한다. Sensor가 DAG를 실패시키고 complete를 호출하지 않는다.

### 10.4 Item 일부 실패

공통 Job은 `PARTIALLY_PROCESSED`가 된다. 정상 데이터와 실패 기록이 모두 Backend에 남으므로 readiness와 complete를 진행한다.

### 10.5 Sensor timeout

complete를 호출하지 않고 Sensor가 실패한다. 이미 접수된 원문과 Job은 Backend에 남으며, Backend recovery와 Airflow 재실행의 멱등 계약을 사용한다.

### 10.6 DAG 재실행

- 같은 Collection Run key는 기존 run을 반환한다.
- 같은 source `requestKey`는 기존 원문과 Job을 반환한다.
- 처리 중복은 Backend DB claim과 processing token이 막는다.
- complete 재호출은 기존 완료 결과를 반환한다.

## 11. 구현 검증

구현 단계에서는 다음으로 코드가 실행 가능한 상태인지 확인한다.

```text
Python 전체 compile
Airflow 3.2.1 DAG import error 0건
nara_bid_notice_enrichment_sync graph와 mapped Task 로드 확인
Docker Compose 설정 해석
기존 저장소 전체 검사 명령
git diff --check
.agents/bin/workflow check
```

## 12. 비목표

- Backend 지역명 파싱·매칭 정책 변경
- 공통 Job, readiness, complete API 변경
- 참가가능지역 단건 repair DAG
- 관리자 재처리 UI/API
- 물품·용역 전체 확장
- 기초금액과 A값 수집
- 첨부파일 수집
- 추천·검색에서 지역 이력 확장 적용
- Kafka, RabbitMQ, 별도 임시 원문 저장소 도입
- 운영용 Airflow 배포 구성과 Pool provisioning

## 13. 완료 조건

- 참가가능지역이 Collection Run operation으로 등록된다.
- 기준 공고가 있으면 같은 window의 참가가능지역 모든 page를 수집해 Backend에 전달한다.
- 원문 JSON이 Airflow XCom과 구조화 로그에 남지 않는다.
- 기준 공고가 0건이면 외부 호출과 원문 Job 없이 정상 빈 operation으로 완료된다.
- 면허제한과 참가가능지역이 공고 목록 완료 후 병렬 실행된다.
- 공통 readiness 계약에 따라 대기, 실패, complete가 구분된다.
- page Task 재시도와 DAG 재실행이 Backend 멱등 계약을 사용한다.
- 저장소의 모든 나라장터 HTTP Task가 공용 Pool을 사용해 동시 호출을 제한한다.
- DAG가 최신 Airflow 환경에서 정상 import되고 현재 공고·면허제한 흐름을 깨뜨리지 않는다.

## 14. 참고

- `mate-docs/docs/domain/participation-region.md`
- `mate-docs/docs/architecture/nara-source-payload-processing-jobs.md`
- `mate-docs/docs/architecture/data-pipeline-airflow.md`
- `mate-docs/docs/decisions/ADR-0005-window-collection-run-pattern.md`
- Linear `MAT-11`, `MAT-15`, `MAT-36`, `MAT-37`, `MAT-38`, `MAT-39`
