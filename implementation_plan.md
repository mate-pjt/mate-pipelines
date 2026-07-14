# MAT-11 나라장터 참가가능지역 window 수집 설계안

status: approved
readiness: blocked
active_track: MAT-11-participation-region-source-collection
linear_issue: MAT-11
parent_issue: MAT-15
repo: mate-pipelines
phase: blocked-by-backend

## 0. 구현 시작 조건

MAT-11의 설계는 승인됐지만, 다음 backend 계약이 준비되기 전에는 구현을 시작하지 않는다.

| 선행 이슈 | 필요한 이유 |
|---|---|
| `MAT-38` | 공고 목록 원문 처리도 공통 비동기 Job 구조로 맞춰야 한다. |
| `MAT-39` | 면허제한 원문 처리도 공통 비동기 Job 구조로 맞춰야 한다. |
| `MAT-36` | 모든 원문 처리 종류에 공통으로 사용할 operation readiness 계약을 제공해야 한다. |

`MAT-38`, `MAT-39`, `MAT-36`이 완료되면 이 파일의 `readiness`를 `ready`, `phase`를 `ready-for-implementation`으로 바꾸고 MAT-11 구현 workflow를 시작한다. 참가가능지역 처리의 중복·유실을 막는 `MAT-37`은 완료됐다.

## 1. 이번 Track의 목적

기존 `nara_bid_notice_enrichment_sync` DAG에 참가가능지역 수집 branch를 추가한다.

공고 목록을 먼저 확정한 뒤 면허제한과 참가가능지역을 병렬로 수집한다.

```mermaid
flowchart LR
    A["Collection Run 생성"] --> B["공고 목록 window 수집"]
    B --> C["BID_NOTICE_LIST complete"]
    C --> D["면허제한 window 수집"]
    C --> E["참가가능지역 window 수집"]
    D --> F["LICENSE_LIMIT complete"]
    E --> G["Backend 비동기 정규화 대기"]
    G --> H["PARTICIPATION_REGION complete"]
```

Airflow는 나라장터 응답 원본을 해석해 최종 지역 관계를 만들지 않는다.

```text
Airflow 책임
-> 수집 window 결정
-> 나라장터 API 호출과 페이지 순회
-> 원본 JSON과 요청 메타데이터 전달
-> backend 처리 완료 준비 상태 확인
-> operation complete 호출

Backend 책임
-> 원본 JSON 영속화
-> 공고 scope 필터링
-> 지역명 파싱과 지역 마스터 매칭
-> 공고-참가가능지역 upsert
-> item 실패와 처리 상태 기록
-> HAS_ROWS / NO_ROWS / FETCH_FAILED 확정
```

## 2. 핵심 결정

### 2.1 기존 Enrichment DAG를 확장한다

새 운영 주수집 DAG를 만들지 않는다.

대상 파일:

```text
dags/nara_bid_notice_enrichment_sync.py
```

같은 시간 범위와 `collectionRunId`를 사용하는 공고 목록, 면허제한, 참가가능지역이 한 DAG에 있어야 전체 흐름과 실패 지점을 Airflow UI에서 한 번에 볼 수 있다.

단건 repair와 관리자 재처리는 운영 주수집과 성격이 다르므로 별도 후속 DAG로 유지한다.

### 2.2 공고 목록 뒤에서 면허제한과 참가가능지역을 병렬 실행한다

두 보강 정보는 서로의 결과를 필요로 하지 않는다. 둘 다 이번 run의 기준 공고 목록만 필요하다.

```text
BID_NOTICE_LIST complete
├─ LICENSE_LIMIT branch
└─ PARTICIPATION_REGION branch
```

참가가능지역 실패 때문에 면허제한 수집까지 기다리거나 실패하게 만들지 않는다. 각 operation은 자신의 상태를 독립적으로 완료한다.

### 2.3 나라장터 호출 task만 공용 Airflow Pool을 사용한다

병렬 branch와 dynamic task mapping으로 나라장터 API 호출이 한꺼번에 증가할 수 있다.

외부 API를 직접 호출하는 task에만 공용 Pool을 적용한다.

```text
pool name: nara_api
초기 slot 수: 4
```

적용 대상:

- 공고 목록 API 호출 task
- 면허제한 API 호출 task
- 참가가능지역 API 호출 task

적용하지 않는 대상:

- backend source payload POST
- backend readiness 조회
- operation complete 호출
- 페이지 계획 생성

Pool이 만들어지지 않으면 task가 계속 queued 상태에 머물 수 있다. 로컬/운영 설정 문서에 다음 생성 절차를 추가한다.

```bash
airflow pools set nara_api 4 "나라장터 OpenAPI 공용 호출 제한"
```

slot 수는 실제 API 계정 한도와 실행 시간을 관찰한 뒤 조정한다. DAG별 `max_active_tasks`만 사용하면 다른 나라장터 DAG와 호출량을 공유하지 못하므로 공용 Pool을 기준으로 한다.

### 2.4 공고가 0건이어도 operation은 명시적으로 완료한다

`BID_NOTICE_LIST complete` 응답의 `totalNoticeCount`가 0이면 나라장터 면허제한·참가가능지역 API는 호출하지 않는다.

```text
totalNoticeCount = 0
-> LICENSE_LIMIT 외부 API 호출 생략
-> PARTICIPATION_REGION 외부 API 호출 생략
-> LICENSE_LIMIT complete 호출
-> PARTICIPATION_REGION complete 호출
```

외부 API 호출을 생략하더라도 operation complete는 호출한다. 그래야 backend가 각 operation을 정상적인 빈 결과로 확정하고 collection run 전체를 끝낼 수 있다.

### 2.5 원본 접수와 정규화 완료를 구분한다

참가가능지역 backend ingest API가 성공했다는 것은 원본 JSON 저장이 끝났다는 뜻이다.

```text
Airflow POST 성공
-> source payload RECEIVED 저장 완료
-> backend 비동기 정규화는 아직 진행 중일 수 있음
```

따라서 모든 페이지 POST 직후 `PARTICIPATION_REGION complete`를 호출하지 않는다.

```text
모든 원본 POST
-> readiness Sensor
-> pendingPayloadCount == 0 확인
-> PARTICIPATION_REGION complete
```

## 3. 외부 API와 Backend 계약

### 3.1 나라장터 참가가능지역 API

Operation:

```text
getBidPblancListInfoPrtcptPsblRgn
```

window 조회 기준:

```text
inqryDiv = 1
inqryBgnDt = collection run window 시작
inqryEndDt = collection run window 종료
pageNo
numOfRows
```

첫 페이지를 조회해 `totalCount`를 확인한 뒤 남은 page plan을 생성한다.

```text
totalCount = 0
-> 남은 page plan 없음

totalCount = 2,301, numOfRows = 999
-> page 1은 이미 조회
-> page 2, 3을 dynamic task mapping으로 조회
```

### 3.2 참가가능지역 원본 저장 API

```http
POST /internal/v1/nara/bid-notice-participation-regions/source-payloads
```

전달 예시:

```json
{
  "source": "NARA",
  "operation": "getBidPblancListInfoPrtcptPsblRgn",
  "collectionMode": "INCREMENTAL",
  "requestKey": "NARA:getBidPblancListInfoPrtcptPsblRgn:window=202607121000-202607121029:page=1:rows=999",
  "requestParams": {
    "inqryDiv": "1",
    "inqryBgnDt": "202607121000",
    "inqryEndDt": "202607121029",
    "pageNo": 1,
    "numOfRows": 999
  },
  "payloadJson": {
    "response": {
      "header": {},
      "body": {}
    }
  },
  "fetchedAt": "2026-07-12T10:30:02+09:00",
  "requestScope": "WINDOW",
  "collectionRunId": 101,
  "collectionOperation": "PARTICIPATION_REGION"
}
```

`payloadJson`은 나라장터 응답 원본을 가공하지 않고 보존한다. `serviceKey`는 `requestParams`에 넣지 않는다.

### 3.3 readiness 조회 API

MAT-36에서 제공할 계약:

```http
GET /internal/v1/nara/collection-runs/{collectionRunId}/operations/PARTICIPATION_REGION/readiness
```

응답 예시:

```json
{
  "collectionRunId": 101,
  "operation": "PARTICIPATION_REGION",
  "sourcePayloadCount": 3,
  "pendingPayloadCount": 1,
  "failedPayloadCount": 0,
  "readyToComplete": false
}
```

`readyToComplete`는 전체 성공 여부가 아니다.

```text
pendingPayloadCount > 0
-> 아직 최종 결과를 계산할 수 없음

pendingPayloadCount = 0, failedPayloadCount = 0
-> 전체 처리 종료, complete 가능

pendingPayloadCount = 0, failedPayloadCount > 0
-> 실패는 있지만 terminal 상태, complete 가능
```

실패 payload가 있어도 `complete`를 호출한다. backend가 전체 결과를 보고 `COMPLETED` 또는 `PARTIALLY_FAILED`를 확정한다.

### 3.4 operation complete API

```http
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/PARTICIPATION_REGION/complete
```

Airflow는 `readyToComplete=true`를 확인한 뒤 호출한다. complete 호출은 retry될 수 있으므로 backend의 멱등 계약을 사용한다.

## 4. Readiness Sensor 정책

추천 기준:

```text
poke interval: 10초
timeout: 10분
mode: reschedule
```

Sensor는 10초마다 readiness API를 호출한다.

```text
readyToComplete=false
-> worker slot을 반납하고 10초 뒤 다시 확인

readyToComplete=true
-> Sensor 성공
-> operation complete로 진행
```

`reschedule`을 사용해 대기 중 worker slot을 계속 점유하지 않는다.

10분 안에 준비되지 않으면 Sensor task가 실패한다. Airflow task retry에서는 원본을 다시 수집하지 않고 readiness부터 다시 확인할 수 있도록 task dependency와 재시도 범위를 분리한다.

환경변수/params 후보:

```text
MATE_BACKEND_READINESS_POKE_INTERVAL_SECONDS=10
MATE_BACKEND_READINESS_TIMEOUT_SECONDS=600
```

기본값은 코드에 두되 운영 환경에서 조정할 수 있게 한다.

## 5. DAG Task Graph

추천 graph:

```text
build_collection_window
-> create_collection_run
-> collect/post bid notice pages
-> complete_bid_notice_list_operation
   ├─ decide_license_limit_collection
   │  ├─ 공고 있음: collect/post license pages
   │  └─ 공고 없음: 외부 호출 생략
   │  -> complete_license_limit_operation
   │
   └─ decide_participation_region_collection
      ├─ 공고 있음:
      │  -> collect first participant page
      │  -> build remaining page plans
      │  -> collect/post remaining pages
      │  -> wait_participation_region_readiness
      └─ 공고 없음:
         -> 외부 호출과 Sensor 생략
      -> complete_participation_region_operation
```

빈 run에서도 두 complete task가 실행되도록 branching과 `trigger_rule`을 테스트한다. branch 때문에 complete가 의도하지 않게 `skipped`되지 않아야 한다.

## 6. 예상 변경 파일

구현 agent는 실제 코드 상태에 따라 파일 경계를 조정할 수 있지만 책임은 다음처럼 나눈다.

### 6.1 나라장터 client

```text
plugins/mate_pipelines/nara/client.py
```

- 참가가능지역 window request params 생성
- HTTP GET 호출
- 기존 timeout, service key, JSON 오류 처리 패턴 재사용

### 6.2 참가가능지역 payload 모듈

새 파일 후보:

```text
plugins/mate_pipelines/nara/participation_region_payloads.py
```

- operation/endpoint 상수
- request metadata 생성
- `totalCount` 추출
- 남은 page plan 생성
- requestKey 생성
- 원본 source payload envelope 생성
- 나라장터 응답 구조 검증

### 6.3 Request key

```text
plugins/mate_pipelines/nara/keys.py
```

동일 window/page/rows 요청은 같은 key를 생성한다.

```text
source
operation
collection mode
window start/end
pageNo
numOfRows
```

Airflow retry와 같은 window 재실행에서 backend unique requestKey가 중복 원본 row 생성을 막는다.

### 6.4 Backend client

```text
plugins/mate_pipelines/backend/client.py
```

- operation readiness GET 함수
- CommonResponse unwrap 재사용
- 필수 숫자/boolean 필드 검증
- run ID와 operation 응답 일치 검증
- `readyToComplete` 반환

readiness가 false인 것은 오류가 아니다. Sensor가 다시 확인해야 하는 정상 대기 상태다.

### 6.5 Enrichment DAG

```text
dags/nara_bid_notice_enrichment_sync.py
```

- collection run operations에 `PARTICIPATION_REGION` 추가
- 참가가능지역 `numOfRows` param/env 추가
- 면허제한/참가가능지역 병렬 branch
- 빈 run 분기
- 참가가능지역 first/remaining page dynamic mapping
- backend POST
- readiness Sensor
- participant complete
- 나라장터 collect task에 `nara_api` Pool 적용

### 6.6 테스트

```text
tests/test_nara_participation_region_payloads.py
tests/test_backend_client_and_runtime_config.py
tests/test_nara_bid_notice_enrichment_dag.py
```

기존 test 파일을 확장하거나 책임이 명확하면 새 파일을 만든다.

## 7. 구현 순서

기능 구현 agent가 review 가능한 작은 단위로 세부 slice를 확정한다. 권장 순서는 다음과 같다.

1. 참가가능지역 API params, 원본 payload, requestKey, pagination helper
2. Backend readiness client와 응답 검증
3. 기존 DAG에 operation 등록 및 참가가능지역 직렬 branch 연결
4. 빈 run 분기와 complete 수렴
5. 면허제한/참가가능지역 병렬화
6. 나라장터 공용 Pool 적용 및 운영 설정 문서
7. Sensor timeout/retry와 전체 DAG graph 검증

먼저 직렬로 정확한 branch를 만든 뒤 최종 graph에서 병렬화하면 dependency 실수를 좁혀서 확인하기 쉽다.

## 8. 실패와 재시도

### 8.1 나라장터 API 호출 실패

해당 page collect task가 실패한다. backend에 불완전한 page를 전달하거나 operation complete를 호출하지 않는다.

Airflow retry는 같은 request params와 requestKey를 사용한다.

### 8.2 Backend 원본 저장 실패

해당 POST task가 실패한다. 모든 page POST가 성공하기 전에는 Sensor와 complete로 진행하지 않는다.

### 8.3 Backend 비동기 정규화 지연

Sensor가 readiness를 다시 확인한다. complete API 오류를 polling 신호로 사용하지 않는다.

### 8.4 Backend payload 일부 실패

`failedPayloadCount > 0`, `pendingPayloadCount = 0`이면 Sensor는 성공한다. complete 호출 후 backend의 `PARTIALLY_FAILED` 결과를 기록한다.

### 8.5 Sensor timeout

operation complete를 호출하지 않고 task를 실패시킨다. 재시도 시 readiness부터 다시 확인한다. 이미 처리 완료된 payload를 다시 수집할 필요는 없다.

### 8.6 DAG 전체 재실행

- 같은 collection run key는 기존 run을 반환한다.
- 같은 requestKey는 기존 source payload를 반환한다.
- complete는 중복 호출되어도 기존 완료 결과를 반환한다.
- backend 정규화는 MAT-37의 DB claim과 upsert로 재진입을 보호한다.

## 9. 검증 기준

### 9.1 Payload helper

- 기간, page, rows가 나라장터 request에 정확히 들어간다.
- service key는 backend request metadata에 포함되지 않는다.
- 나라장터 JSON 원본이 `payloadJson`에 그대로 들어간다.
- 동일 입력은 동일 requestKey를 만든다.
- `totalCount=0`, 1 page, 여러 page를 정확히 계산한다.
- malformed response는 명시적인 예외가 된다.

### 9.2 Backend readiness client

- CommonResponse를 정상적으로 unwrap한다.
- `readyToComplete=false`를 예외로 취급하지 않는다.
- 잘못된 run ID, operation, 필드 타입은 예외가 된다.
- HTTP 오류와 backend business 오류를 구분해 실패한다.

### 9.3 DAG graph

- `BID_NOTICE_LIST complete` 전에는 두 enrichment branch가 시작되지 않는다.
- 면허제한과 참가가능지역 branch 사이에 불필요한 dependency가 없다.
- 참가가능지역 모든 POST 뒤에 Sensor가 실행된다.
- Sensor 성공 뒤에만 participant complete가 실행된다.
- 공고 0건이면 두 외부 API branch가 생략되고 두 complete는 실행된다.
- collect task만 `nara_api` Pool을 사용한다.
- 참가가능지역 page 2 이상은 dynamic task mapping으로 실행된다.

### 9.4 명령

구현 완료 후 저장소의 기존 QC 명령을 따른다.

최소 확인 대상:

```bash
python -m pytest tests/test_nara_participation_region_payloads.py
python -m pytest tests/test_backend_client_and_runtime_config.py
python -m pytest tests/test_nara_bid_notice_enrichment_dag.py
python -m pytest
```

## 10. 이번 Track에서 하지 않는 것

- backend 지역명 파싱과 매칭 수정
- MAT-36 readiness API 구현
- MAT-37 DB claim/recovery 구현
- 참가가능지역 단건 repair DAG
- 관리자 수동 재처리 UI/API
- 기초금액 수집
- 물품·용역 전체 확장
- 추천/검색 API에서 지역 이력 확장 적용
- Kafka/RabbitMQ 도입

## 11. 완료 기준

- 참가가능지역 window API의 모든 페이지를 수집한다.
- 나라장터 원본과 요청 메타데이터를 backend 계약에 맞게 전달한다.
- 참가가능지역 정규화가 끝날 때까지 worker slot을 장기 점유하지 않고 기다린다.
- 처리 중 payload가 없어진 뒤 participant operation을 완료한다.
- 공고 0건 run도 외부 호출 없이 정상 완료한다.
- 면허제한과 참가가능지역을 병렬 실행하되 나라장터 전체 호출량은 공용 Pool로 제한한다.
- retry와 DAG 재실행에서 원본 및 결과가 중복되지 않는다.
- DAG graph, pagination, readiness, 빈 run, Pool 정책이 테스트로 검증된다.

## 12. 참고 문서

- `mate-docs/docs/domain/participation-region.md`
- `mate-docs/docs/architecture/data-pipeline-airflow.md`
- `mate-docs/docs/decisions/ADR-0005-window-collection-run-pattern.md`
- `mate-docs/docs/features/data/nara-bid-collection-lifecycle.md`
- `mate-docs/docs/study/backend/database-work-claim-and-recovery.md`
- Linear `MAT-15`, `MAT-11`, `MAT-36`, `MAT-37`
