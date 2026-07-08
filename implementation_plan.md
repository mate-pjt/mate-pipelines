# MAT-27 공고 보강 주수집 Enrichment DAG 설계안

status: approved
active_track: MAT-27-bid-notice-enrichment-window-sync
linear_issue: MAT-27
parent_issue: MAT-25
repo: mate-pipelines
phase: ready-for-implementation

## 0. 이번 Track의 목적

이번 track의 목표는 Airflow 주수집 경로를 `collection run + operation complete` 구조로 바꾸는 것이다.

기존 면허제한 DAG는 backend에서 수집 대상 공고를 받은 뒤 공고별로 면허제한 API를 호출하는 흐름이었다.

```text
backend에서 수집 대상 공고 조회
-> 공고 1건씩 면허제한 API 호출
-> backend에 원문 JSON 저장
```

이 방식은 단건 재처리에는 좋지만, 운영 기본 수집으로 쓰기에는 API 호출 수가 너무 많아진다.

이제 기본 수집은 시간 범위 window 기준으로 간다.

```text
Airflow가 이번 수집 시간 범위를 정함
-> backend에 collection run 생성
-> 같은 collectionRunId로 공고 목록 수집
-> BID_NOTICE_LIST complete
-> 같은 collectionRunId로 면허제한 window 수집
-> LICENSE_LIMIT complete
```

backend MAT-26은 이 흐름을 받을 준비가 끝났다. MAT-27은 그 backend 계약을 Airflow에서 실제로 호출하는 주수집 DAG를 만든다.

### Backend 상태명 계약 메모

backend MAT-30에서 원문 JSON 저장 데이터의 부분 성공 상태명을 `PARTIALLY_PROCESSED`로 통일한다.

따라서 MAT-27 구현에서는 backend가 부분 성공을 응답할 때 `PROCESSED_WITH_ERRORS`가 아니라 `PARTIALLY_PROCESSED`를 내려준다고 본다.

```text
전체 성공 -> PROCESSED
일부 item 성공 + 일부 item 실패 -> PARTIALLY_PROCESSED
전체 실패 -> FAILED
```

기존 pipelines client가 `PROCESSED_WITH_ERRORS`를 허용하고 있더라도, 새 구현 기준에서는 legacy 상태로 본다. 이번 MAT-27 작업 중 backend 응답 status 검증을 손보는 경우에는 endpoint별 허용 상태를 좁히고, 새 계약에는 `PARTIALLY_PROCESSED`를 사용한다.

## 1. 이번 Track에서 하는 것

- 새 DAG `nara_bid_notice_enrichment_sync`를 추가한다.
- Airflow가 수집 window를 만든다.
- backend collection run 생성 API를 호출한다.
- 나라장터 공고 목록 API를 window 기준으로 호출한다.
- 공고 목록 원문 JSON을 backend source payload API로 전송한다.
- `BID_NOTICE_LIST` operation complete API를 호출한다.
- 나라장터 면허제한 API를 같은 window 기준으로 호출한다.
- 면허제한 원문 JSON을 backend 면허제한 source payload API로 전송한다.
- `LICENSE_LIMIT` operation complete API를 호출한다.
- DAG 파일은 흐름만 표현하고, 실제 호출/페이로드 생성은 plugin 모듈로 분리한다.

## 2. 이번 Track에서 하지 않는 것

- 기존 단건 면허제한 DAG를 삭제하지 않는다.
- repair DAG를 구현하지 않는다.
- 관리자 수동 재처리 요청 API/UI를 구현하지 않는다.
- backend 재처리 요청 모델/API를 구현하지 않는다.
- 참가가능지역 task를 구현하지 않는다.
- 기초금액 task를 구현하지 않는다.
- 추천 index 갱신 task를 구현하지 않는다.

후속 이슈:

| issue | 내용 |
|---|---|
| `MAT-28` | backend 면허제한 재처리 요청 저장/claim API |
| `MAT-29` | pipelines 면허제한 repair DAG |

## 3. 데이터 흐름 스토리

예를 들어 Airflow가 10:00~10:29 구간을 수집한다고 하자.

먼저 Airflow는 backend에 말한다.

```text
"10:00~10:29 구간 수집을 시작할게."
```

backend는 collection run을 만든다.

```text
collectionRunId = 101
windowStart = 10:00
windowEnd = 10:29
operations = BID_NOTICE_LIST, LICENSE_LIMIT
```

그 다음 Airflow는 공고 목록 API를 호출한다.

```text
나라장터 공고 목록 API
-> 공고 A, B, C, D 발견
-> backend에 원문 JSON 저장
```

backend는 공고를 정규화하고, 이번 run에 들어온 공고를 기억한다.

```text
run 101의 공고 목록 = A, B, C, D
```

Airflow가 `BID_NOTICE_LIST complete`를 호출하면 backend는 "이번 run의 기준 공고 목록은 준비됐다"고 본다.

이제 Airflow는 같은 시간 범위로 면허제한 API를 호출한다.

```text
나라장터 면허제한 API
-> A, C 공고의 면허제한 row만 내려옴
-> backend에 원문 JSON 저장
```

마지막으로 Airflow가 `LICENSE_LIMIT complete`를 호출한다.

backend는 이때 다음 비교를 한다.

```text
run 101의 공고 목록: A, B, C, D
면허제한 row가 나온 공고: A, C

A -> LICENSE_LIMIT / HAS_ROWS
B -> LICENSE_LIMIT / NO_ROWS
C -> LICENSE_LIMIT / HAS_ROWS
D -> LICENSE_LIMIT / NO_ROWS
```

즉 Airflow는 외부 API를 끝까지 조회했다는 사실을 backend에 알려주고, backend는 그 사실을 근거로 공고별 보강 상태를 확정한다.

## 4. DAG 설계

### 4.1 DAG 이름

```text
nara_bid_notice_enrichment_sync
```

이름을 `license_limit_sync`로 두지 않는 이유는, 이 DAG의 목적이 면허제한 하나만 수집하는 것이 아니기 때문이다.

이 DAG는 "이번 window에 들어온 공고를 추천 가능한 상태로 보강하는 주수집 DAG"다. MAT-27에서는 공고 목록과 면허제한까지만 구현하지만, 나중에 참가가능지역/기초금액 task가 같은 DAG에 붙을 수 있다.

### 4.2 Schedule

1차 추천:

```text
manual trigger 가능
30분 주기 운영 가능
catchup=False
```

기본 window는 기존 incremental 공고 수집과 같은 방식으로 잡는다.

예:

```text
10:30 실행 run
-> logical_date 기준 10:00~10:29 window 수집
```

backfill은 처음부터 완벽히 자동화하지 않는다. 다만 DAG params로 windowStart/windowEnd를 받을 수 있게 해서 수동 backfill 가능성은 열어둔다.

## 5. Task 구성

추천 task graph:

```text
build_collection_window
  -> create_collection_run
  -> collect_bid_notice_source_payloads
  -> post_bid_notice_source_payloads_to_backend
  -> complete_bid_notice_list_operation
  -> collect_license_limit_source_payloads
  -> post_license_limit_source_payloads_to_backend
  -> complete_license_limit_operation
```

### 5.1 build_collection_window

이번 DAG run이 담당할 시간 범위를 만든다.

입력:

```text
Airflow logical_date
Airflow params.windowStart
Airflow params.windowEnd
Airflow params.collectionMode
Airflow env/default numOfRows
```

출력 예시:

```json
{
  "collectionMode": "INCREMENTAL",
  "windowStart": "2026-07-07T10:00:00+09:00",
  "windowEnd": "2026-07-07T10:29:59+09:00",
  "inqryBgnDt": "202607071000",
  "inqryEndDt": "202607071029",
  "numOfRows": 999
}
```

### 5.2 create_collection_run

backend에 collection run을 만든다.

Endpoint:

```http
POST /internal/v1/nara/collection-runs
```

Request:

```json
{
  "collectionRunKey": "NARA:ENRICHMENT:INCREMENTAL:202607071000:202607071029",
  "collectionMode": "INCREMENTAL",
  "windowStart": "2026-07-07T10:00:00+09:00",
  "windowEnd": "2026-07-07T10:29:59+09:00",
  "operations": [
    "BID_NOTICE_LIST",
    "LICENSE_LIMIT"
  ]
}
```

Response에서 `collectionRunId`를 받아 이후 task에 넘긴다.

멱등성:

```text
같은 collectionRunKey로 다시 호출되면 backend가 기존 run을 반환한다.
```

### 5.3 collect_bid_notice_source_payloads

나라장터 공고 목록 API를 window로 호출한다.

기존 공고 수집 모듈을 재사용하되, collection run 흐름에 맞게 page별 payload를 만들 수 있어야 한다.

Operation:

```text
GET_BID_PBLANC_LIST_INFO_CNSTWK
```

Request params 예시:

```json
{
  "inqryDiv": "1",
  "inqryBgnDt": "202607071000",
  "inqryEndDt": "202607071029",
  "pageNo": 1,
  "numOfRows": 999,
  "type": "json"
}
```

### 5.4 post_bid_notice_source_payloads_to_backend

공고 목록 원문 JSON을 backend에 전송한다.

Endpoint:

```http
POST /internal/v1/nara/source-payloads
```

Request에 반드시 포함할 값:

```json
{
  "source": "NARA",
  "operation": "GET_BID_PBLANC_LIST_INFO_CNSTWK",
  "collectionMode": "INCREMENTAL",
  "requestKey": "NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:div=1:from=202607071000:to=202607071029:page=1:rows=999",
  "requestParams": {},
  "payloadJson": {},
  "fetchedAt": "2026-07-07T10:30:03+09:00",
  "collectionRunId": 101,
  "collectionOperation": "BID_NOTICE_LIST"
}
```

### 5.5 complete_bid_notice_list_operation

공고 목록 수집 완료를 backend에 알린다.

Endpoint:

```http
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/BID_NOTICE_LIST/complete
```

이 task는 모든 공고 목록 page가 backend에 성공적으로 저장된 뒤 실행되어야 한다.

### 5.6 collect_license_limit_source_payloads

나라장터 면허제한 API를 같은 window로 호출한다.

Operation:

```text
getBidPblancListInfoLicenseLimit
```

Request params 예시:

```json
{
  "inqryDiv": "1",
  "inqryBgnDt": "202607071000",
  "inqryEndDt": "202607071029",
  "pageNo": 1,
  "numOfRows": 999,
  "type": "json"
}
```

이전 단건 방식처럼 `bidNtceNo`, `bidNtceOrd`를 넣지 않는다. 주수집에서는 window 기준으로 호출한다.

### 5.7 post_license_limit_source_payloads_to_backend

면허제한 원문 JSON을 backend에 전송한다.

Endpoint:

```http
POST /internal/v1/nara/bid-notice-license-limits/source-payloads/ingest
```

Request에 반드시 포함할 값:

```json
{
  "source": "NARA",
  "operation": "getBidPblancListInfoLicenseLimit",
  "requestKey": "NARA:getBidPblancListInfoLicenseLimit:scope=WINDOW:from=202607071000:to=202607071029:page=1:rows=999",
  "requestParams": {},
  "payloadJson": {},
  "fetchedAt": "2026-07-07T10:30:10+09:00",
  "requestScope": "WINDOW",
  "collectionRunId": 101,
  "collectionOperation": "LICENSE_LIMIT"
}
```

`requestScope=WINDOW`가 핵심이다. 이 payload는 특정 공고 1건을 대표하지 않고, window 안의 여러 공고 면허제한 row를 담는다.

### 5.8 complete_license_limit_operation

면허제한 수집 완료를 backend에 알린다.

Endpoint:

```http
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/LICENSE_LIMIT/complete
```

이 task는 모든 면허제한 page가 backend에 성공적으로 저장된 뒤 실행되어야 한다.

backend는 이 시점에 `HAS_ROWS`와 `NO_ROWS`를 확정한다.

## 6. Backend API 계약

### 6.1 Collection Run 생성

```http
POST /internal/v1/nara/collection-runs
```

사용 목적:

```text
이번 Airflow run이 담당하는 window와 operation 목록을 backend에 등록한다.
```

### 6.2 공고 목록 Source Payload 저장

```http
POST /internal/v1/nara/source-payloads
```

사용 목적:

```text
나라장터 공고 목록 API 응답 원문을 backend에 저장한다.
backend는 이 payload를 정규화해 bid_notices와 nara_collection_run_notices를 만든다.
```

### 6.3 면허제한 Source Payload 저장

```http
POST /internal/v1/nara/bid-notice-license-limits/source-payloads/ingest
```

사용 목적:

```text
나라장터 면허제한 API 응답 원문을 backend에 저장한다.
backend는 제한그룹/요구조건/허용업종/공고-업종 색인을 만든다.
```

### 6.4 Operation Complete

```http
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/{operation}/complete
```

사용 목적:

```text
Airflow가 해당 operation의 모든 page를 끝까지 조회했음을 backend에 알린다.
```

MAT-27에서 사용하는 operation:

```text
BID_NOTICE_LIST
LICENSE_LIMIT
```

## 7. Airflow 설정

필요한 환경 변수/설정:

| key | 설명 |
|---|---|
| `MATE_BACKEND_BASE_URL` | backend internal API base URL |
| `NARA_SERVICE_KEY` | 나라장터 API service key |
| `NARA_BID_NOTICE_LIST_URL` | 공고 목록 API URL |
| `NARA_LICENSE_LIMIT_URL` | 면허제한 API URL |
| `NARA_NUM_OF_ROWS` | 공고 목록 기본 page size |
| `NARA_LICENSE_LIMIT_NUM_OF_ROWS` | 면허제한 기본 page size |
| `NARA_HTTP_TIMEOUT_SECONDS` | 공고 목록 API timeout |
| `NARA_LICENSE_LIMIT_HTTP_TIMEOUT_SECONDS` | 면허제한 API timeout |

주의:

```text
NARA_SERVICE_KEY는 requestParams, 로그, XCom에 남기지 않는다.
```

## 8. 재시도와 멱등성

### 8.1 requestKey

page별 requestKey는 안정적으로 만들어야 한다.

공고 목록:

```text
NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:div=1:from={inqryBgnDt}:to={inqryEndDt}:page={pageNo}:rows={numOfRows}
```

면허제한:

```text
NARA:getBidPblancListInfoLicenseLimit:scope=WINDOW:from={inqryBgnDt}:to={inqryEndDt}:page={pageNo}:rows={numOfRows}
```

같은 page를 retry해도 같은 requestKey가 만들어져야 backend가 중복 저장을 막을 수 있다.

### 8.2 collectionRunKey

run 단위 key도 안정적으로 만든다.

```text
NARA:ENRICHMENT:{collectionMode}:{inqryBgnDt}:{inqryEndDt}
```

같은 window를 retry하면 같은 collection run을 재사용한다.

### 8.3 Complete 재시도

complete API도 retry 가능해야 한다.

Airflow 입장에서는 complete 호출이 실패하면 같은 endpoint를 다시 호출한다.

backend는 같은 operation complete를 다시 받아도 결과가 깨지지 않아야 한다.

## 9. 장애 상황

### 공고 목록 수집 실패

공고 목록이 실패하면 면허제한으로 넘어가지 않는다.

이유:

```text
면허제한 NO_ROWS 판단에는 이번 run의 기준 공고 목록이 필요하다.
```

### BID_NOTICE_LIST complete 실패

면허제한 수집으로 넘어가지 않는다.

complete가 실패했다면 backend가 기준 공고 목록을 확정하지 못한 상태일 수 있다.

### 면허제한 수집 일부 page 실패

`LICENSE_LIMIT complete`를 호출하지 않는다.

이유:

```text
page 일부가 빠진 상태에서 complete하면,
실제로는 다음 page에 있었던 공고를 NO_ROWS로 잘못 확정할 수 있다.
```

### backend ingest 중복 응답

backend가 duplicate를 반환해도 requestKey가 같고 payload가 같은 재시도라면 성공으로 취급할 수 있다.

정확한 duplicate 응답 형식은 기존 backend client 처리 방식을 따른다.

## 10. 기존 단건 DAG와의 관계

기존 `nara_bid_notice_license_limit_sync.py`는 당장 삭제하지 않는다.

역할을 이렇게 바꿔서 본다.

```text
기존:
운영 기본 수집 경로

앞으로:
단건 repair/debug 후보
```

다만 MAT-27에서는 repair DAG로 정리하지 않는다. 후속 `MAT-29`에서 기존 단건 흐름을 참고해 repair DAG로 다시 설계한다.

## 11. 테스트 계획

### DAG 테스트

- `nara_bid_notice_enrichment_sync` DAG가 import 되는지 확인한다.
- task 목록과 dependency가 설계와 일치하는지 확인한다.
- DAG tag에 `mate`, `nara`, `bid-notice`, `enrichment`를 포함한다.

### Backend client 테스트

- collection run 생성 요청 payload가 맞는지 확인한다.
- operation complete endpoint를 올바르게 호출하는지 확인한다.
- backend CommonResponse unwrap이 기존 규칙과 일치하는지 확인한다.
- 부분 성공 응답은 `PARTIALLY_PROCESSED`를 기준으로 성공 처리한다.
- `PROCESSED_WITH_ERRORS`는 backend 새 계약의 표준 상태가 아니므로 새 테스트 기대값으로 추가하지 않는다.

### 공고 목록 payload 테스트

- source payload에 `collectionRunId`와 `collectionOperation=BID_NOTICE_LIST`가 들어가는지 확인한다.
- service key가 requestParams에 남지 않는지 확인한다.

### 면허제한 payload 테스트

- window 수집에서는 `requestScope=WINDOW`이 들어가는지 확인한다.
- `bidNtceNo`, `bidNtceOrd`를 필수로 요구하지 않는지 확인한다.
- `collectionRunId`와 `collectionOperation=LICENSE_LIMIT`가 들어가는지 확인한다.
- requestKey가 window/page 기준으로 안정적인지 확인한다.

## 12. 구현 Slice 제안

기능 구현 agent는 필요하면 더 작게 나눌 수 있다.

### Slice 1. Backend client 확장

- collection run 생성 함수 추가
- operation complete 함수 추가
- 기존 source payload post 함수가 collection run metadata를 받을 수 있는지 확인/보강

### Slice 2. 공고 목록 window payload 연결

- 기존 공고 목록 수집 모듈을 enrichment DAG에서 재사용
- collectionRunId/operation을 payload에 포함
- page 처리와 requestKey 안정성 확인

### Slice 3. 면허제한 window payload 연결

- 기존 단건 면허제한 payload 생성 함수를 window용으로 확장
- `requestScope=WINDOW`
- `inqryDiv=1`, `inqryBgnDt`, `inqryEndDt` 기반 호출

### Slice 4. Enrichment DAG 추가

- `dags/nara_bid_notice_enrichment_sync.py`
- task dependency 구성
- complete 호출 순서 보장

### Slice 5. 테스트 보강

- DAG import/dependency 테스트
- backend client 테스트
- payload 생성 테스트
- retry/idempotency 관련 테스트

## 13. 구현 Agent에게 전달할 핵심 문장

```text
MAT-27은 면허제한 단건 수집 DAG를 고치는 작업이 아니라,
새 주수집 DAG `nara_bid_notice_enrichment_sync`를 만드는 작업이다.

이 DAG는 같은 collectionRunId 안에서 공고 목록과 면허제한을 window 단위로 수집한다.
공고 목록 complete 이후 면허제한을 수집하고,
면허제한 모든 page 저장 이후 LICENSE_LIMIT complete를 호출한다.

기존 단건 면허제한 DAG는 삭제하지 말고 후속 repair DAG 작업에서 다시 정리한다.
```

## 14. 아직 구현 전에 확인할 점

- 기존 공고 목록 수집 함수가 page 확장을 어느 수준까지 지원하는지 확인한다.
- 기존 면허제한 payload 함수가 단건 공고 전제에 묶여 있는 부분을 확인한다.
- backend collection run 생성 response의 실제 필드명을 기준으로 client DTO를 맞춘다.
- complete API에는 request body가 없으므로 Airflow client도 body 없이 호출한다.
