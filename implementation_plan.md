# 나라장터 업종 마스터 원본 수집 파이프라인 설계안

status: approved
active_track: MAT-17-nara-industry-master-source-collection
linear_issue: MAT-17
parent_issue: MAT-14
repo: mate-pipelines
phase: ready-for-implementation

## 0. 이번 Track의 목적

이번 track의 목표는 나라장터 `업종 및 근거법규` API에서 업종 마스터 원문을 수집하고, 그 원문을 `mate-backend`의 업종 마스터 ingest API로 전달하는 것이다.

백엔드는 이미 업종 원문을 받을 준비가 되어 있다.

```http
POST /internal/v1/nara/industry-master/source-payloads/ingest
```

백엔드는 이 요청을 받으면 다음을 담당한다.

```text
industry_source_payloads에 원문 JSON 저장
-> 원문 payload 파싱
-> industries 업종 마스터 upsert
-> 처리 상태와 실패 사유 관리
```

따라서 pipelines의 책임은 도메인 정규화가 아니라 다음이다.

```text
나라장터 API 호출
-> page별 원문 payload 확보
-> serviceKey를 제외한 request metadata 구성
-> 안정적인 requestKey 생성
-> backend ingest API 호출
-> Airflow retry/backfill/운영 로그 제공
```

## 1. 비목표

이번 track에서 하지 않는 것은 다음과 같다.

- `industries`, `industry_categories`, `industry_category_mappings`를 Airflow가 직접 수정하지 않는다.
- 업종명, 근거법규, 분류명을 Airflow에서 Mate 도메인 규칙으로 정규화하지 않는다.
- 업종 대분류 매핑을 생성하거나 수정하지 않는다.
- 공고별 면허제한 API를 수집하지 않는다.
- 공고와 업종을 연결하는 `bid_notice_industries` 적재를 하지 않는다.
- 공고 목록 조회에 업종 필터 조건을 붙이지 않는다.
- 관리자용 업종 수정/삭제/복구 기능을 만들지 않는다.

## 2. 데이터 출처

원천은 나라장터 업종 및 근거법규서비스다.

초기 operation:

```text
getIndstrytyBaseLawrgltInfoList
```

이 API는 Mate의 업종 마스터 기준 데이터를 만든다.

대표 필드 의미:

| 원천 필드 | Mate 의미 |
| --- | --- |
| `indstrytyCd` | 나라장터 업종 코드. `industries.code` |
| `indstrytyNm` | 업종명. `industries.name` |
| `jrsdctnDivNm` 또는 유사 분류명 | 원천 분류명 후보. `classification_name` 후보 |
| `basLawrgltNm` | 근거 법령명. `base_law_name` |
| `basLawrgltArtcl` | 근거 조항. `base_law_article` |
| `rgstDt` 또는 `chgDt` | 원천 등록/변경 시각 후보 |

정확한 필드명은 backend parser와 나라장터 응답 샘플을 기준으로 맞춘다. Airflow는 필드별 도메인 판단을 하지 않고 원문 JSON 전체를 보존해 backend로 전달한다.

## 3. 전체 데이터 흐름

```mermaid
flowchart LR
    DAG["nara_industry_master_sync DAG\nmanual + daily snapshot"] --> PLAN["build_industry_page_plan\npage 수집 계획 생성"]
    PLAN --> COLLECT["collect_industry_master_page\n나라장터 업종 API 호출"]
    COLLECT --> WRAP["build_industry_source_payload\n원문 + request metadata 구성"]
    WRAP --> POST["post_industry_source_payload_to_backend\nbackend ingest API 전달"]
    POST --> API["mate-backend\n/internal/v1/nara/industry-master/source-payloads/ingest"]
    API --> RAW[("industry_source_payloads\nJSONB 원문 저장")]
    API --> MASTER[("industries\n업종 마스터 upsert")]
```

## 4. DAG 구성

### 4.1 `nara_industry_master_sync`

업종 마스터 snapshot 수집용 DAG다.

초기 운영 방식:

```text
수동 실행 가능
하루 1회 새벽 실행
catchup=False
```

추천 스케줄:

```text
20 3 * * *
```

의미:

```text
매일 03:20 KST에 업종 마스터 전체 목록을 다시 확인한다.
```

이유:

- 업종 마스터는 공고처럼 실시간성이 높지 않다.
- 그래도 공식 기준표가 바뀔 수 있으므로 주기적 변경 감지가 필요하다.
- 전체 목록 규모가 수천 건 수준이라 공고 목록보다 비용이 작다.
- 같은 page를 다시 보내도 backend requestKey와 upsert가 멱등성을 보장한다.

로컬 학습/개발에서는 Airflow UI에서 수동 trigger로 실행한다.

## 5. Task 목록

### 5.1 `build_industry_collection_plan`

업종 마스터 수집의 기준 파라미터를 만든다.

입력:

```text
Airflow params
- page_no
- num_of_rows
- snapshot_date
```

초기 기본값:

```json
{
  "page_no": 1,
  "num_of_rows": 999,
  "snapshot_date": "Airflow logical date 기준 KST 날짜"
}
```

출력 예시:

```json
{
  "operation": "getIndstrytyBaseLawrgltInfoList",
  "snapshotDate": "2026-07-04",
  "pageNo": 1,
  "numOfRows": 999
}
```

실제 호출 확인 결과 `numOfRows=1000` 이상은 에러가 아니라 `10`으로 조용히 fallback된다.
따라서 초기 구현부터 `numOfRows=999`와 `totalCount` 기반 pagination을 사용한다.
현재 활성 업종 기준 `totalCount=2916`이므로 page 1, 2, 3을 수집하면 전체가 덮인다.

### 5.2 `collect_industry_master_page`

나라장터 업종 및 근거법규 API를 호출한다.

책임:

- operation endpoint URL과 service key를 runtime config에서 읽는다.
- `pageNo`, `numOfRows`, `type=json`을 명시한다.
- HTTP timeout을 명시한다.
- HTTP 오류, timeout, 나라장터 resultCode 오류를 task failure로 올린다.
- 원문 JSON 응답을 그대로 반환한다.

주의:

- service key는 로그, XCom payload, backend requestParams에 남기지 않는다.
- DAG import 시점에는 API를 호출하지 않는다.

### 5.3 `build_industry_source_payload`

backend ingest API가 요구하는 request body를 만든다.

요청 형태:

```json
{
  "source": "NARA",
  "operation": "getIndstrytyBaseLawrgltInfoList",
  "requestKey": "NARA:getIndstrytyBaseLawrgltInfoList:snapshot=20260704:page=1:rows=999",
  "requestParams": {
    "pageNo": 1,
    "numOfRows": 999,
    "type": "json",
    "snapshotDate": "2026-07-04"
  },
  "payloadJson": {
    "response": {
      "header": {},
      "body": {}
    }
  },
  "fetchedAt": "2026-07-04T03:20:00+09:00"
}
```

`requestKey`는 retry와 재실행에서 같은 batch를 같은 원문으로 인식하기 위한 멱등 키다.

초기 정책:

```text
source + operation + snapshotDate + pageNo + numOfRows
```

### 5.4 `post_industry_source_payload_to_backend`

업종 원문 payload를 backend ingest API로 보낸다.

대상 endpoint:

```http
POST /internal/v1/nara/industry-master/source-payloads/ingest
```

책임:

- `MATE_BACKEND_BASE_URL`과 endpoint path를 조합한다.
- `MATE_BACKEND_INGESTION_TOKEN`이 있으면 Authorization header를 붙인다.
- backend HTTP 오류나 거절 응답은 task failure로 처리한다.
- requestKey, operation, pageNo, itemCount 후보, backend status, duplicate 여부를 로그로 남긴다.

## 6. 백엔드 내부 API 계약

### 6.1 Request

```http
POST /internal/v1/nara/industry-master/source-payloads/ingest
Content-Type: application/json
Authorization: Bearer {optional-token}
```

```json
{
  "source": "NARA",
  "operation": "getIndstrytyBaseLawrgltInfoList",
  "requestKey": "NARA:getIndstrytyBaseLawrgltInfoList:snapshot=20260704:page=1:rows=999",
  "requestParams": {
    "pageNo": 1,
    "numOfRows": 999,
    "type": "json",
    "snapshotDate": "2026-07-04"
  },
  "payloadJson": {
    "response": {
      "header": {
        "resultCode": "00",
        "resultMsg": "NORMAL SERVICE."
      },
      "body": {
        "items": []
      }
    }
  },
  "fetchedAt": "2026-07-04T03:20:00+09:00"
}
```

### 6.2 Response

backend response는 `CommonResponse` wrapper로 감싸질 수 있다. pipelines 구현은 backend 실제 응답 형태를 보고 다음 두 형태 중 하나를 명확히 처리해야 한다.

현재 공고 수집 client는 bare payload를 기대한다.

```json
{
  "id": 1,
  "requestKey": "NARA:...",
  "status": "RECEIVED",
  "duplicate": false
}
```

업종 ingest API는 `CommonResponse.success(...)`를 반환하므로 다음 형태일 가능성이 높다.

```json
{
  "success": true,
  "data": {
    "id": 1,
    "requestKey": "NARA:...",
    "status": "PROCESSED",
    "duplicate": false,
    "receivedItemCount": 2900,
    "processedItemCount": 2900,
    "failedItemCount": 0
  }
}
```

따라서 구현 slice에서 `post_source_payload_to_backend`를 그대로 재사용할지, `CommonResponse` wrapper를 지원하도록 확장할지 먼저 확인해야 한다.

추천:

```text
backend client를 wrapper/bare 응답 모두 처리하도록 확장한다.
```

이유:

- 공고 수집 API와 업종 수집 API의 응답 wrapper가 다를 수 있다.
- pipelines 입장에서는 backend가 batch를 수락했는지만 안정적으로 확인하면 된다.
- 기존 공고 수집 테스트를 깨지 않고 업종 ingest를 추가할 수 있다.

## 7. Runtime Config

추가할 환경 변수 후보:

```env
NARA_INDUSTRY_MASTER_URL=http://apis.data.go.kr/1230000/ao/IndstrytyBaseLawrgltInfoService/getIndstrytyBaseLawrgltInfoList
NARA_INDUSTRY_MASTER_NUM_OF_ROWS=999
NARA_INDUSTRY_MASTER_HTTP_TIMEOUT_SECONDS=10
```

기존 환경 변수 재사용:

```env
NARA_SERVICE_KEY=
MATE_BACKEND_BASE_URL=http://host.docker.internal:8080
MATE_BACKEND_INGESTION_TOKEN=
MATE_BACKEND_HTTP_TIMEOUT_SECONDS=10
```

URL은 조달청 OpenAPI 참고자료 `나라장터 업종및근거법규서비스 1.1`의 서비스 URL과 실제 호출 결과를 기준으로 확정한다.

## 8. 재시도, 중복 처리, 장애 복구

### 8.1 Airflow retry

초기 default args:

```python
{
    "owner": "mate-pipelines",
    "retries": 1,
}
```

외부 API timeout, 나라장터 일시 오류, backend 5xx는 Airflow retry 대상이다.

### 8.2 Idempotency

같은 snapshot date, 같은 page, 같은 row count는 같은 `requestKey`를 만든다.

따라서 다음 상황에서도 안전해야 한다.

- task retry
- DAG run clear 후 재실행
- 같은 날짜 수동 재실행
- backend가 이미 받은 payload를 다시 받는 경우

### 8.3 Partial failure

업종 원문 page 하나는 backend ingest API가 저장과 정규화를 담당한다.

Airflow는 backend가 실패 응답을 주면 task 실패로 처리한다.

개별 item의 필드 오류, 일부 item 정규화 실패는 backend의 `industry_source_payloads` 상태와 실패 카운트로 관리한다.

## 9. Pagination 정책

초기 구현부터 pagination을 사용한다.

실제 호출 검증 결과:

```text
numOfRows=999  -> 응답 numOfRows=999, 정상 반환
numOfRows=1000 -> 응답 numOfRows=10, 조용한 fallback
numOfRows=2916 -> 응답 numOfRows=10, 조용한 fallback
```

따라서 `NARA_INDUSTRY_MASTER_NUM_OF_ROWS` 기본값은 `999`로 둔다.
첫 페이지 응답의 `totalCount`를 읽고 필요한 page 수를 계산한다.

```text
page_count = ceil(totalCount / numOfRows)
```

현재 활성 업종 기준:

```text
totalCount=2916, numOfRows=999
-> page 1: 999건
-> page 2: 999건
-> page 3: 918건
```

구현 방식은 Airflow dynamic task mapping을 우선 검토한다.
단, 구현 단순성을 위해 page plan list를 만든 뒤 순차 task group 또는 반복 호출 helper로 처리해도 된다.
중요한 것은 page별 원문 payload를 각각 backend ingest API로 전달하는 것이다.

## 10. 로컬 실행 방법

개발자는 `.env`에 다음 값을 설정한다.

```env
NARA_SERVICE_KEY={data.go.kr service key}
MATE_BACKEND_BASE_URL=http://host.docker.internal:8080
NARA_INDUSTRY_MASTER_URL={나라장터 업종 및 근거법규 endpoint}
```

Airflow UI에서 `nara_industry_master_sync`를 수동 실행한다.

초기 params 예시:

```json
{
  "page_no": 1,
  "num_of_rows": 999
}
```

실행 후 확인:

```text
Airflow task log에서 requestKey 확인
backend industry_source_payloads에 원문 저장 확인
backend industries에 업종 upsert 확인
GET /api/v1/industries/categories
GET /api/v1/industries?keyword=전기
```

## 11. 테스트 계획

### 11.1 Unit tests

- 업종 API request parameter 생성
- 나라장터 성공 응답 원문 반환
- 나라장터 resultCode 오류 처리
- timeout 전파
- serviceKey가 backend requestParams에 포함되지 않는지
- 업종 requestKey가 결정적으로 생성되는지
- backend CommonResponse wrapper 처리
- backend bare response 기존 호환 유지

### 11.2 DAG tests

- `nara_industry_master_sync` DAG import 성공
- task id가 안정적인지 확인
- schedule, catchup, tags 확인
- DAG import 시점에 HTTP 호출이 없는지 mock으로 확인

### 11.3 Integration-like tests

네트워크는 mock 처리한다.

```text
collect_industry_master_page
-> build_industry_source_payload
-> post_industry_source_payload_to_backend
```

이 흐름에서 backend request body가 계약과 일치하는지 확인한다.

## 12. 구현 Slice 제안

구현 agent는 다음 순서로 진행하는 것이 좋다.

### Slice 1. 업종 API client와 payload builder

파일 후보:

```text
plugins/mate_pipelines/nara/client.py
plugins/mate_pipelines/nara/keys.py
plugins/mate_pipelines/nara/industry_payloads.py
tests/test_nara_industry_client_and_payloads.py
```

목표:

- 업종 API 호출 함수 추가
- 업종 request metadata 생성
- 업종 source payload request body 생성
- serviceKey 제외 보장
- requestKey 결정성 테스트

### Slice 2. backend client 응답 호환성

파일 후보:

```text
plugins/mate_pipelines/backend/client.py
tests/test_backend_client_and_runtime_config.py
```

목표:

- 기존 bare response 유지
- `CommonResponse.success(data)` wrapper도 처리
- backend status 수락 기준 명확화

### Slice 3. `nara_industry_master_sync` DAG

파일 후보:

```text
dags/nara_industry_master_sync.py
tests/test_nara_industry_master_dag.py
.env.example
```

목표:

- 수동 + daily snapshot DAG 추가
- totalCount 기반 page plan 구성
- page별 원문 수집 및 backend ingest
- runtime config 추가
- DAG import test 추가

### Slice 4. Page plan 검증과 방어 로직

`numOfRows`가 API 허용 범위를 넘으면 나라장터가 에러를 주지 않고 `10`으로 fallback할 수 있다.
따라서 응답의 `body.numOfRows`가 요청한 `numOfRows`와 다른 경우 task failure로 처리한다.

```text
requested numOfRows=999
response numOfRows=999
-> 정상

requested numOfRows=1000
response numOfRows=10
-> 설정 오류로 실패 처리
```

이 검증은 중복 수집이나 누락을 막기 위해 1차 구현에 포함한다.

## 13. 운영 전환 시 고려사항

- 업종 마스터는 변경 빈도가 낮으므로 알림은 실패 중심으로 시작한다.
- `receivedItemCount`, `processedItemCount`, `failedItemCount`가 backend 응답에 있으면 task log에 남긴다.
- failed item이 존재하는 payload는 backend 운영 화면 또는 DB 조회로 확인한다.
- API endpoint URL이 바뀌거나 data.go.kr 서비스명이 바뀔 수 있으므로 URL은 환경 변수로 둔다.
- 전체 목록이 커져도 `totalCount` 기반 pagination으로 page 수만 늘어난다.

## 14. 승인 후 다음 단계

이 설계가 승인되면 구현 workflow에서 다음 메시지로 시작한다.

```text
MAT-17 pipelines 나라장터 업종 및 근거법규 API 수집 구현해줘.

mate-pipelines의 implementation_plan.md를 기준으로 진행해.
이번 작업은 나라장터 업종 마스터 원문을 수집해서
mate-backend /internal/v1/nara/industry-master/source-payloads/ingest 로 전달하는 Airflow 파이프라인이야.

구현 전에 slice별 전략을 먼저 설명하고,
각 slice마다 내가 직접 코드를 칠지 agent가 적용할지 물어봐.
```
