# 나라장터 입찰공고 원본 수집 파이프라인 설계안

status: approved

## 1. 목적

`mate-pipelines`는 나라장터 입찰공고 원본 수집 1차 파이프라인에서 Airflow 쪽 책임을 맡는다.

1차 목표는 의도적으로 작게 잡는다.

```text
Airflow가 나라장터 입찰공고 목록 API를 호출한다
-> Airflow가 원본 응답에 안정적인 메타데이터를 붙인다
-> Airflow가 원본 payload를 mate-backend 내부 수집 API로 보낸다
-> mate-backend가 JSONB 원본 저장과 도메인 테이블 정규화를 담당한다
```

이 저장소는 Mate 도메인 정규화를 담당하지 않는다. 이 저장소의 책임은 오케스트레이션, 외부 API 수집, 재시도/백필, 원본 payload 전달이다.

## 2. 비목표

- `bid_notices` 또는 다른 Mate 애플리케이션 테이블에 직접 쓰지 않는다.
- 나라장터 공고의 업무 필드를 Airflow에서 도메인 엔티티로 파싱하지 않는다.
- 1차 범위에서는 첨부파일을 다운로드하지 않는다.
- 1차 범위에서는 기초금액, 면허제한, 참가가능지역, 상세 API를 수집하지 않는다.
- 1차 범위에서는 AI 파싱, 첨부파일 텍스트 추출, 추천 색인, 분석 파이프라인을 만들지 않는다.
- 첫 로컬 버전에서는 CeleryExecutor나 분산 worker를 도입하지 않는다.

## 3. 책임 경계

### Airflow가 맡는 것

- DAG 실행 주기와 수동 실행.
- 나라장터 OpenAPI 조회 구간 계산.
- 목록 API pagination 처리.
- 외부 HTTP 호출의 timeout, retry, 실패 처리.
- 안정적인 `requestKey` 생성.
- 원본 payload batch를 mate-backend로 전달.
- page 수, item 수, request key, 소요 시간, backend 응답 상태를 운영 로그로 남기는 일.

### mate-backend가 맡는 것

- 내부 수집 API.
- `bid_notice_source_payloads` JSONB 원본 저장.
- 중복 `requestKey`에 대한 idempotent 처리.
- 나라장터 payload를 Mate 도메인 command로 파싱.
- `bid_notices` upsert.
- source payload 상태 전이. 예: `RECEIVED`, `PROCESSED`, `FAILED`.

## 4. 전체 데이터 흐름

```mermaid
flowchart LR
    DAG["daily_nara_bid_sync DAG"] --> WIN["build_query_window\n수집 시간 구간 계산"]
    WIN --> COLLECT["collect_bid_notice_list\n나라장터 목록 API 호출"]
    COLLECT --> POST["post_source_payload_to_backend\nSpring internal API 전달"]
    POST --> API["mate-backend\nPOST /internal/v1/nara/source-payloads"]
    API --> RAW[("bid_notice_source_payloads\nJSONB 원본 저장")]
    API --> DOMAIN[("bid_notices\n도메인 정규화/upsert")]
```

## 5. 첫 번째 DAG

### DAG ID

```text
daily_nara_bid_sync
```

### 의미

나라장터 공사 입찰공고 목록 원본을 주기적으로 수집해서, Mate 백엔드가 저장/정규화할 수 있도록 원본 batch를 전달하는 Airflow 작업 묶음이다.

### 초기 실행 주기

첫 로컬 개발 추천:

```text
처음에는 manual 실행, 이후 daily schedule
```

처음부터 실제 스케줄을 켜기보다 수동 실행을 먼저 지원한다. 이렇게 하면 학습, 디버깅, API quota 관리가 쉬워진다.

이후 추천 스케줄:

```text
0 3 * * *
```

의미: 매일 KST 03:00에 실행한다. 대부분의 일 단위 공고 갱신이 어느 정도 정리된 뒤 수집한다는 의도다.

## 6. Task 목록

### 6.1 `build_query_window`

하나의 DAG run이 담당할 나라장터 API 조회 구간을 계산한다.

출력 예시:

```json
{
  "inqryBgnDt": "202605190000",
  "inqryEndDt": "202605192359",
  "windowDate": "2026-05-19"
}
```

메모:

- 로컬 수동 테스트에서는 날짜를 설정할 수 있어야 한다.
- 매일 스케줄 실행에서는 Airflow logical date 기준으로 결정적이어야 한다.
- 업무 기준 timezone은 KST를 사용한다.

### 6.2 `collect_bid_notice_list`

나라장터 공사 입찰공고 목록 API를 호출한다.

초기 operation:

```text
GET_BID_PBLANC_LIST_INFO_CNSTWK
```

책임:

- 나라장터 API request parameter를 만든다.
- page number와 row count를 포함한다.
- 명시적인 HTTP timeout을 사용한다.
- 네트워크 오류 또는 API 실패가 발생하면 예외를 발생시켜 Airflow retry 대상이 되게 한다.
- 원본 JSON 응답을 그대로 보존한다.

이 task는 예산, 입찰 방식, 지역, 업종 같은 Mate 도메인 필드를 파싱하지 않는다. 그 책임은 mate-backend에 있다.

### 6.3 `post_source_payload_to_backend`

나라장터 응답 한 page를 메타데이터와 함께 감싸서 mate-backend로 보낸다.

책임:

- 안정적인 `requestKey`를 생성한다.
- `source`, `operation`, `requestKey`, `requestParams`, `payloadJson`, `fetchedAt`을 보낸다.
- backend 거절 응답은 task 실패로 다룬다.
- request key, page number, item count, backend payload id, status를 로그로 남긴다.

## 7. 백엔드 내부 API 계약

대상 endpoint:

```http
POST /internal/v1/nara/source-payloads
```

백엔드 구현은 아직 진행 중일 수 있다. 파이프라인은 이 계약을 기준으로 작성하되, endpoint는 설정 가능하게 둔다.

### Request

```json
{
  "source": "NARA",
  "operation": "GET_BID_PBLANC_LIST_INFO_CNSTWK",
  "requestKey": "NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:2026-05-19:page=1:rows=100",
  "requestParams": {
    "inqryDiv": "1",
    "inqryBgnDt": "202605190000",
    "inqryEndDt": "202605192359",
    "pageNo": 1,
    "numOfRows": 100
  },
  "payloadJson": {
    "response": {
      "header": {},
      "body": {}
    }
  },
  "fetchedAt": "2026-05-19T03:00:00"
}
```

### Response

추천 backend 응답:

```json
{
  "id": 123,
  "requestKey": "NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:2026-05-19:page=1:rows=100",
  "status": "RECEIVED",
  "duplicate": false
}
```

같은 `requestKey`가 다시 전달되면 추천 동작은 idempotent success다.

```json
{
  "id": 123,
  "requestKey": "NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:2026-05-19:page=1:rows=100",
  "status": "RECEIVED",
  "duplicate": true
}
```

Airflow는 두 응답 모두 성공으로 다룬다.

## 8. `requestKey` 규칙

`requestKey`는 Airflow와 mate-backend가 공유하는 idempotency key다.

추천 형식:

```text
NARA:{operation}:{windowDate}:page={pageNo}:rows={numOfRows}
```

예시:

```text
NARA:GET_BID_PBLANC_LIST_INFO_CNSTWK:2026-05-19:page=1:rows=100
```

성질:

- 같은 source operation, 같은 window, 같은 page, 같은 row count는 같은 key를 만들어야 한다.
- Airflow task retry는 같은 key를 재사용해야 한다.
- 같은 날짜 backfill은 같은 key를 재사용해야 한다.
- 조회 구간이나 page number가 바뀌면 다른 key가 만들어져야 한다.

## 9. 설정

환경변수 또는 Airflow Variables/Connections를 사용한다. 실제 key는 commit하지 않는다.

### 필수 runtime 값

```text
NARA_SERVICE_KEY
MATE_BACKEND_BASE_URL
```

### 추천 optional 값

```text
NARA_BID_NOTICE_LIST_URL
NARA_NUM_OF_ROWS
NARA_HTTP_TIMEOUT_SECONDS
MATE_BACKEND_INGESTION_TOKEN
MATE_BACKEND_HTTP_TIMEOUT_SECONDS
```

### 로컬 기본값

- `MATE_BACKEND_BASE_URL`: `http://host.docker.internal:8080`
- `NARA_NUM_OF_ROWS`: `100`
- HTTP timeout: `10` seconds

Airflow가 Docker Desktop이 아닌 Linux Docker에서 실행되면 `host.docker.internal`을 쓰기 위해 별도 Docker 설정 또는 compose network alias가 필요할 수 있다.

## 10. Retry, Backfill, 실패 처리

### Retry

- 나라장터 API network timeout: retry.
- 나라장터 API temporary server error: retry.
- Backend `5xx`: retry.
- Backend connection failure: retry.
- Backend `4xx`: 문제를 숨기지 않고 실패로 둔다. 단, backend가 해당 응답을 idempotent duplicate success로 명확히 문서화한 경우는 예외다.

### Backfill

Backfill은 date/page별 안정적인 `requestKey` 덕분에 안전해야 한다.

예시:

```text
2026-05-01 backfill
-> 같은 window
-> 같은 page numbers
-> 같은 request keys
-> backend가 기존 payload를 deduplicate
```

### Partial failure

page 1은 성공했고 page 2가 실패한 경우:

- page 1은 backend에 accepted 상태로 남아도 된다.
- DAG를 다시 실행하면 page 1은 같은 `requestKey`로 안전하게 skip 또는 재사용되어야 한다.
- page 2는 다시 시도되어야 한다.

### Pagination execution contract

Pagination은 page 단위 retry와 idempotency가 유지되도록 명시적으로 나눈다.

- 첫 구현은 `numOfRows=100`을 기본값으로 사용한다.
- 첫 page 응답에서 source API의 total count 값을 읽어 전체 page plan을 만든다.
- total count가 없거나 파싱할 수 없으면 명시적으로 실패시킨다. 조용히 한 page만 수집하지 않는다.
- page plan은 `pageNo`, `numOfRows`, `windowDate`, `operation`을 포함한다.
- 각 page는 독립적인 수집/전송 단위가 되어야 한다.
- 각 page의 backend handoff는 canonical `requestKey`를 사용한다.
- 같은 page retry는 같은 `requestKey`를 재사용한다.
- 한 page가 실패해도 이미 성공한 page payload는 backend idempotency에 맡기고, 실패 page를 다시 시도할 수 있어야 한다.
- 로컬 수동 실행에서는 안전을 위해 `NARA_MAX_PAGES` 같은 선택적 제한을 둘 수 있다.
- 빈 page는 total count와 page plan이 일치하는지 확인하는 신호로 다룬다. 예상 밖의 빈 page는 성공으로 삼키지 말고 로그와 함께 실패 또는 명시적 종료로 처리한다.

## 11. Observability

로그에는 영어 기반 structured field를 남긴다.

```text
operation
window_date
inqry_bgn_dt
inqry_end_dt
page_no
num_of_rows
request_key
item_count
backend_status
elapsed_ms
```

로그에 남기면 안 되는 것:

- 나라장터 service key.
- Authorization header.
- 전체 raw payload body.
- 민감한 개인 식별자.

## 12. 로컬 실행 계획

첫 로컬 개발은 다음 순서로 진행한다.

1. `mate-backend` PostgreSQL과 Spring Boot를 실행한다.
2. backend internal ingestion endpoint가 사용 가능한지 확인한다.
3. `mate-pipelines`에서 local Airflow를 실행한다.
4. Airflow UI에서 `daily_nara_bid_sync`가 로딩되는지 확인한다.
5. 작은 날짜 구간 또는 고정 테스트 날짜로 DAG를 수동 실행한다.
6. backend가 raw payload를 받았는지 확인한다.
7. `bid_notice_source_payloads`에 payload가 저장되었는지 확인한다.

## 13. 테스트 계획

테스트 코드는 test workflow가 담당한다. implement workflow는 명확한 test handoff point를 남긴다.

추천 테스트 계층:

- DAG import test: DAG가 import 시점에 외부 API를 호출하지 않고 로딩되는지 확인.
- DAG shape test: 기대하는 task id와 dependency가 있는지 확인.
- Request key test: 같은 입력이 같은 key를 만드는지 확인.
- Nara client test: 성공, 빈 응답, API error, timeout.
- Backend client test: accepted payload, duplicate success, rejection, timeout.
- Payload wrapping test: 나라장터 응답이 backend request 형식으로 변환되는지 확인.
- Retry/idempotency test: rerun 시 안정적인 request key를 사용하는지 확인.

## 14. mate-pipelines 구현 slice 제안

이 목록은 설계 단계의 추천 slice다. 이 plan이 승인되면 `implement` workflow가 이를 `task.md`로 변환한다.

### Slice P1. 로컬 Airflow Skeleton

목표:

- Airflow를 로컬에서 실행하기 위한 최소 프로젝트 구조와 문서를 추가한다.

기대 결과:

- Airflow를 로컬에서 실행할 수 있다.
- `dags/`, `logs/`, `plugins/`, `config/` mount 의도가 명확하다.

Test handoff:

- fresh local boot 확인.
- DAG folder mount 확인.

### Slice P2. DAG Skeleton

목표:

- 외부 API 호출이 없는 `daily_nara_bid_sync` DAG skeleton과 task placeholder를 추가한다.

기대 결과:

- DAG가 Airflow UI에 보인다.
- DAG import/list check가 통과한다.

Test handoff:

- DAG import test.
- DAG shape test.

### Slice P3. Request Window And Request Key Module

목표:

- KST query window와 `requestKey` 생성을 위한 순수 Python 함수를 추가한다.

기대 결과:

- 같은 logical date/page는 안정적인 request key를 만든다.

Test handoff:

- window formatting test.
- stable request key test.
- 다른 page/date가 다른 request key를 만드는지 확인.

### Slice P4. Nara API Client

목표:

- 나라장터 공사 입찰공고 목록 operation을 호출하는 작은 OpenAPI client를 추가한다.

기대 결과:

- client가 timeout과 명시적 parameter를 사용해 한 page를 요청할 수 있다.
- retry 가능한 실패는 예외로 드러난다.

Test handoff:

- mock success response.
- mock timeout.
- mock API error response.
- empty page handling.

### Slice P5. Backend Ingestion Client

목표:

- raw payload batch를 mate-backend internal API로 보내는 client를 추가한다.

기대 결과:

- accepted 응답과 duplicate 응답은 성공으로 다룬다.
- rejection/timeout은 실패로 드러난다.

Test handoff:

- accepted response test.
- duplicate response test.
- backend `4xx`/`5xx` behavior test.
- timeout test.

### Slice P6. End-To-End Minimal DAG Wiring

목표:

- request window, Nara client, payload wrapping, backend client를 DAG에 연결한다.

기대 결과:

- 수동 DAG run으로 특정 날짜/page range를 수집하고 raw payload를 backend로 전달할 수 있다.

Test handoff:

- DAG task dependency test.
- mocked end-to-end task function test.
- backend failure가 task failure가 되는지 확인.

### Slice P7. Local Runbook

목표:

- 사용자가 backend, Airflow, manual DAG trigger, DB 확인을 직접 수행할 수 있도록 문서화한다.

기대 결과:

- 사용자가 문서만 보고 각 명령의 의미를 이해하면서 실행할 수 있다.

Test handoff:

- fresh setup walkthrough.
- common error checklist.

## 15. 열린 질문

첫 구현 slice 전 또는 진행 중 확정해야 하는 질문:

- 정확한 나라장터 목록 API URL과 operation path.
- backend internal API가 첫날부터 token을 요구할지 여부.
- 첫 로컬 DAG가 실제 나라장터 API를 호출할지, fixture/mock부터 사용할지 여부.
- Airflow 로컬 실행 방식: 공식 Docker Compose quickstart 스타일 또는 custom minimal compose.
- 초기 schedule: manual-only first, 이후 daily schedule.

## 16. 승인 게이트

이 설계안은 review 준비가 된 draft다.

사용자가 승인하면 다음 명령으로 plan 승인을 기록한다.

```bash
.agents/bin/workflow approve plan
```

그 다음 `mate-pipelines` 구현은 아래 workflow에서 진행한다.

```bash
.agents/bin/workflow implement
```
