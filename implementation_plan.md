# MAT-45 Collection Run Operation Readiness Sensor

status: approved
active_track: MAT-45-readiness-sensor
linear_issue: MAT-45
repo: mate-pipelines
readiness: ready

## 0. 목적

Airflow가 나라장터 원문 JSON을 Mate Backend에 전달한 직후 operation 완료를 요청하지 않고, Backend 공통 Job 처리가 끝날 때까지 명시적인 readiness API로 기다린 뒤 안전한 시점에만 complete API를 호출한다.

현재 `nara_bid_notice_enrichment_sync`는 모든 page의 HTTP 접수가 끝났다는 사실만 확인하고 complete를 호출한다. 그러나 ingest HTTP 성공은 원문과 공통 Job을 안전하게 접수했다는 뜻이며, 공고·면허제한 정규화가 끝났다는 뜻은 아니다.

```text
Airflow 원문 전달 완료
-> Backend 공통 Job은 RECEIVED / PROCESSING일 수 있음
-> readiness Sensor가 operation 전체를 조회
-> 처리 중이면 worker slot을 반납하고 60초 뒤 재확인
-> 모두 terminal이고 전체 실패가 없으면 complete
-> 페이지 전체 실패가 있으면 complete 없이 DAG 실패
```

## 1. 확정된 운영 계약

- Sensor는 page마다 만들지 않고 operation마다 하나만 둔다.
- 해당 operation의 모든 page가 Backend에 접수된 뒤 Sensor를 시작한다.
- Airflow `reschedule` Sensor를 사용해 대기 중 worker slot을 반환한다.
- 확인 간격은 고정 60초다.
- 최대 대기시간은 첫 확인부터 30분이다.
- 지수 백오프와 `soft_fail`은 사용하지 않는다.
- `RECEIVED`, `PROCESSING`, `RETRY_WAIT`가 있으면 다시 확인한다.
- `FAILED` Job이 하나라도 있으면 남은 Job 상태와 관계없이 complete를 호출하지 않고 DAG를 실패시킨다.
- `PARTIALLY_PROCESSED`만 존재하고 전체 `FAILED`가 없으면 complete를 허용한다.
- complete API의 오류 응답을 polling 신호로 사용하지 않는다.
- readiness는 조회 시점 snapshot이며 complete API의 잠금과 재검사가 최종 권위다.

## 2. 범위

### 이번 작업에서 하는 것

- MAT-36 operation readiness API를 호출하는 Backend client를 추가한다.
- readiness 응답의 필수 필드와 타입을 검증한다.
- 공고 목록과 면허제한이 함께 사용하는 TaskFlow Sensor를 추가한다.
- 공고 목록 원문 전달과 complete 사이에 Sensor를 연결한다.
- 면허제한 원문 전달과 complete 사이에 Sensor를 연결한다.
- 공고 0건이면 면허제한 API와 source payload 접수를 생략한다.
- 공고 0건 분기 뒤에도 LICENSE_LIMIT readiness와 complete를 거쳐 operation을 정상 완료한다.
- MAT-43의 구조화 로그와 HTTP 오류 분류를 재사용한다.

### 이번 작업에서 하지 않는 것

- Backend Job 처리·claim·recovery·complete 로직을 변경하지 않는다.
- 참가가능지역 API 수집을 구현하지 않는다. MAT-11에서 같은 Sensor를 재사용한다.
- 기초금액 수집을 구현하지 않는다.
- custom Trigger나 별도 triggerer 기반 deferrable operator를 만들지 않는다.
- complete API가 operation을 자동 완료하게 만들지 않는다.
- readiness 응답을 장기 저장하거나 별도 application DB에 기록하지 않는다.

## 3. 전체 DAG 흐름

```text
collection run 생성
-> 공고 목록 첫 page 수집/전달
-> 공고 목록 나머지 page 병렬 수집/전달
-> BID_NOTICE_LIST readiness Sensor
   -> FAILED 존재: DAG 실패
   -> pending 존재: 60초 뒤 재확인
   -> terminal + 전체 FAILED 없음: 통과
-> BID_NOTICE_LIST complete
-> totalNoticeCount 확인
   -> 0건: 면허제한 외부 API/원문 전달 생략
   -> 1건 이상: 면허제한 모든 page 수집/전달
-> LICENSE_LIMIT readiness Sensor
   -> FAILED 존재: DAG 실패
   -> pending 존재: 60초 뒤 재확인
   -> terminal + 전체 FAILED 없음: 통과
-> LICENSE_LIMIT complete
```

공고 0건일 때 면허제한 수집을 생략하는 이유는 Backend의 확정 불변식 때문이다.

```text
기준 공고 0건 + LICENSE_LIMIT Job 0건
-> 할 대상이 없는 정상 실행

기준 공고 0건 + LICENSE_LIMIT Job 1건 이상
-> 수집 범위와 보강 작업이 모순된 저장 상태
-> Backend C006
```

## 4. Backend API 계약

### 4.1 Endpoint

```http
GET /internal/v1/nara/collection-runs/{collectionRunId}/operations/{operation}/readiness
```

이번 DAG에서 사용하는 operation은 다음 두 개다.

- `BID_NOTICE_LIST`
- `LICENSE_LIMIT`

### 4.2 응답

```json
{
  "isSuccess": true,
  "data": {
    "collectionRunId": 101,
    "operation": "LICENSE_LIMIT",
    "sourcePayloadCount": 3,
    "pendingPayloadCount": 1,
    "processedPayloadCount": 2,
    "partiallyProcessedPayloadCount": 0,
    "failedPayloadCount": 0,
    "itemCount": 100,
    "failedItemCount": 0,
    "readyToComplete": false
  }
}
```

Backend client는 기존 `_request_backend_json()`과 `_unwrap_backend_response()`를 재사용하고 다음 계약을 추가 검증한다.

- `collectionRunId`가 요청한 값과 같은 양의 정수
- `operation`이 요청한 값과 같은 문자열
- 모든 count가 `bool`이 아닌 0 이상의 정수
- `readyToComplete`가 boolean
- `readyToComplete=true`인데 `pendingPayloadCount>0`인 모순 응답은 계약 오류
- 필수 필드 누락이나 타입 불일치는 재시도해도 해결되지 않는 `CONTRACT_ERROR`

URL, 인증 토큰, 전체 응답 JSON은 예외 메시지와 로그에 포함하지 않는다.

## 5. Sensor 설계

### 5.1 TaskFlow Sensor

현재 DAG의 TaskFlow 스타일을 유지해 하나의 공통 Sensor 함수를 operation별 task id로 호출한다.

```python
@task.sensor(
    mode="reschedule",
    poke_interval=60,
    timeout=30 * 60,
    soft_fail=False,
)
def wait_for_operation_readiness(
    collection_context: dict[str, object],
    operation: str,
) -> PokeReturnValue:
    ...
```

호출 시 task id만 명확하게 분리한다.

```text
wait_for_bid_notice_list_readiness
wait_for_license_limit_readiness
```

Sensor에는 모든 page 응답 본문을 인자로 넘기지 않는다. page 전달 task와 Sensor 사이에는 Airflow dependency만 연결하고, Sensor 입력은 작은 `collection_context`와 operation만 사용한다.

### 5.2 상태 판단 순서

한 번의 poke에서 다음 순서로 판단한다.

1. readiness API 호출 자체가 실패하면 MAT-43 공통 오류 분류를 따른다.
2. Backend client가 `readyToComplete == true`이면서 `pendingPayloadCount > 0`인 모순 응답을 `CONTRACT_ERROR`로 거부한다.
3. `failedPayloadCount > 0`이면 `AirflowFailException`으로 즉시 실패한다.
4. `pendingPayloadCount > 0`이면 `PokeReturnValue(is_done=False)`를 반환한다.
5. `readyToComplete == true`이면 `PokeReturnValue(is_done=True)`를 반환한다.
6. pending과 FAILED가 없는데 `readyToComplete == false`이면 새 Job이 생길 경로가 이미 끝난 상태이므로 계약 불일치로 즉시 실패한다.

마지막 경우의 예는 다음과 같다.

```text
모든 원문 전달 task 성공
-> sourcePayloadCount=0
-> pending=0
-> readyToComplete=false
```

이 상태는 기다려도 바뀔 원인이 없으므로 30분을 낭비하지 않는다.

### 5.3 HTTP 오류와 대기의 구분

- timeout, 연결 실패, HTTP 408/429/5xx: `execute_remote_call()`이 재시도 가능한 오류로 유지한다.
- 인증·입력·응답 계약 오류: 재시도 없는 실패로 변환한다.
- 정상 200 응답에서 pending 존재: 예외가 아니라 Sensor reschedule이다.
- Sensor timeout: operation을 건너뛰지 않고 DAG를 실패시킨다.

Sensor의 `is_done=False`는 Airflow task retry 횟수를 소비하지 않는다. 외부 HTTP 호출 실패만 task retry 정책의 대상이다.

## 6. 공고 0건 분기

BID_NOTICE_LIST complete 응답의 `totalNoticeCount`를 사용한다.

```text
totalNoticeCount == 0
-> skip_license_limit_collection 경로
-> 나라장터 면허제한 API 호출 없음
-> Backend 면허제한 source payload 접수 없음
-> LICENSE_LIMIT readiness 조회
-> 기준 공고 0건 + Job 0건이므로 readyToComplete=true
-> LICENSE_LIMIT complete

totalNoticeCount > 0
-> 기존 면허제한 page 수집 경로
```

TaskFlow branch와 no-op join을 사용하고, join 이후 LICENSE_LIMIT Sensor는 `none_failed_min_one_success` 계열 trigger rule로 선택된 정상 경로만 이어받는다. 분기와 join은 다음을 보장해야 한다.

- 0건 경로에서 면허제한 수집 task가 실행되지 않음
- 1건 이상 경로에서 skip task가 실행되지 않음
- 어느 정상 경로에서도 LICENSE_LIMIT Sensor와 complete는 실행됨
- 수집 경로가 실패하면 join이 성공으로 우회하지 않음

`totalNoticeCount`가 누락되거나 음수이거나 정수가 아니면 Backend 응답 계약 오류로 DAG를 실패시킨다.

## 7. Task와 데이터 계약

| Task | 입력 | 출력 | 저장 위치 |
|---|---|---|---|
| readiness API client | endpoint, run ID, operation | 검증된 readiness dictionary | 저장하지 않음 |
| BID_NOTICE_LIST Sensor | collection context, operation | 완료 여부만 반환 | readiness 응답 저장 안 함 |
| 공고 0건 분기 | BID_NOTICE_LIST complete result | 선택한 task id | Airflow task state |
| LICENSE_LIMIT Sensor | collection context, operation | 완료 여부만 반환 | readiness 응답 저장 안 함 |
| operation complete | collection context, Sensor dependency | 기존 complete 응답 | 기존 XCom |

readiness 전체 응답, 원문 JSON, 서비스 키, 인증 토큰은 Sensor XCom과 로그에 저장하지 않는다. readiness 숫자는 구조화 로그에만 남긴다.

## 8. 코드 변경 예상 범위

### `plugins/mate_pipelines/backend/client.py`

- operation readiness GET client 추가
- readiness 응답 필수 필드와 타입 검증
- 기존 Backend HTTP 오류 분류와 인증 header 재사용

### `dags/nara_bid_notice_enrichment_sync.py`

- readiness endpoint URL helper
- 공통 `@task.sensor` 추가
- 공고·면허제한 원문 전달 이후 Sensor dependency 연결
- complete task가 Sensor 이후 실행되도록 입력과 dependency 정리
- 공고 0건 면허제한 수집 skip branch와 join 추가
- MAT-43 `PROCESSING_READINESS_CHECKED` 구조화 로그 적용
- 기존 "readiness Sensor가 아직 없다" 임시 주석 제거

별도 공통 모듈은 먼저 만들지 않는다. 현재와 다음 참가가능지역 수집은 같은 enrichment DAG 안에서 operation 인자만 바꿔 Sensor를 재사용할 수 있다. 다른 DAG에서도 같은 코드가 필요해질 때 순수 판단 로직을 모듈로 추출한다.

## 9. 설정

확정된 운영값은 코드의 명시적인 기본 계약으로 둔다.

```text
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 1800
```

이번 작업에서는 Airflow Variable이나 새 환경 변수를 추가하지 않는다. 운영 환경별로 값이 달라질 근거가 아직 없고, DAG import 시 외부 설정 조회도 만들지 않는다.

기존 설정은 그대로 재사용한다.

- `MATE_BACKEND_BASE_URL`
- `MATE_BACKEND_HTTP_TIMEOUT_SECONDS`
- `MATE_BACKEND_INGESTION_TOKEN`

## 10. 재시도·중복·복구

- readiness GET은 읽기 요청이므로 같은 operation을 반복 조회해도 부작용이 없다.
- Sensor reschedule은 같은 collection run과 operation을 다시 조회한다.
- source payload request key와 complete 멱등 계약은 변경하지 않는다.
- Sensor task를 clear해도 현재 Backend Job 상태에서 다시 조회한다.
- Airflow worker가 종료돼도 reschedule 상태는 Airflow metadata DB에 남아 다시 실행된다.
- Backend worker가 종료되면 공통 Job recovery가 stale Job을 다시 처리하고 Sensor는 그 결과를 기다린다.
- DAG 재실행으로 기존 collectionRunKey가 재사용되면 Backend가 기존 run과 Job 결과를 반환한다.

## 11. 로깅과 관측성

매 poke마다 `PROCESSING_READINESS_CHECKED` 이벤트를 남긴다.

```text
eventCode=PROCESSING_READINESS_CHECKED
remoteSystem=MATE_BACKEND
collectionRunId=101
operation=LICENSE_LIMIT
status=WAITING | READY | FAILED
sourcePayloadCount=3
pendingPayloadCount=1
failedPayloadCount=0
itemCount=100
failedItemCount=0
```

현재 `PipelineLogContext`에 없는 count 필드는 필요한 최소 범위만 보강한다. 전체 readiness JSON을 문자열로 로그에 넣지 않는다.

## 12. 검증 책임

Implement workflow는 승인된 기능 흐름을 완성하고 컴파일, DAG import와 기존 검증으로 실행 가능한 상태를 확인한다.

Test workflow는 승인된 기능 계약, 실제 구현 diff와 현재 코드를 근거로 검증 전략과 범위를 독립적으로 결정한다.

## 13. 구현 Slice

이 작업은 서로 실행 불가능한 중간 상태로 잘게 나누지 않고 하나의 수직 Slice로 구현한다.

```text
Backend readiness client
-> 공통 Sensor
-> BID_NOTICE_LIST 연결
-> 0건 branch
-> LICENSE_LIMIT 연결
-> 컴파일, DAG import, 기존 검증 확인
```

client만 추가하거나 Sensor를 complete와 연결하지 않은 상태를 독립 완료 Slice로 취급하지 않는다.

## 14. 검증 명령

```bash
python3 -m compileall dags plugins config tests
pytest -q
docker compose config
git diff --check
.agents/bin/workflow check
```

Airflow 3.2.1 컨테이너에서 추가로 확인한다.

- 전체 DAG import error 0건
- `@task.sensor`가 `reschedule` 모드로 로드됨
- task graph의 branch/join/Sensor/complete 순서

## 15. 완료 조건

- 원문 전달 직후 complete를 호출하지 않는다.
- 공고 목록과 면허제한이 같은 operation Sensor 계약을 사용한다.
- Sensor 대기 중 Airflow worker slot을 계속 점유하지 않는다.
- 전체 FAILED가 있으면 complete 없이 DAG가 실패한다.
- 부분 성공은 정상 데이터와 실패 기록을 보존한 채 complete된다.
- 공고 0건이면 면허제한 원문 Job을 만들지 않고 두 operation을 정상 완료한다.
- Backend의 MAT-36 readiness 계약과 Airflow 상태 판단이 일치한다.
- MAT-11 참가가능지역 수집이 operation 이름만 추가해 같은 Sensor를 재사용할 수 있다.
