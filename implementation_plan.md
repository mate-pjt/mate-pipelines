# MAT-43 Airflow 구조화 로깅 및 HTTP 오류 분류 공통화

status: approved
active_track: MAT-43-airflow-structured-logging
linear_issue: MAT-43
repo: mate-pipelines
readiness: ready

## 0. 목적

현재 파이프라인은 나라장터와 Mate Backend를 호출하지만, 실패 원인과 재시도 여부를 각 클라이언트와 DAG가 제각각 판단한다. 로그도 자유 형식 문자열이라 운영자가 다음 질문에 빠르게 답하기 어렵다.

- 어느 외부 시스템 호출이 실패했는가?
- 어떤 collection run과 operation에서 실패했는가?
- 재시도하면 회복될 오류인가?
- Airflow가 몇 번째 시도 중이며 다시 시도할 예정인가?
- 정상적인 0건 응답인가, 데이터 수집에 실패한 것인가?

이번 작업은 Mate가 직접 남기는 운영 로그와 HTTP 오류 분류를 공통화한다.

```text
Airflow task
  -> 공통 실행 경계
       -> HTTP client 호출
       -> 성공 결과 요약 로그
       -> 실패 유형 분류
       -> 재시도 여부와 시도 횟수를 포함한 실패 로그
       -> Airflow에 예외 전달
```

Airflow 자체 로그는 그대로 유지한다. Airflow는 task 시작, 종료, 재시도, scheduler 상태를 기록하고, Mate 로그는 collection run, operation, request key, 처리 건수와 외부 호출 실패 이유를 기록한다.

## 1. 범위

### 이번 작업에서 하는 것

- Mate 운영 이벤트 코드와 공통 로그 필드를 정의한다.
- 표준 Python `logging`의 구조화 필드(`extra`)를 사용한다.
- Airflow UI에서 구조화 필드를 읽을 수 있는 사람이 읽기 쉬운 formatter를 추가한다.
- 나라장터와 Mate Backend HTTP 오류를 재시도 가능/불가능으로 분류한다.
- HTTP client는 오류를 분류하고, Airflow task 경계가 한 번만 로그를 남기게 한다.
- 현재 enrichment DAG의 나라장터 조회, Backend 전달, operation 완료 경로에 적용한다.
- 비밀값과 원문 JSON이 로그에 노출되지 않도록 검증한다.

### 이번 작업에서 하지 않는 것

- 외부 로그 수집 플랫폼, 대시보드, 알림을 구축하지 않는다.
- Backend의 AppLog 또는 로깅 설정을 수정하지 않는다.
- 모든 과거 DAG를 한 번에 전환하지 않는다.
- readiness Sensor나 참가가능지역 수집 기능을 구현하지 않는다.
- 로그를 애플리케이션 코드에서 JSON 문자열로 직접 직렬화하지 않는다.

중앙 로그 수집과 JSON encoder는 후속 관측성 작업에서 다룬다. 이번에 로그 호출부와 필드 계약을 안정화하면, 나중에는 formatter와 handler만 교체해도 된다.

## 2. 책임 분리

### HTTP client

나라장터 또는 Backend와 통신하고, 응답을 안전한 공통 오류로 바꾼다.

```text
timeout 발생
-> RemoteCallError(errorType=TIMEOUT, retryable=true)

Backend 응답 계약 불일치
-> RemoteCallError(errorType=CONTRACT_ERROR, retryable=false)
```

HTTP client는 로그를 남기지 않는다. 이 계층에는 Airflow의 현재 시도 횟수나 최종 재시도 여부가 없기 때문이다.

### Airflow task 실행 경계

task가 외부 호출을 실행하는 공통 진입점이다. 성공과 실패를 한 번만 기록하고 예외를 다시 던져 Airflow가 task 상태와 재시도를 관리하게 한다.

```python
execute_remote_call(
    context=RemoteCallContext(
        operation="LICENSE_LIMIT",
        remote_system="NARA",
        collection_run_id=101,
        page_no=2,
    ),
    action=lambda: nara_client.fetch_license_limits(...),
)
```

이 helper는 HTTP client 내부에서 호출하지 않는다. DAG task가 호출 경계에서 사용한다.

### Airflow

예외가 task 밖으로 전달되면 Airflow의 `retries`와 `retry_delay` 설정이 실제 재실행을 담당한다. 공통 helper는 재시도 정책을 새로 구현하지 않고 현재 task의 시도 횟수와 남은 재시도를 로그에 기록한다.

- 재시도 가능한 오류는 일반 예외로 다시 전달해 Airflow의 설정된 retry를 사용한다.
- 재시도 불가능한 오류는 `AirflowFailException`으로 변환해 남은 retry가 있어도 즉시 최종 실패시킨다.
- task 코드 안에서 `sleep` 또는 자체 반복문으로 재호출하지 않는다.

## 3. 모듈 구조

새 공통 모듈은 다음 책임으로 나눈다.

```text
plugins/mate_pipelines/
  pipeline_logging.py   이벤트 코드, 공통 필드, 로그 출력
  remote_errors.py      외부 호출 오류 유형과 예외 계약
  task_execution.py     task 경계 실행, 시도 횟수와 로그 레벨 결정

config/
  log_config.py         Airflow 기본 설정을 보존한 Mate formatter 설정
```

`docker-compose.yaml`에는 Airflow가 `config.log_config`를 사용하도록 최소 설정만 추가한다. formatter는 Mate 필드가 있는 로그에는 `key=value` 형식의 부가 정보를 표시하고, 일반 Airflow 로그는 기존 형식을 유지한다.

## 4. 로그 계약

### 4.1 이벤트 코드

문자열 오타와 임의 확장을 막기 위해 `PipelineEventCode(StrEnum)`로 관리한다.

| 이벤트 코드 | 의미 |
|---|---|
| `COLLECTION_RUN_CREATED` | Backend에 collection run이 생성되거나 기존 run을 반환받음 |
| `SOURCE_PAGE_COLLECTED` | 나라장터 페이지 한 건을 정상 조회함 |
| `SOURCE_PAYLOAD_ACCEPTED` | 원문 JSON이 Backend에 안전하게 접수됨 |
| `PROCESSING_READINESS_CHECKED` | Backend의 비동기 처리 상태를 확인함 |
| `COLLECTION_OPERATION_COMPLETED` | operation 완료 요청이 성공함 |
| `REMOTE_REQUEST_FAILED` | 나라장터 또는 Backend 호출이 실패함 |

`PROCESSING_READINESS_CHECKED`는 계약만 먼저 정의한다. MAT-11에서 Sensor가 구현될 때 사용하며 이번 작업에서 Sensor를 새로 만들지 않는다.

공고, 면허제한, 참가가능지역마다 이벤트 코드를 복제하지 않는다. 어떤 작업인지는 `operation=BID_NOTICE_LIST`, `LICENSE_LIMIT`, `PARTICIPATION_REGION` 필드로 구분한다.

### 4.2 오류 유형

이벤트와 오류 유형은 목적이 다르므로 `RemoteErrorType(StrEnum)`를 별도로 둔다.

- `TIMEOUT`
- `CONNECTION_ERROR`
- `RATE_LIMITED`
- `REMOTE_SERVER_ERROR`
- `AUTHENTICATION_ERROR`
- `INVALID_REQUEST`
- `CONTRACT_ERROR`
- `REMOTE_BUSINESS_ERROR`
- `UNKNOWN_REMOTE_ERROR`

### 4.3 공통 필드

로그마다 필요한 값만 추가하되 이름은 고정한다.

| 구분 | 필드 |
|---|---|
| 식별 | `eventCode`, `operation`, `remoteSystem` |
| 실행 | `collectionRunId`, `requestKey`, `pageNo`, `status`, `elapsedMs` |
| 처리 결과 | `itemCount`, `succeededItemCount`, `failedItemCount`, `pendingCount` |
| 오류/재시도 | `errorType`, `httpStatus`, `retryable`, `willRetry`, `attempt`, `maxAttempts` |

Airflow가 이미 제공하는 `dag_id`, `task_id`, `run_id`는 Mate 로그 호출부에서 매번 중복 입력하지 않는다. 후속 JSON formatter가 필요하면 Airflow LogRecord에서 자동 보강한다.

### 4.4 로그 양과 레벨

- 성공 로그는 item마다 남기지 않고 페이지 또는 operation당 한 건만 남긴다.
- 같은 실패는 HTTP client와 task에서 중복 기록하지 않고 task 경계에서 한 번만 남긴다.
- 정상 진행과 결과 요약은 `INFO`다.
- 재시도 가능한 실패이며 시도가 남았으면 `WARNING`이다.
- 재시도 불가능하거나 마지막 시도까지 실패했으면 `ERROR`다.

예시:

```text
원문 999건 조회 성공
INFO SOURCE_PAGE_COLLECTED operation=LICENSE_LIMIT pageNo=2 itemCount=999 elapsedMs=412

Backend 503, 1/3회차
WARNING REMOTE_REQUEST_FAILED remoteSystem=MATE_BACKEND errorType=REMOTE_SERVER_ERROR retryable=true willRetry=true attempt=1 maxAttempts=3

Backend 응답 계약 불일치
ERROR REMOTE_REQUEST_FAILED remoteSystem=MATE_BACKEND errorType=CONTRACT_ERROR retryable=false willRetry=false
```

## 5. HTTP 오류 분류

| 상황 | 분류 | 재시도 |
|---|---|---|
| 연결 실패, timeout | `CONNECTION_ERROR`, `TIMEOUT` | 가능 |
| HTTP 408 | `TIMEOUT` | 가능 |
| HTTP 429 | `RATE_LIMITED` | 가능 |
| HTTP 5xx | `REMOTE_SERVER_ERROR` | 가능 |
| HTTP 400 | `INVALID_REQUEST` | 불가 |
| HTTP 401, 403 | `AUTHENTICATION_ERROR` | 불가 |
| JSON 구조 또는 필수 필드 불일치 | `CONTRACT_ERROR` | 불가 |
| Backend requestKey 불일치 | `CONTRACT_ERROR` | 불가 |
| Backend가 최종 `FAILED` 반환 | `REMOTE_BUSINESS_ERROR` | 불가 |
| 나라장터 정상 응답 `totalCount=0` | 성공 | 해당 없음 |

나라장터 HTTP 200 응답의 `resultCode`는 공식 명세에서 확인한 알려진 코드를 다음처럼 분류한다.

- 인증/입력 오류: 재시도 불가
- 서버 일시 오류: 재시도 가능
- HTTP 429: 재시도 가능
- 나라장터 `resultCode=22` 일일 활용건수 초과: 재시도 불가
- 아직 분류하지 못한 코드: `UNKNOWN_REMOTE_ERROR`, 일반 최대 횟수까지 재시도

알 수 없는 코드를 무한 재시도하지 않는다. Airflow task의 최대 시도 횟수를 모두 사용하면 최종 실패한다.

기존 공개 함수와 예외 클래스를 즉시 무리하게 없애지 않는다. 호출부 호환성이 필요하면 기존 예외가 안전한 공통 오류를 상속하도록 전환하고, 최종적으로 DAG가 공통 속성만 사용하게 한다.

## 6. 민감 정보 보호

다음 값은 로그 필드, 메시지, 예외 문자열에 넣지 않는다.

- 나라장터 `serviceKey`
- `Authorization`, access token과 전체 request header
- query string을 포함한 전체 URL
- 원문 JSON과 전체 response JSON

허용하는 값은 `remoteSystem=NARA`, operation, page 번호, HTTP status, 안전한 오류 유형과 처리 건수다.

`requests` 예외 문자열에는 query string이 포함될 수 있으므로 그대로 로그하지 않는다. 예상 가능한 외부 오류는 민감 값을 제거한 `RemoteCallError`로 변환한다. 디버깅용 원본 예외가 필요하더라도 로그 출력 전에 비밀값이 포함되지 않는지 테스트로 보장한다.

## 7. 구현 Slice

### Slice 1. 구조화 로그 계약과 formatter

목표는 애플리케이션 동작을 바꾸지 않고 공통 로그 언어와 출력 기반을 만드는 것이다.

- `PipelineEventCode`, `RemoteErrorType`, 공통 context 모델 추가
- `PipelineLog` 또는 동등한 얇은 로깅 facade 추가
- 선택 필드가 없어도 안전하게 출력되는 formatter 추가
- Airflow 기본 로그 형식을 보존하면서 Mate 필드만 `key=value`로 추가
- 이벤트 코드, 필드 누락, 일반 Airflow 로그 회귀, 비밀값 비노출 테스트

이 Slice가 끝나면 Airflow UI에서 다음처럼 읽을 수 있어야 한다.

```text
Source page collected | eventCode=SOURCE_PAGE_COLLECTED operation=LICENSE_LIMIT pageNo=1 itemCount=24
```

### Slice 2. HTTP 오류 분류 공통화

나라장터와 Backend 클라이언트의 실패를 공통 계약으로 바꾼다.

- `RemoteCallError`와 안전한 오류 속성 추가
- timeout, connection, HTTP status 분류
- 나라장터 `resultCode` 분류
- Backend 실패 상태, requestKey 불일치, 응답 구조 오류 분류
- 정상 0건 응답은 성공으로 유지
- 기존 client 함수의 성공 반환 형태는 유지
- 클라이언트 안에서는 로그를 남기지 않음

공식 나라장터 `resultCode` 목록은 저장소의 API 명세를 기준으로 매핑하고, 확인되지 않은 코드를 임의로 영구 실패로 단정하지 않는다.

### Slice 3. task 실행 경계와 enrichment DAG 적용

- `execute_remote_call` 공통 helper 추가
- Airflow 현재 시도 횟수와 최대 시도 횟수 계산
- 성공 시 이벤트별 결과 요약 로그
- 실패 시 `retryable`, `willRetry`, `attempt`, `maxAttempts`를 한 번만 기록
- 현재 `nara_bid_notice_enrichment_sync`의 나라장터 조회, Backend 원문 전달, operation 완료 호출에 적용
- 기존 직접 `LOGGER.info` 중 같은 의미의 로그는 공통 이벤트로 교체
- readiness 이벤트는 호출 API만 준비하고 Sensor 기능은 추가하지 않음

대기열이나 새로운 retry loop를 만들지 않는다. helper가 예외를 다시 던지고 Airflow가 기존 task retry 정책대로 재실행한다.

## 8. 테스트 전략

### 로그 계약

- 이벤트 코드와 오류 유형이 안정된 문자열로 출력됨
- 선택 필드가 없는 일반 로그가 깨지지 않음
- 성공은 `INFO`, 재시도 예정 실패는 `WARNING`, 최종/영구 실패는 `ERROR`
- 성공 페이지 한 건당 요약 로그 한 건
- 실패 한 번당 Mate 실패 로그 한 건
- serviceKey, Authorization, query string, 원문 JSON이 로그에 없음

### HTTP 분류

- timeout, connection, 408, 429, 5xx는 재시도 가능
- 400, 401, 403과 응답 계약 오류는 재시도 불가
- 알려진 나라장터 업무 오류 분류
- 알 수 없는 나라장터 코드는 제한된 재시도 대상으로 분류
- `totalCount=0`은 오류가 아님
- Backend requestKey 불일치와 `FAILED` 응답 구분

### DAG 회귀

- enrichment DAG import 성공
- 성공 흐름의 API 호출 순서와 payload가 바뀌지 않음
- 재시도 가능한 오류가 task 밖으로 전달됨
- 재시도 불가 오류는 `AirflowFailException`으로 전달되어 남은 retry 없이 즉시 실패
- retry helper 안에 별도 반복문이나 `sleep`이 없음
- MAT-11의 readiness Sensor 기능이 이번 변경에 포함되지 않았는지 확인

## 9. 검증 명령

```bash
python3 -m unittest discover -s tests -v
python3 -m compileall dags plugins/mate_pipelines
git diff --check
.agents/bin/workflow check
```

Airflow 실행 환경에서는 추가로 다음을 확인한다.

- DAG import error 0건
- 일반 Airflow 로그 형식 유지
- Mate 이벤트의 구조화 필드가 Airflow UI에 표시됨
- 의도적인 timeout/429/400 테스트에서 레벨과 재시도 판단이 계약과 일치함

## 10. 완료 조건

- 나라장터와 Backend 오류가 같은 분류 체계로 표현된다.
- 클라이언트가 실패를 분류하고 task 경계가 로그와 재시도 결정을 한 번만 기록한다.
- 정상 0건과 수집 실패를 구분한다.
- 현재 enrichment DAG의 기능과 호출 계약이 유지된다.
- 민감 정보가 로그와 예외 메시지에 노출되지 않는다.
- Airflow UI에서 사람이 현재 상태를 이해할 수 있다.
- 후속 JSON formatter와 중앙 모니터링을 추가할 때 DAG 호출부를 다시 수정할 필요가 없다.
