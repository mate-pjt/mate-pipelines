# MAT-46 나라장터 원문 JSON XCom 제거 및 수집·전달 Task 통합

status: approved
active_track: MAT-46-remove-source-payload-xcom
linear_issue: MAT-46
repo: mate-pipelines
branch: codex/MAT-46-remove-source-payload-xcom
readiness: ready

## 0. 목적

`nara_bid_notice_enrichment_sync`에서 나라장터 공고 목록과 면허제한 원문 JSON 전체가 Airflow XCom과 metadata DB를 거치지 않게 한다.

현재는 나라장터 page 수집 Task가 원문 전체를 반환하고, 별도 Backend 전달 Task가 그 반환값을 XCom에서 읽는다.

```text
나라장터 page 수집 Task
-> source payload 전체 반환
-> Airflow metadata DB의 XCom에 원문 JSON 저장
-> Backend 전달 Task가 XCom에서 원문을 읽음
-> Mate Backend가 같은 원문을 다시 영구 저장
```

MAT-46은 page 수집과 Backend 전달을 같은 Task 실행 안으로 합쳐 원문을 Task 실행 메모리에만 잠시 보관한다.

```text
하나의 page 동기화 Task
-> 나라장터 API 호출
-> source payload 생성
-> 같은 실행 안에서 Backend 전달
-> 원문은 반환하지 않음
```

이 작업은 Task 수를 줄이는 것 자체가 목적이 아니다. 원문 보존 책임을 Mate Backend 한 곳으로 통일하고, Airflow는 실행 순서와 작은 제어 데이터만 관리하도록 책임을 바로잡는 작업이다.

## 1. 배경과 문제

공고 목록은 page당 최대 999건, 면허제한은 page당 최대 100건이며 운영 DAG는 30분마다 실행된다. 현재 구조를 유지하면 같은 원문이 다음 두 저장소에 중복 보관된다.

```text
Airflow metadata DB
-> Task 간 전달을 위한 XCom 원문 복사본

Mate Backend DB
-> 감사, 재처리, 도메인 정규화를 위한 원본
```

Airflow XCom은 `collectionRunId`, `pageNo`, `totalCount` 같은 작은 Task 간 제어 데이터를 전달하는 용도다. 업무 원문 전체를 반복 저장하면 metadata DB 크기, 직렬화 비용, UI 조회, 백업과 정리 부담이 커진다.

MAT-47은 오래된 Airflow metadata를 정기 정리하는 운영 정책을 별도로 담당한다. MAT-46은 새 실행부터 대용량 원문을 XCom에 만들지 않는 구조 개선이며, 기존에 이미 쌓인 XCom을 삭제하지 않는다.

## 2. 목표

- `BID_NOTICE_LIST` page의 나라장터 조회와 Backend 전달을 한 Task 실행으로 통합한다.
- `LICENSE_LIMIT` window page의 나라장터 조회와 Backend 전달을 한 Task 실행으로 통합한다.
- 첫 page는 나머지 page 계획에 필요한 `pageNo`, `totalCount`만 XCom으로 반환한다.
- 나머지 dynamic mapped page Task는 업무 데이터를 반환하지 않는다.
- 기존 page별 병렬 실행과 page별 자동 재시도를 유지한다.
- 기존 requestKey 멱등성, 구조화 로그, 오류 분류를 유지한다.
- 기존 0건 분기, readiness Sensor, complete 호출 순서를 유지한다.
- 이후 참가가능지역과 기초금액 수집이 재사용할 수 있는 원문 비저장 Task 경계를 확립한다.

## 3. 비목표

- Airflow Object Storage XCom Backend나 S3 임시 원문 저장소를 도입하지 않는다.
- 기존 Airflow metadata를 정리하지 않는다. 이 작업은 MAT-47 범위다.
- Mate Backend의 원문 저장 모델, requestKey 정책, readiness API를 변경하지 않는다.
- 나라장터 API 요청 조건, page 크기, 30분 schedule을 변경하지 않는다.
- 수동 backfill의 window 계산이나 collection run 계약을 변경하지 않는다.
- 참가가능지역, 기초금액, 첨부파일 수집을 추가하지 않는다.
- Dynamic Task Mapping을 제거하거나 page를 순차 처리로 바꾸지 않는다.
- 별도 page 진행상황 테이블이나 Airflow checkpoint 테이블을 만들지 않는다.

## 4. 확정된 설계 계약

### 4.1 원문 소유권

```text
Airflow
-> 외부 API 호출과 Backend 전달을 오케스트레이션
-> 작은 제어 데이터와 Task 상태 관리

Mate Backend
-> 최초 접수 원문 영구 보존
-> requestKey 중복 처리
-> 비동기 파싱, 정규화, 처리 상태 관리
```

원문 JSON은 page 동기화 Task의 지역 변수로만 존재한다. Task 성공 반환값, XCom, 구조화 로그에는 원문을 포함하지 않는다.

### 4.2 Task 재시도와 Backend 멱등성

나라장터 조회와 Backend 전달은 같은 Airflow Task의 한 번의 실행 안에서 순서대로 수행한다.

```text
나라장터 조회 성공
-> Backend 전달 성공
-> Task 성공
```

Backend의 timeout, 연결 실패, HTTP 408/429/5xx 같은 일시 오류가 발생하면 Task 전체가 재시도된다. 이전 원문을 Airflow에 저장하지 않으므로 재시도는 나라장터 조회부터 다시 수행한다.

```text
첫 실행
나라장터 조회 성공
-> Backend 저장 전 503
-> Task 실패

재시도
동일 window/page 나라장터 재조회
-> 동일 requestKey로 Backend 전달
-> 두 번째 원문을 최초 저장
```

Backend가 원문을 저장했지만 응답만 유실된 경우에도 같은 Task가 재시도된다.

```text
첫 실행
Backend 최초 원문 저장 완료
-> 응답 유실

재시도
나라장터 재조회
-> 동일 requestKey 전달
-> Backend는 최초 원문 유지
-> duplicate=true 응답
-> Airflow는 정상 성공으로 처리
```

같은 논리적 page는 기존 requestKey 생성 규칙에 따라 항상 같은 requestKey를 사용한다. 중복 응답은 성공이며 재조회한 원문으로 최초 원문을 덮어쓰지 않는다.

인증, 권한, 잘못된 요청값, Backend 응답 계약 오류 같은 영구 오류는 기존 `RemoteCallError` 분류에 따라 재시도 없이 실패한다.

### 4.3 첫 page 결과와 totalCount

첫 page는 나머지 page 수를 계산해야 하므로 Backend 접수 성공 후 다음 작은 값만 반환한다.

```json
{
  "pageNo": 1,
  "totalCount": 2300
}
```

처리 순서는 다음과 같다.

```text
나라장터 첫 page 조회
-> payloadJson 객체 여부 확인
-> 원문을 Backend에 전달
-> Backend 접수 성공 또는 duplicate 성공
-> 원문 응답에서 totalCount 추출 및 검증
-> pageNo + totalCount만 반환
```

Backend 전달이 실패하면 첫 page Task는 값을 반환하지 않으므로 나머지 page 계획도 생성되지 않는다.

`payloadJson` 자체가 객체가 아니면 Backend 요청 구조를 만들 수 없는 로컬 계약 오류로 보고 전달하지 않는다. 객체인 원문은 Backend 접수를 먼저 완료하며, 이후 `totalCount` 검증이 실패하면 원문이 보존된 상태에서 `AirflowFailException`으로 Task를 실패시킨다.

재시도 시 같은 종료된 30분 window를 다시 조회한 `totalCount`를 사용한다. 정정공고는 새 등록 시점의 후속 window에서 수집되며, 짧은 재시도 사이 동일 window의 공고 수는 사실상 안정적이라는 운영 전제를 사용한다. 별도 snapshot 저장이나 Backend totalCount 응답 확장은 하지 않는다.

### 4.4 나머지 page 결과

나머지 page는 다음 Task가 사용할 데이터가 없다. page별 Task 성공 여부 자체가 readiness Sensor의 선행조건이므로 원문이나 접수 결과를 반환하지 않는다.

구현 시 나머지 page Task는 XCom push를 명시적으로 끄거나, 동일한 효과가 검증되는 Task 설정을 사용한다.

```text
page 2 동기화 Task
-> 나라장터 조회
-> Backend 전달
-> 반환값 없음

page 3 동기화 Task
-> 나라장터 조회
-> Backend 전달
-> 반환값 없음
```

`requestKey`, Backend 접수 상태와 실패 분류는 기존 구조화 로그에서 확인한다. 다음 Task가 사용하지 않는 Backend 전체 응답은 XCom에 남기지 않는다.

### 4.5 Dynamic Task Mapping과 page별 복구

Dynamic Task Mapping은 그대로 유지한다.

```text
remaining page plan [2, 3, 4]
-> sync page[0] = page 2
-> sync page[1] = page 3
-> sync page[2] = page 4
```

각 mapped Task instance는 독립적인 상태와 retry 횟수를 가진다.

```text
page 2 SUCCESS
page 3 일시 오류 -> page 3만 자동 retry
page 4 SUCCESS
```

실패 page가 자동 재시도에서 성공하면 readiness Sensor로 진행한다. 재시도를 모두 사용한 뒤에도 실패하면 readiness와 complete는 실행하지 않고 DAG가 실패한다. 운영자는 실패한 mapped Task만 clear하여 다시 실행할 수 있다.

별도 page 진행상황 저장소는 만들지 않는다. Airflow의 page별 Task 상태와 Backend requestKey 멱등성을 복구 근거로 사용한다.

## 5. 전체 데이터 흐름

### 5.1 공고 목록

```text
collection window 계산
-> Backend collection run 생성
-> 공고 첫 page plan 생성
-> 공고 첫 page 동기화 Task
   -> 나라장터 공고 API 호출
   -> payloadJson 객체 여부 확인
   -> Backend 원문 전달
   -> totalCount 추출 및 검증
   -> {pageNo, totalCount} 반환
-> totalCount로 나머지 page plan 생성
-> 공고 나머지 page 동기화 mapped Task 병렬 실행
   -> 각 Task 안에서 나라장터 호출 + Backend 전달
   -> 반환값 없음
-> BID_NOTICE_LIST readiness Sensor
-> BID_NOTICE_LIST complete
```

### 5.2 면허제한

```text
BID_NOTICE_LIST complete의 totalNoticeCount 확인

0건
-> 면허제한 나라장터 호출 생략
-> 면허제한 Backend 원문 전달 생략
-> 기존 skip 경로를 거쳐 join

1건 이상
-> 면허제한 첫 page plan 생성
-> 면허제한 첫 page 동기화 Task
   -> 나라장터 면허제한 window API 호출
   -> payloadJson 객체 여부 확인
   -> Backend 원문 전달
   -> totalCount 추출 및 검증
   -> {pageNo, totalCount} 반환
-> totalCount로 나머지 page plan 생성
-> 면허제한 나머지 page 동기화 mapped Task 병렬 실행
   -> 반환값 없음
-> join

join
-> LICENSE_LIMIT readiness Sensor
-> LICENSE_LIMIT complete
```

## 6. DAG Task 설계

### 6.1 유지하는 Task

다음 Task와 책임은 변경하지 않는다.

- `build_collection_window`
  - 입력: Airflow logical date와 수동 실행 params
  - 출력: query window, collection run key, operation별 page 크기
- `create_collection_run`
  - 입력: collection window
  - 출력: collection context와 `collectionRunId`
- `build_first_bid_notice_page_plan`
- `wait_for_bid_notice_list_readiness`
- `complete_bid_notice_list_operation`
- `choose_license_limit_collection_path`
- `skip_license_limit_collection`
- `join_license_limit_collection`
- `build_first_license_limit_page_plan`
- `wait_for_license_limit_readiness`
- `complete_license_limit_operation`

수집과 전달이 합쳐지는 Task는 다음 이름으로 고정한다.

| 기존 수집 Task | 기존 전달 Task | 변경 후 통합 Task |
| --- | --- | --- |
| `collect_first_bid_notice_source_payload` | `post_first_bid_notice_source_payload_to_backend` | `sync_first_bid_notice_page` |
| `collect_remaining_bid_notice_source_payload` | `post_remaining_bid_notice_source_payload_to_backend` | `sync_remaining_bid_notice_page` |
| `collect_first_license_limit_source_payload` | `post_first_license_limit_source_payload_to_backend` | `sync_first_license_limit_page` |
| `collect_remaining_license_limit_source_payload` | `post_remaining_license_limit_source_payload_to_backend` | `sync_remaining_license_limit_page` |

표의 기존 수집·전달 Task 네 쌍은 새 통합 Task로 대체하고 제거한다. 그 밖의 Task ID는 기존 이름을 유지한다.

### 6.2 공고 첫 page 동기화 Task

대상 책임:

1. 입력 plan의 query window, pageNo, numOfRows, collectionRunId, operation을 검증한다.
2. 기존 `collect_bid_notice_source_payload()`로 나라장터 page를 조회하고 Backend 요청 body를 만든다.
3. `payloadJson`이 객체인지 확인하고, 객체가 아니면 Backend에 전달하지 않고 실패한다.
4. 기존 `_post_source_payload()`로 같은 source payload를 Backend에 전달하고 접수 성공 또는 duplicate 성공을 확인한다.
5. `payloadJson`에서 기존 `get_bid_notice_total_count()`로 totalCount를 검증한다.
6. 검증이 성공하면 `{pageNo, totalCount}`를 반환한다. 검증이 실패하면 원문이 Backend에 보존된 상태에서 `AirflowFailException`으로 실패한다.

원문과 Backend 전체 응답은 Task 반환값에 포함하지 않는다.

### 6.3 공고 나머지 page 동기화 mapped Task

각 plan에 대해 공고 첫 page와 같은 수집·전달 순서를 실행한다. totalCount는 다음 orchestration에 사용하지 않으므로 반환하지 않는다.

`sync_remaining_bid_notice_page`는 `do_xcom_push=False`를 명시하고 값을 반환하지 않는다. mapped Task의 직접 downstream은 기존 BID_NOTICE_LIST readiness Sensor다. 데이터 인자로 연결하지 않고 graph dependency만 연결한다.

### 6.4 면허제한 첫 page 동기화 Task

대상 책임:

1. 입력 plan을 검증한다.
2. 기존 `collect_license_limit_window_source_payload()`로 나라장터 면허제한 window page를 조회한다.
3. `payloadJson`이 객체인지 확인하고, 객체가 아니면 Backend에 전달하지 않고 실패한다.
4. 기존 `_post_source_payload()`로 원문을 Backend에 전달하고 접수 성공을 확인한다.
5. `payloadJson`에서 기존 `get_license_limit_total_count()`로 totalCount를 검증한다.
6. 검증이 성공하면 `{pageNo, totalCount}`를 반환한다. 검증이 실패하면 원문이 Backend에 보존된 상태에서 `AirflowFailException`으로 실패한다.

### 6.5 면허제한 나머지 page 동기화 mapped Task

각 plan에 대해 면허제한 수집과 Backend 전달을 같은 Task에서 수행한다. `sync_remaining_license_limit_page`는 `do_xcom_push=False`를 명시하고 값을 반환하지 않는다.

mapped Task의 downstream은 기존 license-limit join이다. 어느 mapped instance라도 최종 실패하면 join이 성공 경로로 우회하지 않아야 한다.

## 7. Pagination helper 변경

현재 나머지 page plan helper는 첫 source payload 전체를 입력받고 그 안의 `payloadJson`에서 totalCount를 읽는다.

```text
현재
build_remaining_*_page_plans(collection_plan, first_source_payload)
```

MAT-46 이후에는 첫 page의 작은 control result만 입력받도록 바꾼다.

```text
변경 후
build_remaining_*_page_plans(collection_plan, first_page_result)

first_page_result
-> pageNo
-> totalCount
```

helper는 다음을 검증한다.

- `pageNo`는 bool이 아닌 양의 정수
- `totalCount`는 bool이 아닌 0 이상의 정수
- `numOfRows`는 양의 정수
- query window와 collection run 정보가 plan에 존재

page 계산은 기존 공식을 유지한다.

```text
totalCount = 0
-> remaining plans = []

totalCount <= numOfRows
-> remaining plans = []

totalCount > numOfRows
-> ceil(totalCount / numOfRows)
-> first page 다음부터 마지막 page까지 plan 생성
```

helper가 source payload나 payloadJson을 다시 요구해서는 안 된다.

## 8. DAG dependency와 zero-length mapping

### 8.1 공고 목록

```text
first bid notice sync SUCCESS
remaining bid notice mapped sync 전체 SUCCESS 또는 zero-length SKIPPED
-> readiness Sensor
```

나머지 page가 없는 정상 1-page 실행에서 mapped Task는 zero-length로 `SKIPPED`가 된다. MAT-45에서 확정한 readiness Sensor의 `none_failed_min_one_success`를 유지해 첫 page가 성공했다면 Sensor가 실행되게 한다.

어느 remaining mapped Task라도 `FAILED`이면 Sensor는 실행되지 않는다.

### 8.2 면허제한

join의 직접 선행조건은 다음 세 경로를 유지한다.

- 공고 0건의 `skip_license_limit_collection`
- 면허제한 첫 page 동기화 Task
- 면허제한 나머지 page mapped 동기화 Task 전체

`none_failed_min_one_success` 계약을 유지한다.

```text
공고 0건
-> skip 경로 SUCCESS
-> 수집 경로 SKIPPED
-> join 실행

공고 1건 이상, 면허제한 1-page
-> first sync SUCCESS
-> remaining mapping SKIPPED
-> join 실행

공고 1건 이상, remaining page 중 하나 FAILED
-> join 실행 안 됨
-> readiness/complete 실행 안 됨
```

## 9. 오류와 재시도 정책

기존 MAT-43 분류를 그대로 사용한다.

### 재시도 가능한 오류

- timeout과 connection 오류
- HTTP 408, 429, 5xx
- 재시도 가능으로 분류된 나라장터 업무 오류

이 오류는 Task 전체 retry를 일으킨다. Backend 단계에서 발생했더라도 나라장터 조회부터 다시 시작한다.

### 재시도하지 않는 오류

- 잘못된 요청 파라미터
- 서비스 키와 인증 오류
- 권한 오류
- JSON과 Backend 응답 계약 오류
- 필수 필드 또는 타입 오류

이 오류는 기존 `execute_remote_call()` 계약에 따라 즉시 실패한다.

### Backend duplicate 응답

- 실패가 아니다.
- 최초 저장 원문을 유지한다.
- 동일 page의 Task retry와 전체 DAG 재실행을 정상 성공으로 수렴시킨다.

## 10. 구조화 로그와 관찰 가능성

한 page 동기화 Task 안에서 기존 원격 호출 경계 로그를 각각 유지한다.

```text
나라장터 조회 성공
-> SOURCE_PAGE_COLLECTED

Backend 접수 성공 또는 duplicate 성공
-> SOURCE_PAYLOAD_ACCEPTED
```

Backend 전달 실패 시 한 Task 로그 안에서 나라장터 조회 성공 이후 Backend 실패가 이어져 원인을 구분할 수 있어야 한다. Task retry 시 나라장터 성공 로그가 다시 남는 것은 실제 재호출을 반영한 정상 동작이다.

로그에는 다음 작은 식별 정보만 사용한다.

- operation
- remoteSystem
- collectionRunId
- pageNo
- requestKey
- itemCount
- Backend status
- retry 판단과 시도 횟수

다음을 로그나 예외 메시지에 남기지 않는다.

- serviceKey
- Authorization token
- 전체 URL query string
- 원문 JSON
- Backend 전체 응답 JSON

수집 성공과 Backend 접수 성공을 합친 새 중복 이벤트를 추가하지 않는다. 기존 두 경계 이벤트로 충분하다.

## 11. Backend API 계약

기존 endpoint와 요청 body를 그대로 사용한다.

### BID_NOTICE_LIST

```http
POST /internal/v1/nara/source-payloads
```

### LICENSE_LIMIT

```http
POST /internal/v1/nara/bid-notice-license-limits/source-payloads/ingest
```

기존 `post_source_payload_to_backend()`의 다음 계약을 유지한다.

- requestKey 문자열 검증
- 요청과 응답 requestKey 일치 검증
- `RECEIVED`, `PROCESSING`, `RETRY_WAIT`, `PROCESSED`, `PARTIALLY_PROCESSED` 수용
- `FAILED`와 미지원 상태 거부
- `duplicate=true`도 정상 성공

Backend API 응답에 totalCount를 추가하지 않는다.

## 12. 설정, schedule과 backfill

새 Airflow Variable, Connection, 환경 변수는 추가하지 않는다.

다음 기존 설정을 유지한다.

- `NARA_SERVICE_KEY`
- `NARA_BID_NOTICE_LIST_URL`
- `NARA_LICENSE_LIMIT_URL`
- `MATE_BACKEND_BASE_URL`
- `MATE_BACKEND_INGESTION_TOKEN`
- 나라장터와 Backend timeout 설정
- operation별 numOfRows 설정

운영 schedule은 `*/30 * * * *`, `catchup=False`를 유지한다.

수동 `window_start`, `window_end`, `collection_mode` backfill params도 유지한다. 같은 window의 재실행은 동일 collectionRunKey와 page requestKey를 사용해 Backend 중복 처리로 수렴한다.

## 13. 예상 변경 파일

### Production

- `dags/nara_bid_notice_enrichment_sync.py`
  - 공고와 면허제한의 수집 Task + Backend 전달 Task를 operation별 동기화 Task로 통합
  - 첫 page의 작은 control result 반환
  - remaining mapped Task의 XCom push 제거
  - 기존 별도 post Task와 원문 XCom 연결 제거
  - readiness와 join dependency 재연결

- `plugins/mate_pipelines/nara/payloads.py`
  - 공고 나머지 page plan helper가 원문 대신 `{pageNo, totalCount}`를 받도록 변경

- `plugins/mate_pipelines/nara/license_limit_payloads.py`
  - 면허제한 window 나머지 page plan helper가 원문 대신 작은 첫 page 결과를 받도록 변경

새 공통 모듈은 실제 중복이 명확히 줄어드는 경우에만 추가한다. 공고와 면허제한의 API·payload builder가 다르므로 과도한 callback 기반 추상화는 만들지 않고, 기존 operation별 helper와 공통 Backend post helper를 우선 재사용한다.

## 14. 구현 단위

하나의 수직 Slice로 구현한다.

```text
pagination helper 입력 축소
-> operation별 page 동기화 helper/Task 구성
-> 공고 DAG graph 연결
-> 면허제한 DAG graph 연결
-> 구식 collect -> XCom -> post 경로 제거
-> import와 기존 회귀 검증
```

helper만 먼저 만들고 실제 DAG는 나중에 바꾸면 사용되지 않는 코드가 생긴다. 반대로 DAG 한 operation만 전환하면 같은 DAG 안에 두 실행 패턴이 공존해 다음 작업자가 혼동한다. 변경 범위가 한 DAG와 기존 helper 두 곳에 국한되므로 한 번에 실행 가능한 수직 Slice로 완성하는 것이 적절하다.

구현 내부 순서는 다음을 권장한다.

1. 두 pagination helper가 작은 첫 page 결과를 받도록 변경한다.
2. 공고 page의 나라장터 조회와 Backend 전달을 묶는 operation helper를 만든다.
3. 공고 첫 page와 remaining mapped Task를 새 helper에 연결한다.
4. 면허제한에 같은 경계를 적용한다.
5. 기존 별도 post Task와 원문 XCom 변수·의존성을 제거한다.
6. readiness Sensor와 license-limit join의 trigger rule과 선행 Task를 확인한다.
7. 사용하지 않는 import, 함수, 주석을 정리한다.

## 15. 운영 전환 고려사항

- MAT-46 배포는 기존 XCom 데이터를 삭제하지 않는다.
- 이미 실행 중인 DAG Run과 배포 시점이 겹치지 않도록 scheduler/worker 배포 순서를 관리한다.
- 변경 후 첫 운영 실행에서 XCom에 원문 JSON이 생성되지 않는지 확인한다.
- page 수와 Backend source payload 수가 기존과 동일한지 확인한다.
- Airflow worker의 page별 동시 실행 수는 변경하지 않으므로 외부 API와 Backend 부하는 기존 수준을 유지한다.
- MAT-47에서 metadata 보존 기간과 자동 cleanup을 별도로 구성한다.
- MAT-11 참가가능지역과 MAT-42 기초금액 pipeline은 MAT-46의 원문 비저장 Task 경계를 기본 패턴으로 사용한다.

## 16. 승인 후 Wiki Update Check

이 결정은 이후 모든 원문 수집 Task에 반복 적용할 ownership 원칙이다. 최종 승인 후 다음 장기 문서의 기존 설명을 확인한다.

- Airflow는 원문 운반용 저장소가 아니며 Backend가 원문을 보존한다는 architecture 문서
- XCom에는 작은 제어 데이터만 두는 pipeline lesson 또는 운영 문서
- MAT-47 metadata retention 이슈와의 경계

이미 같은 원칙이 충분히 문서화되어 있으면 중복 문서를 만들지 않는다. 단순 MAT-46 진행 로그는 장기 문서에 남기지 않는다.
