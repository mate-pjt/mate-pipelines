# MAT-51 등록·변경 공고 통합 수집 구현 계획

status: approved
readiness: ready
active_track: MAT-51-registered-changed-bid-collection
linear_issue: MAT-51
parent_issue: MAT-49
repo: mate-pipelines
branch: codex/MAT-51-registered-changed-bid-collection

## 0. 현재 상태와 선행 조건

MAT-50에서 Backend의 공고 목록 계약이 먼저 완성됐다.

- `requestParams.inqryDiv=1`은 `REGISTERED_AT`으로 저장한다.
- `requestParams.inqryDiv=3`은 `CHANGED_AT`으로 저장한다.
- 공고 목록 Job은 `Collection Run + BID_NOTICE_LIST + queryType + pageNo`로 구분한다.
- 같은 공고가 두 조회에 모두 나타나도 공고 키와 원본 버전 시각으로 최신 값만 반영한다.
- 두 query type의 Job은 같은 `BID_NOTICE_LIST` readiness와 complete에서 함께 집계한다.

Pipeline의 현재 상태는 다음과 같다.

| 경로 | 현재 역할 | MAT-51 처리 |
|---|---|---|
| `nara_bid_notice_enrichment_sync` | 등록일 공고 전체 페이지와 면허제한·참가가능지역 통합 수집 | 등록일·변경일 공고 전체 페이지를 같은 Run에서 수집하도록 확장 |
| `nara_bid_incremental_sync` | 등록일·변경일 공고를 각각 첫 페이지만 수집하는 초기형 증분 DAG | 통합 경로가 완전히 대체하므로 제거 |
| `nara_bid_notice_license_limit_sync` | Backend가 선정한 면허제한 target의 단건 보충 수집 | 동작은 유지하고 역할이 드러나는 `target_sync` 이름으로 변경 |

## 1. 목적

한 번의 30분 Collection Run에서 새로 등록된 공고와 기존 공고의 변경분을 모두 수집하고, 두 조회의 Backend 비동기 처리가 끝난 뒤 `BID_NOTICE_LIST` operation을 한 번만 완료한다.

```mermaid
flowchart TD
    A["30분 Collection Run 생성"] --> B["REGISTERED_AT 전체 페이지"]
    A --> C["CHANGED_AT 전체 페이지"]
    B --> D["BID_NOTICE_LIST readiness"]
    C --> D
    D --> E["BID_NOTICE_LIST complete 한 번"]
    E --> F["면허제한 WINDOW 수집"]
    E --> G["참가가능지역 WINDOW 수집"]
```

## 2. 비목표

- Backend API, DB schema, 공고 freshness 규칙 변경
- 공사·물품·용역 공통 수집 확장 (`MAT-35`)
- 면허제한 재처리 요청, claim, processing token과 repair DAG (`MAT-28`, `MAT-29`)
- Backend가 선정한 면허제한 target 수집 동작 변경
- 기초금액/A DAG 변경
- `catchup=true` 전환 또는 자동 누락 window 감지
- 원문 JSON의 Airflow metadata DB 보관

## 3. 최종 DAG 구성

### 3.1 운영 주수집 DAG

```text
DAG ID: nara_bid_notice_enrichment_sync
schedule: */30 * * * *
catchup: false
```

기존 schedule, window 계산, Collection Run 생성과 후속 보강 operation은 유지한다.

```text
build_collection_window
-> create_collection_run
-> REGISTERED_AT 첫 page 수집·Backend 전달
-> REGISTERED_AT 나머지 page 수집·Backend 전달
-> CHANGED_AT 첫 page 수집·Backend 전달
-> CHANGED_AT 나머지 page 수집·Backend 전달
-> BID_NOTICE_LIST readiness
-> BID_NOTICE_LIST complete
-> LICENSE_LIMIT / PARTICIPATION_REGION 병렬 수집
```

등록일과 변경일 분기는 서로 기다리지 않고 실행할 수 있다. 다만 readiness는 두 분기의 모든 page Task를 upstream으로 가져야 한다.

### 3.2 면허제한 target 수집 DAG 이름 정리

현재 DAG는 Backend가 반환한 공고 target을 단건 API로 수집한다. 정상 WINDOW 주수집이나 정식 repair와 구분하기 위해 동작은 유지하고 이름만 바꾼다.

```text
기존 파일: dags/nara_bid_notice_license_limit_sync.py
변경 파일: dags/nara_bid_notice_license_limit_target_sync.py

기존 DAG ID: nara_bid_notice_license_limit_sync
변경 DAG ID: nara_bid_notice_license_limit_target_sync
```

`target_sync`는 현재 기능을 정확히 나타낸다.

```text
Backend target 조회
-> target별 나라장터 면허제한 단건 호출
-> 원문 Backend 전달
```

이 DAG를 `repair` 또는 `backfill`로 부르지 않는다. 요청 저장·claim·token 기반 정식 repair는 MAT-28/29의 별도 책임이다.

### 3.3 제거하는 DAG

`nara_bid_incremental_sync`는 제거한다. 등록일·변경일 조회, 30분 schedule과 Backend 전달 역할을 운영 주수집 DAG가 상위 계약까지 포함해 대체하기 때문이다.

제거 범위에는 DAG 파일과 Pipeline 저장소 안의 실행 안내·활성 DAG 목록 참조가 포함된다. Backend와 장기 도메인 문서는 수정하지 않는다.

## 4. 공고 목록 Task 계약

### 4.1 첫 페이지 계획

같은 Collection Run context에서 고정된 두 계획을 만든다.

```text
REGISTERED_AT
inqryDiv=1
pageNo=1

CHANGED_AT
inqryDiv=3
pageNo=1
```

두 계획은 다음 값을 공유한다.

```text
queryWindow
numOfRows
collectionRunId
collectionOperation=BID_NOTICE_LIST
```

고정된 두 query type을 하나의 불투명한 목록으로 숨기지 않고 Airflow Graph에서 등록일과 변경일 Task ID가 구분되도록 구성한다. 실제 수집·전달 함수와 pagination helper는 공유한다.

### 4.2 수집과 Backend 전달

각 page Task 안에서 다음을 한 번에 수행한다.

```text
나라장터 page 조회
-> 원문 JSON을 지역 변수에 유지
-> Backend 원문 접수 API 호출
-> 접수 성공 후 totalCount 검증
-> 첫 page는 pageNo와 totalCount만 반환
```

Backend 접수에 실패하면 작은 pagination 결과도 반환하지 않는다. Airflow가 Task를 재시도하면 같은 window, query type, page와 page size로 다시 조회·전달한다.

### 4.3 Pagination

REGISTERED_AT과 CHANGED_AT은 각각 독립적인 `totalCount`를 가진다.

```text
registeredTotalCount=2300, numOfRows=999
-> REGISTERED_AT page 2, 3

changedTotalCount=120, numOfRows=999
-> CHANGED_AT 나머지 page 없음
```

첫 페이지 XCom에는 다음 제어값만 남긴다.

```json
{
  "pageNo": 1,
  "totalCount": 2300
}
```

나머지 mapped page Task는 다음 Task가 사용할 값이 없으므로 XCom을 만들지 않는다.

### 4.4 조회 분기 합류

다음 네 실행 묶음이 모두 실패 없이 끝나야 readiness로 진행한다.

```text
REGISTERED_AT 첫 page
REGISTERED_AT 나머지 pages
CHANGED_AT 첫 page
CHANGED_AT 나머지 pages
```

한 query type의 `totalCount=0`은 정상이다. 첫 page 원문은 Backend에 보존되고 나머지 mapped Task만 빈 mapping으로 끝난다. 첫 page 성공을 합류 신호로 사용하므로 zero-length mapping이 readiness를 잘못 skip시키지 않아야 한다.

어느 한 page라도 최종 실패하면 readiness와 complete로 진행하지 않는다.

## 5. Readiness와 후속 보강

두 query type은 같은 `collectionRunId`와 `BID_NOTICE_LIST` operation을 사용한다.

```text
Backend readiness 집계
-> REGISTERED_AT Job 전체
-> CHANGED_AT Job 전체
```

판단은 기존 공통 Sensor 계약을 유지한다.

| 응답 | Pipeline 동작 |
|---|---|
| `failedPayloadCount > 0` | complete 없이 DAG 실패 |
| `pendingPayloadCount > 0` | worker를 반납하고 60초 뒤 재확인 |
| `readyToComplete=true` | Sensor 완료 후 complete 호출 |
| pending 0, ready false | Backend 계약 모순으로 즉시 실패 |

`BID_NOTICE_LIST` complete는 한 번만 호출한다. Backend가 반환하는 기준 공고 수는 등록일·변경일 원문에서 실제로 연결된 공고의 합집합이다. 같은 공고가 두 조회에 있어도 후속 면허제한·참가가능지역의 기준 공고는 중복되지 않는다.

면허제한과 참가가능지역은 `BID_NOTICE_LIST` complete 성공 뒤에만 시작하는 기존 dependency를 유지한다.

## 6. Backend API와 멱등 계약

새 Backend endpoint는 만들지 않는다.

공고 목록 원문은 기존 API를 사용한다.

```text
POST /internal/v1/nara/source-payloads
```

request metadata는 query type을 구분한다.

```json
{
  "inqryDiv": "1 또는 3",
  "inqryBgnDt": "YYYYMMDDHHmm",
  "inqryEndDt": "YYYYMMDDHHmm",
  "pageNo": 1,
  "numOfRows": 999
}
```

canonical requestKey는 기존 형식을 유지한다.

```text
NARA:{operation}:div={inqryDiv}:from={from}:to={to}:page={pageNo}:rows={numOfRows}
```

따라서 같은 window의 등록일 page 1과 변경일 page 1은 서로 다른 requestKey를 가진다. 동일 Task 재시도와 응답 유실 후 재전달은 Backend 멱등 계약으로 기존 Job을 반환한다.

## 7. Schedule, backfill과 동시 실행

- 운영 schedule은 기존 30분 주기를 유지한다.
- 기본 `catchup=False`와 overlap 0분을 변경하지 않는다.
- 수동 `window_start`, `window_end`, `collection_mode=BACKFILL` 실행도 등록일과 변경일을 모두 조회한다.
- 두 query type에 별도 Collection Run을 만들지 않는다.
- 모든 나라장터 page Task는 공용 `nara_api` Pool을 사용한다.
- 나라장터 HTTP Task는 기존 공통 정책인 최대 3회 실행, 1분 시작·최대 2분 지수 backoff를 유지한다.
- 일반 Backend 호출과 readiness Sensor의 기존 timeout·오류 분류를 유지한다.

## 8. 실패와 복구

### 외부 호출 실패

나라장터 timeout, 429와 5xx는 기존 RemoteCallError 분류와 Airflow Task retry를 사용한다. 인증·잘못된 요청·응답 계약 오류는 즉시 실패한다.

### Backend 접수 이후 처리 실패

원문 접수 이후의 파싱·정규화 재시도와 stale Job 복구는 Backend 공통 Processing Job이 담당한다. Airflow는 readiness로 terminal 상태만 확인한다.

### 누락 window

자동 누락 감지는 이번 범위가 아니다. 운영자가 통합 DAG를 명시적인 window와 `BACKFILL` mode로 재실행한다.

### 면허제한 target 보충

이름을 변경한 `nara_bid_notice_license_limit_target_sync`가 현재 동작을 그대로 유지한다. 정식 요청·claim 기반 복구는 MAT-28/29에서 구현한 뒤 MAT-52에서 이 DAG의 제거 여부를 확정한다.

## 9. 관측 가능성

등록일 page와 변경일 page는 같은 operation과 page 번호를 사용할 수 있으므로 로그에서 query type을 구분할 수 있어야 한다.

`PipelineLogContext`의 허용 필드에 다음을 추가한다.

```text
query_type -> queryType
```

공고 page 수집·Backend 접수 로그에는 `REGISTERED_AT` 또는 `CHANGED_AT`을 기록한다. service key와 원문 JSON은 로그에 포함하지 않는다.

## 10. 예상 변경 범위

주요 수정·이동·삭제 대상은 다음과 같다.

```text
dags/nara_bid_notice_enrichment_sync.py
dags/nara_bid_incremental_sync.py                         # 제거
dags/nara_bid_notice_license_limit_sync.py                # 이름 변경
dags/nara_bid_notice_license_limit_target_sync.py         # 변경 후 경로
plugins/mate_pipelines/pipeline_logging.py
README.md
docs/nara-local-runbook.md
```

기존 공고 payload helper, Backend client, runtime configuration은 현재 계약으로 충분하므로 우선 재사용한다. 구현 중 실제 계약 불일치가 발견되지 않으면 새 범용 abstraction이나 새 환경 변수를 추가하지 않는다.

## 11. 구현 단위

하나의 수직 Slice로 구현한다.

```text
등록·변경 전체 page 분기
-> 단일 readiness/complete 연결
-> 후속 보강 dependency 유지
-> 대체된 증분 DAG 제거
-> 면허제한 target DAG 이름 정리
-> 운영 로그와 저장소 실행 안내 정합성 반영
```

두 query type 중 하나만 연결한 중간 상태나 Backend bean이 없는 임시 코드는 만들지 않는다.

## 12. 로컬 실행과 구현 검증

필요한 실행 설정은 기존 통합 DAG와 같다.

```text
NARA_SERVICE_KEY
NARA_BID_NOTICE_LIST_URL
MATE_BACKEND_BASE_URL
MATE_BACKEND_INGESTION_TOKEN (선택)
nara_api Pool 4 slots
```

구현 단계의 기본 검증은 다음과 같다.

```text
Python 전체 compile
Airflow 3.2.1 DAG import error 0
통합 DAG graph와 schedule 로드
Docker Compose 설정 해석
git diff --check
.agents/bin/workflow check
```

## 13. 운영 전환 고려사항

- DAG ID가 바뀐 면허제한 target DAG는 Airflow에서 새로운 DAG로 보인다. 현재 운영 전이므로 과거 실행 이력 이전은 하지 않는다.
- 제거된 `nara_bid_incremental_sync`의 과거 metadata는 코드 삭제와 별개로 Airflow DB에 남을 수 있다. metadata 보존·정리는 MAT-47 정책을 따른다.
- MAT-35에서 물품·용역을 추가할 때 이 통합 구조를 기준으로 업무 유형별 source API를 확장한다.
- MAT-28/29 전까지 면허제한 target DAG는 정식 repair가 아니라 기존 대상 조회 기반 보충 경로로 운영한다.

## 14. Wiki Update Check

query type과 공고 freshness의 장기 계약은 MAT-50에서 이미 확정됐다. MAT-51은 그 계약을 Airflow에 연결하므로 새 ADR은 필요하지 않다.

구현 완료 후 `mate-docs`의 활성 DAG 목록이나 공고 수집 흐름에 이전 증분 DAG 이름이 남아 있으면 별도 문서 작업에서 현재 통합 흐름으로 갱신한다. 이 Pipeline 변경에서 `mate-docs` 작업공간은 수정하지 않는다.
