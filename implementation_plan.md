# MAT-79 통합 DAG 페이지 수집 흐름 구조 리팩토링

```yaml
active_track: MAT-79-bid-notice-enrichment-page-lifecycle
linear_issue: MAT-79
repository: mate-pipelines
workflow: design
status: approved
readiness: ready
approved_scope:
  - bid-notice-query-pages
  - license-limit-window-pages
  - participation-region-window-pages
  - purchase-item-window-pages
```

## 0. 승인된 결정

`nara_bid_notice_enrichment_sync`의 schedule과 최상위 업무 순서는 유지하면서,
현재 한 파일에 섞인 Airflow workflow 조립과 실행 로직을 feature-first 패키지로
분리한다.

공통화 대상은 다음 10개 page stream의 동일한 lifecycle로 제한한다.

- 공고 목록: 공사·물품·용역 x 등록·변경 query 6개
- 면허제한 window 1개
- 참가가능지역 window 1개
- 구매품목 물품·용역 window 2개

공통 lifecycle은 parse-time에 first task 생성, remaining plan task 생성,
dynamic task mapping, delivered join 생성을 실제로 조립한다. 이미 만들어진 node에
dependency 두 개만 추가하는 장식 helper는 만들지 않는다.

구매품목의 target snapshot, window 처리 readiness, unresolved 단건 보완, 최종
readiness, operation complete, failure finalizer는 구매품목 전용 흐름으로 유지한다.

## 1. 목적과 비목표

### 1.1 목적

- DAG 파일에는 schedule, params, tags와 operation 간 최상위 순서가 드러나게 한다.
- 업무별 Airflow task와 dependency를 feature-first flow 모듈로 분리한다.
- 동일한 page lifecycle의 topology와 핵심 실행 계약을 한 parse-time 조립 함수에서
  관리한다.
- 나라장터 호출, Backend 전달, 응답 검증을 DAG closure 밖의 runtime 함수로 옮긴다.
- Airflow graph, Task ID, XCom, pool, retry, trigger rule, branch와 operation 완료
  순서를 보존한다.
- DAG parse마다 입력 데이터와 무관하게 결정적인 동일 graph를 생성한다.

### 1.2 비목표

- Backend API, DB schema, ingest 또는 readiness 계약 변경
- 나라장터 수집 기능이나 operation 추가
- YAML 기반 DAG factory 또는 operation registry 도입
- 플래그 중심의 범용 workflow 템플릿 도입
- branch, readiness, complete, snapshot, target repair, failure finalization 공통화
- backfill, 면허제한 target repair, 기초금액 DAG 구조 변경
- MAT-63 첨부파일 처리 변경
- 기존 source payload, request key 또는 저장 경계 변경

## 2. 현재 책임과 문제

`dags/nara_bid_notice_enrichment_sync.py`는 현재 다음 책임을 함께 가진다.

```text
DAG metadata와 params
-> collection window와 Collection Run 생성
-> 공고 목록 6개 query page 수집
-> 면허제한 page 수집
-> 참가가능지역 page 수집
-> 구매품목 snapshot/window/unresolved/finalization
-> Backend readiness와 operation complete
-> 전체 dependency 조립
```

공고 query, 면허제한, 참가가능지역, 구매품목 window에는 다음 구조가 반복된다.

```text
first page plan
-> first page 수집 및 같은 Task에서 Backend 전달
-> {pageNo, totalCount}
-> remaining page plan 목록
-> remaining page mapped Task
-> delivered join
```

현재는 operation별 task 정의와 dependency가 DAG 본문에 반복되어 다음 값이 서로
어긋날 가능성이 있다.

- first/remaining page의 pool과 retry
- source payload의 XCom 유출 방지
- zero-length mapping을 정상 처리하는 join trigger rule
- 첫 page와 remaining page 사이의 dependency
- page 전달 이후 readiness와 complete의 순서

구매품목 runtime 일부만 `purchase_item_automatic.py`로 분리되어 있어 다른
operation과 책임 배치도 비대칭이다.

## 3. 목표 파일 구조와 책임

```text
dags/
  nara_bid_notice_enrichment_sync.py

plugins/mate_pipelines/bid_notice_enrichment/
  __init__.py
  page_lifecycle.py
  source_payload_runtime.py
  bid_notice_runtime.py
  license_limit_runtime.py
  participation_region_runtime.py
  collection_run_flow.py
  bid_notice_flow.py
  license_limit_flow.py
  participation_region_flow.py
  purchase_item_flow.py

plugins/mate_pipelines/nara/
  bid_notice_collection.py
  license_limit_collection.py
  participation_region_collection.py
  client.py
  payloads.py
  license_limit_payloads.py
  participation_region_payloads.py
  purchase_item_payloads.py
  window.py
```

### 3.1 DAG 파일

`nara_bid_notice_enrichment_sync.py`는 다음만 소유한다.

- DAG ID, description, schedule, start date, catchup, params, tags
- operation 목록과 DAG default args
- collection run flow 호출
- 공고 목록 완료 후 면허제한·참가가능지역·구매품목을 병렬 연결하는 최상위 graph

### 3.2 Feature-first flow 패키지

`plugins/mate_pipelines/bid_notice_enrichment`는 통합 공고 보강 DAG의 Airflow
workflow 조립을 소유한다.

- `page_lifecycle.py`: 동일한 page topology의 parse-time 조립과 작은 공통 runtime
  primitive
- `source_payload_runtime.py`: 공통 Backend source payload 전달과 안전한 로그 context
- `*_runtime.py`: operation별 환경 설정, 나라장터·Backend 실행, 로그와 오류 변환
- `collection_run_flow.py`: window, Collection Run 생성, 공통 operation readiness task
- `bid_notice_flow.py`: 업무유형 3개와 등록·변경 query, business/all-pages join
- `license_limit_flow.py`: 공고 0건 branch, page flow, readiness, complete
- `participation_region_flow.py`: 공고 0건 branch, page flow, readiness, complete
- `purchase_item_flow.py`: snapshot, 두 window flow, readiness, unresolved target,
  complete와 failure finalizer

Airflow workflow 조립 코드는 `mate_pipelines.nara` 아래에 두지 않는다.

### 3.3 나라장터 경계 패키지

`plugins/mate_pipelines/nara`는 기존 책임을 유지한다.

- 나라장터 client 호출
- request metadata와 request key 생성
- source payload envelope 생성
- 나라장터 응답 구조와 `totalCount` 해석
- window와 remaining page plan의 도메인 검증

feature package의 operation별 `*_runtime.py`는 나라장터 호출 설정, Backend 전달,
로그 context와 기존 오류 변환을 소유한다. 공통 Backend 전달과 로그 helper는
`source_payload_runtime.py`를 재사용한다. `mate_pipelines.nara`는 Airflow와 독립인
저수준 client/payload 경계로 유지하며 기존 payload helper의 응답 해석은 이동하지
않는다.

### 3.4 Import 방향

허용하는 import 방향은 다음과 같다.

```text
DAG
-> mate_pipelines.bid_notice_enrichment.*_flow
-> mate_pipelines.nara / mate_pipelines.backend / runtime helpers
```

`nara`, `backend`, `runtime helper`는 `bid_notice_enrichment` flow를 import하지 않는다.
operation runtime도 Airflow flow를 import하지 않는다. 이 단방향 규칙으로 역방향
import와 순환 의존을 막는다.

## 4. 공통 Page Lifecycle 계약

### 4.1 공통 runtime primitive

공통 runtime은 한 page 안에서 다음 순서만 보장한다.

```text
collect source payload
-> payloadJson object 검증
-> Backend source payload 전달
-> totalCount 검증
-> {pageNo, totalCount} 반환
```

Backend 전달은 `totalCount` 검증보다 먼저 수행한다. 잘못된 나라장터 응답도 증거
원문을 Backend에 보존한 뒤 task를 실패시키는 현재 계약을 유지하기 위해서다.

입력은 collection plan과 operation별 callable이다. endpoint, operation 이름,
branch, readiness, complete 또는 feature flag는 공통 helper가 알지 못한다.

### 4.2 Parse-time 조립 함수

`page_lifecycle.py`는 개념적으로 다음 입력을 받는다.

```python
wire_paginated_pages(
    *,
    first_plan,
    sync_first_page,
    build_remaining_plans,
    sync_remaining_page,
    delivered,
) -> PaginatedPageNodes
```

- `first_plan`: 호출자가 만든 업무별 first plan XComArg
- `sync_first_page`: 호출자가 정의한 first page task factory
- `build_remaining_plans`: 호출자가 정의한 remaining plan task factory
- `sync_remaining_page`: 호출자가 정의한 mapped page task factory
- `delivered`: 호출자가 정의한 join task factory

조립 함수는 호출 시점에 다음 node를 실제 생성한다.

```text
first_plan
-> sync_first_page(first_plan)
-> build_remaining_plans(first_plan, first_result)
-> sync_remaining_page.expand(collection_plan=remaining_plans)

first_result ---------> delivered()
remaining_syncs ------> delivered()
```

출력은 `first_result`, `remaining_plans`, `remaining_syncs`, `delivered` node handle을
담은 최소 결과 객체다. 구매품목 failure finalizer처럼 생성된 node 전체를 추가로
연결해야 하는 호출자가 이를 사용한다.

구현은 Airflow public API로 생성된 객체의 호출, `.expand()`, dependency 연산만
사용한다. Airflow 내부/private TaskDecorator 타입을 import하지 않는다. 타입이
필요하면 호출 가능성과 `.expand()`에 필요한 최소 Protocol 또는 duck typing만
사용한다.

### 4.3 결정적 graph

모든 task/group 생성은 DAG parse-time의 고정된 Python 구성으로 실행한다.
runtime XCom 값, 공고 건수, API 응답으로 task graph 자체를 생성하거나 제거하지
않는다. 실행 시점의 조건은 기존 Airflow branch task와 dynamic task mapping만
사용한다.

## 5. 업무별 적용과 제외 근거

### 5.1 공고 query 6개

공사·물품·용역 각각의 등록·변경 query는 같은 first/remaining/delivered lifecycle을
사용하므로 적용한다. source URL, operation과 `inqryDiv`는 공고 flow/runtime에
남긴다. 기존 business TaskGroup과 query Task ID는 유지한다.

### 5.2 면허제한

window 첫 page의 `totalCount`로 remaining page를 계산하므로 적용한다. 공고가 0건일
때의 branch/skip, Backend readiness와 operation complete는 lifecycle 밖의
`license_limit_flow.py`가 소유한다.

UI에서는 면허제한 operation을 TaskGroup으로 묶되 `prefix_group_id=False`를 사용해
기존 Task ID를 유지한다.

### 5.3 참가가능지역

면허제한과 동일한 page lifecycle이므로 적용한다. payload parser, endpoint, 오류
변환은 참가가능지역 runtime에 남긴다. branch/skip/readiness/complete는
`participation_region_flow.py`가 소유한다.

UI TaskGroup은 `prefix_group_id=False`로 생성한다.

### 5.4 구매품목 window 2개

물품·용역 window는 first page, remaining plan, mapped page, delivered join이 같으므로
적용한다. 기존 업무별 0건 branch는 호출자가 first plan과 skip path를 선택하고,
선택된 skip node를 lifecycle이 반환한 delivered join에 추가 연결한다.

다음 구매품목 전용 lifecycle은 공통 helper 밖에 유지한다.

- target snapshot 생성
- window processing readiness
- unresolved target fetch
- unresolved 공고별 직접 조회와 최종 외부 실패 보고
- final readiness
- operation complete와 terminal status 확인
- `all_done` failure finalizer와 operation failure 보고

구매품목 unresolved 직접 조회는 target별 보완과 실패 보고가 결합된 별도
수명주기이므로 공통 pagination helper에 넣지 않는다.

## 6. Task별 입력·출력과 저장 경계

```text
build_collection_window
  output: queryWindow, collectionRunKey, operation별 numOfRows

create_collection_run
  input: collection window
  output: collectionRunId가 포함된 collection context
  storage: Backend Collection Run API

sync_first_*_page
  input: 작은 collection plan
  output: {pageNo, totalCount}
  storage: Backend source payload ingest API

build_remaining_*_page_plans
  input: first plan + {pageNo, totalCount}
  output: 작은 mapped plan 목록

sync_remaining_*_page
  input: mapped collection plan
  output: 없음
  storage: Backend source payload ingest API

wait_for_*_readiness
  input: collection context와 operation별 추가 context
  output: 완료 여부만 사용
  storage: 없음

complete_*_operation
  input: collection context
  output: 기존 Backend complete 응답
  storage: Backend operation complete API
```

나라장터 원문 `payloadJson`은 page task의 실행 메모리에만 두고 같은 task에서
Backend로 전달한다. Airflow metadata DB에는 저장하지 않는다. Backend가 원문 보존,
비동기 처리와 application schema 쓰기를 계속 소유한다.

## 7. Backend 내부 API 계약

기존 계약을 변경하지 않는다.

- Collection Run 생성 API
- operation별 source payload ingest API
- 공통 및 구매품목 readiness API
- operation complete API
- 구매품목 target snapshot/unresolved/failure API
- 인증 token과 timeout 처리
- deterministic request key와 Backend 멱등 처리

MAT-79는 API path, request/response body, operation enum과 DB를 변경하지 않는다.

## 8. Airflow Graph와 Task ID 보존

- DAG ID: `nara_bid_notice_enrichment_sync`
- schedule: `*/30 * * * *`
- catchup: `False`
- 기존 params, tags, start date와 operation 목록 유지
- 공고 business TaskGroup ID와 그 아래 모든 prefixed Task ID 유지
- 구매품목 goods/service TaskGroup ID와 prefixed Task ID 유지
- 면허제한·참가가능지역 TaskGroup은 `prefix_group_id=False` 적용
- 기존 전역 Task ID 전체 유지
- branch task가 반환하는 기존 Task ID 문자열 유지
- 공고 목록 complete 후 면허제한·참가가능지역·구매품목 병렬 시작 유지
- 보강 operation 사이에 새 dependency를 추가하지 않음

새 helper나 flow 모듈은 task 이름을 자동 생성하지 않는다. 업무별 flow가 기존
Task ID를 명시한다.

## 9. XCom 계약

- source payload와 `payloadJson`은 XCom으로 전달하지 않는다.
- first page task는 `{pageNo, totalCount}`만 반환한다.
- remaining plan task는 작은 collection plan 목록만 반환한다.
- remaining page task는 `do_xcom_push=False`를 유지한다.
- delivered join은 `do_xcom_push=False`와 `None` 반환을 유지한다.
- readiness sensor는 Backend 전체 payload를 XCom에 남기지 않는다.
- 구매품목 snapshot, unresolved target과 complete 결과의 현재 XCom shape를 유지한다.

## 10. Pool, Retry와 Trigger Rule

- 모든 나라장터 HTTP task는 `nara_api` pool을 유지한다.
- 공고, 면허제한, 참가가능지역 first/remaining page task는 기존 공통 HTTP retry
  설정을 유지한다.
- 구매품목 window task의 priority weight와 execution timeout을 유지한다.
- 구매품목 unresolved direct task의 별도 priority를 유지한다.
- page delivered join은 `none_failed_min_one_success`를 유지한다.
- 공고 business/all-pages join은 `all_success`를 유지한다.
- 공고 readiness는 `all_success`를 유지한다.
- 면허제한·참가가능지역 readiness는 기존 `none_failed_min_one_success`를 유지한다.
- 구매품목 window/final readiness의 현재 trigger rule을 유지한다.
- 구매품목 finalization branch는 `all_done`을 유지한다.
- 구매품목 terminal assertion은 `retries=0`을 유지한다.

공통 lifecycle은 operator 설정을 추론하거나 덮어쓰지 않는다. 호출자가 만든
업무별 task의 설정을 그대로 사용한다.

## 11. Branching, Backfill과 장애 복구

면허제한과 참가가능지역은 공고 목록 complete 결과가 0건이면 외부 API 호출을
skip하고 기존 join으로 합류한다. 구매품목은 snapshot의 업무별 target count가
0이면 해당 window를 skip한다.

branch는 task graph를 parse-time에 바꾸지 않는다. 모든 branch 대상은 항상 같은
graph에 존재하고 실행 시 TaskInstance 상태만 선택된다.

수동 window params와 `collection_mode`를 사용하는 현재 backfill 동작을 유지한다.
동일 collection run key와 page request key를 재사용하므로 task 재시도, clear와
재실행 시 Backend 멱등 계약도 유지된다.

부분 page 실패는 delivered join을 통과하지 못하며 readiness와 complete로 진행하지
않는다. 구매품목 전용 실패 finalizer는 기존 task state 검사와 Backend failure 보고를
유지한다.

## 12. 설정과 비밀값

기존 환경 변수와 기본값을 유지한다.

- `NARA_SERVICE_KEY`
- operation별 나라장터 URL, numOfRows, timeout
- `MATE_BACKEND_BASE_URL`
- `MATE_BACKEND_INGESTION_TOKEN`
- `MATE_BACKEND_HTTP_TIMEOUT_SECONDS`
- Airflow `nara_api` pool

DAG import 시 secret을 읽거나 network/DB call을 수행하지 않는다. runtime task 안에서만
환경 설정을 읽고 외부 호출을 실행한다. 로그에는 service key, token과 raw payload를
남기지 않는다.

## 13. 구현 Slice

### Slice 1: `license-participation-runtime-and-page-lifecycle`

- `bid_notice_enrichment/page_lifecycle.py` 도입
- 면허제한·참가가능지역 page runtime을 DAG closure 밖으로 이동
- 두 operation의 first/remaining/mapped/delivered를 공통 parse-time lifecycle로 조립
- `prefix_group_id=False` TaskGroup으로 UI 그룹화
- branch, readiness, complete는 operation별 flow에 유지

이 Slice가 끝나면 전체 DAG는 import와 실행이 가능하며 면허제한·참가가능지역
operation을 독립적으로 검증할 수 있다.

### Slice 2: `bid-notice-flow`

- 공고 3개 business x 2개 query를 feature flow로 이동
- 6개 query를 공통 page lifecycle로 조립
- 기존 business group, query join과 all-pages join 유지
- BID_NOTICE_LIST readiness와 complete 순서 유지

이 Slice가 끝나면 공고 목록 operation 전체가 독립적으로 실행 가능하다.

### Slice 3: `purchase-item-flow`

- 물품·용역 window page만 공통 lifecycle로 조립
- snapshot, 업무별 branch, window readiness, unresolved 보완, final readiness,
  complete와 failure finalizer를 구매품목 전용 flow 모듈로 이동
- 기존 `purchase_item_automatic.py`의 자동·수동 공용 runtime 책임 유지

이 Slice가 끝나면 구매품목 operation 전체와 수동 구매품목 DAG가 모두 실행 가능한
상태여야 한다.

### Slice 4: `collection-run-and-dag-composition`

- collection window/run과 공통 readiness task를 feature flow로 이동
- DAG 파일을 metadata와 최상위 operation 조립 중심으로 축소
- import 방향과 순환 의존 부재를 최종 확인
- operation 간 기존 병렬/선후 graph 유지

각 Slice는 다음 Slice 없이 compile, DagBag import와 해당 시점의 전체 DAG 기본
검증이 가능한 배포 단위로 끝낸다.

## 14. 구현 기본 검증

테스트 시나리오를 설계에서 선결하지 않는다. 구현과 test workflow가 실제 diff를
기준으로 범위를 정한다.

구현 단계의 기본 검증 기준은 다음 동작 계약이다.

- Python compile 성공
- DagBag import error 없음
- DAG ID, schedule, params, tags 유지
- 기존 Task ID 집합과 핵심 upstream/downstream graph 유지
- source payload 비-XCom, first/remaining/join XCom 계약 유지
- `nara_api` pool, retry, priority와 execution timeout 유지
- trigger rule과 branch target 유지
- readiness 이후에만 complete가 실행되는 순서 유지
- DAG parse 반복 시 동일한 결정적 graph 생성
- import 방향이 DAG -> feature flow -> nara/backend/runtime helper인지 확인
- workflow 기본 validation 통과

## 15. 로컬 실행

기존 로컬 실행 방법을 변경하지 않는다.

```bash
python3 -m compileall dags plugins/mate_pipelines
docker compose --env-file .env up -d
docker compose --env-file .env exec airflow-scheduler airflow dags list-import-errors
```

실제 테스트 명령과 범위는 각 Slice 구현 diff를 기준으로 implement/test workflow에서
확정한다.

## 16. 운영 전환 고려사항

- DAG 배포 전후 serialized graph의 Task ID와 dependency를 비교한다.
- TaskGroup 추가가 UI 표현만 바꾸고 task identity를 바꾸지 않는지 확인한다.
- 기존 진행 중 DAG run과 task clear가 같은 Task ID를 계속 참조할 수 있어야 한다.
- pool slot 수, retries와 timeout 변경 없이 구조만 전환한다.
- Backend 배포나 schema migration은 필요하지 않다.
- Slice별 배포 시 매 단계 전체 DAG가 유효하므로 중간 상태를 별도 feature flag로
  숨기지 않는다.

## 17. 과도한 일반화 방지 기준

공통 lifecycle에 들어오는 흐름은 정확히 다음 조건을 모두 만족해야 한다.

- first page 결과로 remaining page plan을 만든다.
- remaining page는 dynamic task mapping으로 실행한다.
- first와 remaining 성공 경로가 하나의 delivered join으로 합류한다.
- source payload는 같은 page task에서 Backend까지 전달한다.
- first page는 작은 pagination 제어값만 반환하고 remaining page는 XCom을 만들지 않는다.

다음 중 하나라도 필요하면 공통 lifecycle에 넣지 않는다.

- operation/endpoint별 조건문
- optional feature flag
- branch/readiness/complete 처리
- snapshot 또는 target repair 처리
- failure finalization 처리
- runtime 데이터에 따른 task graph 생성

새 업무를 수용하기 위해 `page_lifecycle.py`에 업무 이름이나 예외 분기를 추가해야
한다면 별도 flow로 유지한다.

## 18. Wiki Update Check

MAT-79는 ADR-0005의 window collection run과 ADR-0006의 Backend 비동기 Source
Payload 처리 계약을 변경하지 않는다. Backend 경계나 장기 도메인 의미도 바뀌지
않는다.

이번 결정은 한 DAG의 내부 구조와 재사용 한계를 명확히 하는 리팩토링 계획이므로
현재는 새 ADR 또는 domain 문서가 필요하지 않다. 구현 중 여러 DAG에 적용할 새로운
Airflow 아키텍처 규칙이 발견될 때만 `mate-docs`의 architecture/decision 승격을
다시 검토한다.

## 19. 변경 보호

현재 사용자가 수정한 다음 파일은 MAT-79 구현 범위가 아니며 보존한다.

- `.agents/bin/workflow`
- `.agents/workflows/implement.md`

명시적 요청 없이 reset, checkout, revert 또는 덮어쓰지 않는다.
