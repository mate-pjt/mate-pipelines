# MAT-80 기초금액 DAG 3종 구조 리팩토링

```yaml
active_track: MAT-80-base-amount-dag-refactor
linear_issue: MAT-80
repository: mate-pipelines
workflow: design
status: approved
readiness: ready
approved_scope:
  - base-amount-window-dag
  - base-amount-recheck-dag
  - base-amount-manual-dag
```

## 0. 승인된 결정

기초금액 Window, Recheck, Manual DAG의 기존 실행 동작과 서로 다른 topology를
그대로 유지하면서, 세 거대 DAG 파일에 섞여 있는 다음 책임을 feature-first
패키지로 재배치한다.

```text
DAG metadata와 최상위 graph 조립
Airflow task/task group/sensor/branch 정의
외부 API 호출과 환경 설정 조회
구조화 로그 context와 오류 변환
```

세 DAG를 설정값과 플래그로 구동하는 하나의 범용 DAG factory로 합치지 않는다.
하나의 `base_amount` 기능 패키지 안에 Window, Recheck, Manual flow와 runtime을
각각 명시적으로 두고, 실제 변경 이유와 실행 수명주기가 같은 작은 요소만 공유한다.

사용자는 세부 구조 판단과 진행을 설계 에이전트에게 위임했다. 기존 동작 변경이
필요한 충돌은 현재 코드에서 발견되지 않았으므로, 이 계획은 동작 보존형 구조
리팩토링으로 확정한다.

## 1. 목적과 비목표

### 1.1 목적

- `dags/*.py`에는 DAG ID, schedule, params, tags, default args와 최상위 flow 호출만
  남긴다.
- 각 실행 방식의 Airflow task, task group, sensor, branch와 dependency는
  `base_amount/*_flow.py`가 소유한다.
- 외부 호출, runtime 환경 설정, 구조화 로그와 외부 오류 변환은
  `base_amount/*_runtime.py`가 소유한다.
- 나라장터·Backend 저수준 client와 payload 계약은 Airflow orchestration과 독립된
  현재 패키지에 유지한다.
- 기존 Task ID, graph, XCom shape, schedule, retry, pool, priority, trigger rule,
  sensor와 failure finalizer 계약을 보존한다.
- 각 구현 단계가 다음 단계 없이도 import되고 실행 가능한 상태로 끝나게 한다.
- DAG parse 시 network, DB, 파일 다운로드, secret 조회와 입력 의존 graph 생성을
  하지 않는다.

### 1.2 비목표

- Backend API, DB schema, request/response body와 상태 전이 변경
- 나라장터 endpoint, 조회 조건, pagination 또는 대상 선정 정책 변경
- 수집 주기, retry 횟수, backoff, pool slot과 priority 변경
- 새로운 공통 Job, operation 또는 실패 복구 정책 추가
- 세 DAG를 YAML, registry, feature flag 기반 단일 템플릿으로 통합
- MAT-79의 `bid_notice_enrichment` 구조를 그대로 복제
- Backfill DAG 리팩토링
- 신규 기능 또는 성능 정책 추가
- 테스트 workflow가 독립적으로 판단해야 할 구체 테스트 시나리오 선결

## 2. 현재 코드와 실행 Topology

현재 세 DAG 파일은 총 1,877줄이다.

```text
nara_bid_notice_base_amount_window_sync.py   679줄
nara_bid_notice_base_amount_recheck.py       638줄
nara_bid_notice_base_amount_manual.py        560줄
```

각 파일이 DAG metadata, task 정의, Backend·나라장터 호출, 환경 변수 조회, 로그
context, 오류 분류와 dependency를 함께 소유한다. 저수준 API 계약은 이미
`mate_pipelines.backend.base_amount_client`와
`mate_pipelines.nara.base_amount_payloads`로 분리되어 있으므로 새로 복제하지 않는다.

### 2.1 Window DAG

현재 topology는 다음과 같다.

```text
build_collection_window
-> create_collection_run
-> build_first_base_amount_page_plan
-> sync_first_base_amount_page
-> build_remaining_base_amount_page_plans
-> sync_remaining_base_amount_page.expand(...)

sync_first_base_amount_page -------------------+
sync_remaining_base_amount_page.expand(...) ---+
                                                v
                              wait_for_base_amount_readiness
                                                |
                                                v
                              complete_base_amount_operation

모든 필수 실행 node
-> choose_base_amount_finalization_path(all_done)
   -> skip_base_amount_failure
   -> fail_base_amount_operation
```

보존할 의미는 다음과 같다.

- 5분 schedule과 수동 window parameter를 모두 지원한다.
- 먼저 Collection Run을 만들고 첫 page 결과로 remaining page plan을 계산한다.
- first page는 `{pageNo, totalCount}`만 반환한다.
- remaining page는 dynamic task mapping이며 XCom을 만들지 않는다.
- 원문은 page task 실행 메모리에서 Backend로 전달한 뒤 `totalCount`를 검증한다.
- zero-length mapped task는 정상 성공 경로로 취급한다.
- readiness가 성공한 뒤에만 complete를 호출한다.
- 필수 실행 task 실패는 `all_done` finalization branch가 Backend operation failure로
  확정한다.

### 2.2 Recheck DAG

현재 topology는 다음과 같다.

```text
build_recheck_window
-> create_recheck_run
-> sync_recheck_target.expand(...)
-> wait_for_recheck_readiness(all_done, reschedule)
-> complete_recheck_operation
-> assert_recheck_complete_status

모든 실행 node
-> choose_recheck_finalization_path(all_done)
   -> skip_recheck_failure
   -> fail_recheck_operation
```

보존할 의미는 다음과 같다.

- Backend가 snapshot 대상 0~100건과 Collection Run을 확정한다.
- 대상이 0건이면 mapped task, Backend readiness와 complete 외부 호출을 실질적으로
  건너뛰고 `EMPTY` 결과로 정상 종료한다.
- 대상별 나라장터 최종 실패는 mapped task 자체를 즉시 실패시키지 않고 Backend에
  대상 실패 결과로 기록한다.
- readiness는 source payload Job뿐 아니라 `targetSummary`의 선택·수신·외부 실패·누락
  건수를 함께 검증한다.
- mapped task state가 아니라 Backend target summary와 readiness/complete task가
  operation 최종 상태의 권위다.
- complete 응답의 `COMPLETED`, `PARTIALLY_FAILED`, `FAILED`, `EMPTY` 의미를 현재처럼
  구분한다.
- generic failure finalizer는 readiness 또는 complete가 정상 종결하지 못한 Run만
  Backend operation failure로 확정한다.

### 2.3 Manual DAG

현재 topology는 다음과 같다.

```text
resolve_manual_request_ids
-> process_manual_request.expand(request_id=...)

process_manual_request TaskGroup 내부:
claim
-> collect_and_post_source
-> report_nara_failure_if_needed
-> wait_for_readiness(reschedule)
-> complete_operation
-> assert_final_outcome
```

보존할 의미는 다음과 같다.

- `dag_run.conf.manualRequestId`가 있으면 해당 요청을 우선하고, 없으면 Backend의
  pending 요청을 최대 50건 조회한다.
- 각 요청은 mapped TaskGroup으로 독립 실행한다.
- Backend claim과 processing token이 요청 처리 소유권을 결정한다.
- claim 실패는 나라장터를 호출하지 않고 정상 no-op 경로로 끝난다.
- 나라장터 최종 실패는 같은 token으로 Backend에 보고한 뒤 최종 assertion에서 해당
  mapped 요청을 실패로 표시한다.
- source payload를 접수한 요청만 Backend readiness를 기다리고 operation complete를
  호출한다.
- Manual에는 Window/Recheck와 같은 DAG 전체 generic failure finalizer가 없다. 요청별
  claim/token과 Backend 상태가 복구·중복 방지의 권위이므로 새 finalizer를 추가하지
  않는다.

## 3. 목표 패키지와 파일 책임

```text
dags/
  nara_bid_notice_base_amount_window_sync.py
  nara_bid_notice_base_amount_recheck.py
  nara_bid_notice_base_amount_manual.py

plugins/mate_pipelines/base_amount/
  __init__.py
  shared_runtime.py
  window_flow.py
  window_runtime.py
  recheck_flow.py
  recheck_runtime.py
  manual_flow.py
  manual_runtime.py

plugins/mate_pipelines/backend/
  base_amount_client.py
  client.py

plugins/mate_pipelines/nara/
  base_amount_payloads.py
  airflow_config.py
  client.py
```

### 3.1 세 DAG 파일

각 DAG 파일은 다음만 소유한다.

- DAG ID, description, start date, schedule와 catchup
- `max_active_runs`, `default_args`, params와 tags
- 대응하는 `build_*_flow()` 호출

DAG 파일은 task 함수 본문, 외부 API 호출, 환경 변수 조회, 로그 context 생성과
실패 분류를 소유하지 않는다.

### 3.2 Flow 모듈

`window_flow.py`, `recheck_flow.py`, `manual_flow.py`는 Airflow orchestration을
소유한다.

- `@task`, `@task.sensor`, `@task.branch`, `@task_group` 정의
- 기존 Task ID의 명시적 부여
- task 입력과 작은 XCom 결과 연결
- dynamic task mapping
- trigger rule과 sensor mode 설정
- dependency와 failure finalization graph 조립
- `get_current_context()`를 이용한 Airflow context 해석
- TaskInstance state와 XCom을 사용하는 finalization 판단

flow는 저수준 HTTP request 형식이나 응답 parsing을 직접 구현하지 않고 runtime
함수를 호출한다.

### 3.3 Runtime 모듈

각 `*_runtime.py`는 해당 실행 방식의 외부 경계를 소유한다.

- runtime 환경 변수와 timeout 해석
- 나라장터 client/payload helper 호출
- Backend client 호출
- `execute_remote_call`과 final failure outcome 연결
- 구조화 로그 event/message/context 구성
- 외부 응답을 flow가 판단할 작은 결과로 변환
- 현재 `AirflowFailException` 변환 위치와 메시지 의미 보존

runtime 모듈에는 Airflow task decorator, TaskGroup 생성과 dependency 연산을 두지
않는다. 함수 호출 전까지 environment나 secret을 읽지 않는다.

### 3.4 Shared runtime

`shared_runtime.py`에는 세 흐름 중 실제로 같은 책임만 둔다.

- Backend base URL과 Collection Run operation URL 조립
- 양의 runtime integer 설정 검증
- 공통 Backend 상태 로그 context
- 공통 나라장터 수집 건수 로그 context
- Window/Manual이 공유하는 source Job readiness 로그 context

Recheck readiness는 `targetSummary`까지 해석하므로 전용 runtime에 둔다. 작은 코드
중복을 없애기 위해 서로 다른 상태 계약을 하나의 optional flag 함수로 합치지 않는다.

### 3.5 기존 저수준 모듈

다음 모듈의 책임과 public 함수는 유지한다.

- `backend/base_amount_client.py`: 기초금액 Backend API request/response 검증
- `backend/client.py`: 공통 Collection Run, readiness, ingest와 failure API
- `nara/base_amount_payloads.py`: request metadata, source payload envelope,
  `totalCount`, pagination과 수동/자동 원문 수집 계약
- `nara/airflow_config.py`: 나라장터 HTTP task의 pool/retry 설정
- `task_execution.py`: 외부 호출 retry 전달과 최종 실패 outcome
- `pipeline_logging.py`: 공통 event와 구조화 로그 형식

MAT-80에서는 이 모듈을 mode별로 다시 쪼개거나 API를 재설계하지 않는다. 필요한
변경은 새 runtime에서의 import와 기존 함수를 호출하기 위한 최소 정리로 제한한다.

## 4. Import와 Parse-time 경계

허용하는 의존 방향은 다음과 같다.

```text
dags/*.py
-> mate_pipelines.base_amount.*_flow
-> mate_pipelines.base_amount.*_runtime
-> mate_pipelines.nara / mate_pipelines.backend
-> mate_pipelines.task_execution / pipeline_logging / runtime_config
```

금지하는 방향은 다음과 같다.

- runtime이 flow 또는 DAG를 import
- `nara`와 `backend`가 `base_amount` flow/runtime을 import
- shared runtime이 mode별 flow/runtime을 import
- DAG 사이의 직접 import

DAG parse 시 허용되는 것은 상수 정의, 함수·decorator 정의와 고정 graph 조립뿐이다.
다음 작업은 task 실행 시점으로 유지한다.

- environment와 secret 조회
- 나라장터 또는 Backend HTTP 호출
- DAG Run params/conf와 logical date 해석
- Backend readiness와 TaskInstance 상태 조회
- source payload 생성과 응답 parsing

flow builder는 DAG context 안에서 한 번 호출되어 항상 같은 Task ID와 dependency를
생성한다. runtime XCom 값이나 API 응답 건수로 parse-time task graph를 생성하거나
제거하지 않는다.

## 5. 공유하는 것과 공유하지 않는 것

### 5.1 공유하는 것

다음 조건을 모두 만족하는 코드만 공유한다.

- 세 mode 중 둘 이상에서 입력과 출력 의미가 같다.
- 실패 의미와 로그 필드가 같다.
- 한 mode의 정책 변경이 다른 mode에도 동시에 적용되어야 한다.
- 공유 함수가 mode 이름이나 optional feature flag로 분기하지 않는다.

현재 코드에서는 URL 조립, runtime 양의 정수 설정, 공통 Backend 상태 로그,
수집 item count 로그와 source Job readiness 로그가 이 기준을 만족한다.

### 5.2 공유하지 않는 것

다음은 모양이 비슷해도 실행 수명주기가 달라 mode별로 유지한다.

- Window의 first/remaining page pagination
- Recheck의 snapshot 대상과 target summary
- Manual의 request claim과 processing token
- Recheck의 즉시 대상 실패 보고와 Manual의 단계별 실패 outcome
- Window/Recheck의 서로 다른 generic failure finalizer 판단
- Manual의 per-request terminal assertion
- 0건 처리 방식
- complete 응답 해석과 terminal status 판단

공통화를 위해 `mode`, `is_manual`, `require_target_summary`, `has_finalizer` 같은 플래그를
여러 개 받는 함수가 필요해지면 별도 mode runtime/flow로 되돌린다.

## 6. Airflow 계약 보존

### 6.1 DAG metadata

| DAG | schedule | max_active_runs | catchup |
|---|---|---:|---|
| `mate-base-amount-window` | `*/5 * * * *` | 1 | `False` |
| `mate-base-amount-recheck` | `2-59/5 * * * *` | 1 | `False` |
| `mate-base-amount-manual` | `4-59/5 * * * *` | 4 | `False` |

세 DAG의 start date, description, params, tags와 `owner=mate-pipelines`도 유지한다.

### 6.2 Task ID

Task ID는 새 모듈의 함수명으로 자동 결정하지 않고 decorator에 현재 값을 명시한다.

Window:

```text
build_collection_window
create_collection_run
build_first_base_amount_page_plan
sync_first_base_amount_page
build_remaining_base_amount_page_plans
sync_remaining_base_amount_page
wait_for_base_amount_readiness
complete_base_amount_operation
choose_base_amount_finalization_path
skip_base_amount_failure
fail_base_amount_operation
```

Recheck:

```text
build_recheck_window
create_recheck_run
sync_recheck_target
wait_for_recheck_readiness
complete_recheck_operation
assert_recheck_complete_status
choose_recheck_finalization_path
skip_recheck_failure
fail_recheck_operation
```

Manual:

```text
resolve_manual_request_ids
process_manual_request.claim
process_manual_request.collect_and_post_source
process_manual_request.report_nara_failure_if_needed
process_manual_request.wait_for_readiness
process_manual_request.complete_operation
process_manual_request.assert_final_outcome
```

Manual TaskGroup의 `group_id=process_manual_request`와 mapped TaskGroup identity도
유지한다. Branch가 반환하거나 finalizer가 조회·XCom pull하는 문자열도 바꾸지 않는다.

### 6.3 Retry, pool과 priority

- DAG default args의 `retries=1`을 유지한다.
- 나라장터 HTTP task는 `build_nara_http_task_kwargs()`의 현재 retry, exponential
  backoff, timeout과 `nara_api` pool을 그대로 사용한다.
- Window 나라장터 task priority weight `50` 유지
- Recheck 나라장터 task priority weight `10` 유지
- Manual 나라장터 task priority weight `100` 유지
- Recheck terminal assertion과 Manual final outcome assertion의 `retries=0` 유지
- 외부 호출 함수 내부에 새 반복문이나 `sleep()`을 추가하지 않는다.

### 6.4 Sensor와 trigger rule

- 모든 readiness sensor는 `mode=reschedule`, poke interval 60초, timeout 30분,
  `soft_fail=False`를 유지한다.
- Window readiness의 `none_failed_min_one_success` 유지
- Recheck readiness의 `all_done` 유지
- Manual readiness의 현재 기본 upstream 성공 계약 유지
- Window/Recheck finalization branch의 `all_done` 유지
- remaining mapped task 0건일 때의 현재 skip/success 의미 유지
- readiness 이전과 complete 이후의 dependency를 추가하거나 제거하지 않는다.

### 6.5 Failure finalizer

Window finalizer는 현재 필수 Task ID 집합과 mapped task state key 해석을 그대로
사용한다. Recheck finalizer는 Backend terminal 권위인 readiness와 complete task만
성공 여부 판단 대상으로 유지한다. Manual에는 generic finalizer를 추가하지 않는다.

failure 보고 API가 성공한 뒤 Airflow task를 실패시키는 현재 관측 계약도 유지한다.

## 7. XCom과 저장 경계

### 7.1 Window

- collection window/context와 first page plan의 현재 작은 dict shape 유지
- first page 결과는 `{pageNo, totalCount}` 유지
- remaining page plan 목록 유지
- remaining page task는 `do_xcom_push=False` 유지
- source payload와 원문 JSON을 XCom에 넣지 않음
- complete task는 `do_xcom_push=False` 유지

### 7.2 Recheck

- create task는 Collection Run ID가 포함된 target 목록 또는 빈 목록을 반환
- target mapped task는 `do_xcom_push=False` 유지
- complete task의 operation status 결과 shape 유지
- terminal assertion과 failure/skip task는 XCom을 만들지 않음

### 7.3 Manual

- resolve task는 request ID 목록 반환
- claim task는 Backend claim context와 processing token을 반환
- collect/report task는 현재 상태 문자열을 가진 작은 outcome dict 반환
- 원문 JSON은 XCom에 넣지 않고 같은 task 실행에서 Backend로 전달
- complete와 final assertion은 `do_xcom_push=False` 유지

Airflow metadata DB는 orchestration에 필요한 작은 제어 데이터만 보관한다. 원문,
Job 상태, snapshot과 domain 저장의 권위는 계속 Backend가 소유한다.

## 8. 파일 이동과 의존 방향

### 8.1 Window 이동

`nara_bid_notice_base_amount_window_sync.py`에서 다음을 이동한다.

- task와 dependency: `base_amount/window_flow.py`
- Backend/Nara 호출, 설정, 로그와 오류 변환: `base_amount/window_runtime.py`
- 실제 공통 helper: `base_amount/shared_runtime.py`

Window의 pagination helper와 source payload 계약은 기존
`nara/base_amount_payloads.py`에서 import한다. 새 flow/runtime에 복사하지 않는다.

### 8.2 Recheck 이동

`nara_bid_notice_base_amount_recheck.py`에서 다음을 이동한다.

- task, dynamic mapping, sensor, assertion, finalizer graph:
  `base_amount/recheck_flow.py`
- recheck Run 생성, 대상 수집/실패 보고, target-summary readiness, complete/failure:
  `base_amount/recheck_runtime.py`

snapshot 대상 선정과 response 검증은 기존 Backend client를 그대로 사용한다.

### 8.3 Manual 이동

`nara_bid_notice_base_amount_manual.py`에서 다음을 이동한다.

- request resolve, mapped TaskGroup과 내부 dependency:
  `base_amount/manual_flow.py`
- pending 조회, claim, 단건 수집/접수, 최종 나라장터 실패 보고, readiness/complete:
  `base_amount/manual_runtime.py`

claim token은 runtime 호출 인자로 명시적으로 전달하고, 모듈 전역 상태에 저장하지
않는다.

## 9. 구현 단계

### Slice 1: `base-amount-window-flow-runtime`

- `base_amount` 패키지와 검증된 최소 `shared_runtime.py` 도입
- Window 전용 flow/runtime 분리
- Window DAG 파일을 metadata와 `build_window_flow()` 호출 중심으로 축소
- Recheck와 Manual DAG는 기존 코드로 계속 동작

완료 시점에는 Window DAG와 나머지 두 기존 DAG가 모두 import되고 실행 가능해야
한다. 공통 helper는 이후 mode가 사용하기 전이라도 실제 Window 책임에 필요한
구현만 포함한다.

### Slice 2: `base-amount-recheck-flow-runtime`

- Recheck 전용 flow/runtime 분리
- snapshot, dynamic target, final remote failure outcome, target-summary readiness와
  generic finalizer를 그대로 이동
- Recheck DAG 파일을 metadata와 `build_recheck_flow()` 호출 중심으로 축소
- Slice 1의 shared helper 중 의미가 완전히 같은 부분만 재사용

완료 시점에는 Window와 Recheck가 새 구조로, Manual은 기존 구조로 모두 import되고
실행 가능해야 한다.

### Slice 3: `base-amount-manual-flow-runtime`

- Manual 전용 flow/runtime 분리
- mapped TaskGroup, claim/token, no-op, Nara failure report와 per-request assertion 유지
- Manual DAG 파일을 metadata와 `build_manual_flow()` 호출 중심으로 축소
- 세 mode 이동 후 실제 사용처가 둘 이상인 helper만 shared runtime에 남기고 이름과
  책임을 최종 정리

완료 시점에는 세 DAG가 모두 새 구조로 동작하며 기존 거대 DAG 안에 task/runtime
구현이 남지 않아야 한다.

각 Slice에서 모듈을 절반만 옮겨 다음 Slice가 없으면 import되지 않는 상태를 만들지
않는다. 저수준 client 계약 변경이 필요하다고 판명되면 구조 이동과 섞어 임의로
수정하지 않고 설계 충돌로 보고한다.

## 10. 구현 기본 검증 경계

설계 문서에서 test workflow의 테스트 목록이나 반례를 미리 정하지 않는다. 구현자는
각 Slice가 실행 가능한 구조인지 다음 기본 경계로 확인한다.

- Python source compile 성공
- Airflow 3.2.1 DagBag import error 없음
- 세 DAG의 ID, metadata와 parameter 계약 유지
- 기존 Task ID 집합 유지
- 기존 upstream/downstream graph signature 유지
- dynamic mapping과 mapped TaskGroup 구조 유지
- XCom 생성 여부와 작은 결과 shape 유지
- 나라장터 task의 pool, retry, backoff와 priority 유지
- sensor mode, interval, timeout과 trigger rule 유지
- branch target과 failure finalizer의 권위 task 유지
- parse 반복 시 동일한 결정적 graph 생성
- import 방향과 순환 의존 부재 확인
- 전체 기존 repository validation, style과 workflow check 통과
- `git diff --check` 통과

구현 중 기존 동작과 계획이 충돌하면 테스트 기대값을 구조 변경에 맞춰 임의로
바꾸지 않는다. 먼저 production 계약과 실제 graph를 대조하고 동작 변경이 필요한지
보고한다.

## 11. 설정, Backfill과 운영 계약

기존 환경 변수와 기본값을 유지한다.

- `NARA_SERVICE_KEY`
- `NARA_CONSTRUCTION_BASE_AMOUNT_URL`
- `NARA_BID_PRICE_CALCULATION_A_URL`
- `NARA_BASE_AMOUNT_NUM_OF_ROWS`
- `NARA_BASE_AMOUNT_TIMEOUT_SECONDS`
- `MATE_BACKEND_BASE_URL`
- `MATE_BACKEND_INGESTION_TOKEN`
- `MATE_BACKEND_HTTP_TIMEOUT_SECONDS`
- Airflow `nara_api` pool

Window의 수동 `window_start/window_end` BACKFILL 동작, Recheck의 5분 anchor와 Manual의
직접 request ID 실행도 유지한다. deterministic Collection Run key, request key와
Backend 멱등 계약은 변경하지 않는다.

진행 중인 DagRun, task clear와 운영 UI가 같은 DAG/Task ID를 계속 참조할 수 있어야
한다. 배포를 위해 Backend 또는 DB migration은 필요하지 않다.

## 12. Wiki Update Check

MAT-80은 Backend ownership, Collection Run, source payload, retry/backfill과 상태 전이
계약을 변경하지 않는다. 현재는 기존 기능의 내부 책임 배치만 바로잡는 리팩토링이므로
새 ADR이나 domain 문서는 필요하지 않다.

세 DAG 리팩토링 결과가 향후 다른 DAG에도 강제할 안정적인 저장소 규칙으로
확정되면, 구현·리뷰 후 `mate-docs` architecture 또는 lesson으로 승격할지 다시
판단한다. 단순 파일 이동 기록은 장기 문서에 남기지 않는다.

## 13. 변경 보호

현재 사용자가 수정한 다음 파일은 MAT-80 범위가 아니며 모든 Slice에서 보존한다.

- `.agents/bin/workflow`
- `.agents/workflows/implement.md`

명시적 요청 없이 reset, checkout, revert, format 또는 덮어쓰지 않는다. 커밋과 PR을
만들 때도 MAT-80 변경에 포함하지 않는다.
