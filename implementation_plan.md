# MAT-111 물품·용역 기초금액 수집 확장 구현 계획

status: approved
readiness: ready
active_track: MAT-111-base-amount-business-types
linear_issue: MAT-111
repository: mate-pipelines
parent_issue: MAT-109
workflow: design
phase: approved
baseline: origin/main@cc9768b
dependency: MAT-114 (Done, Backend PR #53 merged)

## 1. 목적과 사용자 승인 결정

기존 공사 기초금액 Pipeline을 물품·용역 공식 API까지 확장한다. 세 업무의 원문을 업무 유형과 source operation이 명확한 envelope로 MAT-114 Backend에 전달하고, 물품·용역의 분류별 기초금액 행을 손실 없이 보존한다.

사용자와 다음 운영 결정을 합의했다.

- Window는 공사·물품·용역을 독립 TaskGroup과 독립 Backend Collection Run으로 실행한다.
- 한 업무 TaskGroup 실패는 다른 두 그룹을 skip하지 않는다.
- 실패한 업무 Run만 `FAILED`, 성공한 업무 Run은 `COMPLETED`로 확정한다.
- 한 그룹이라도 실패하면 기존 Window·Manual 실패 가시성처럼 최종 Airflow DagRun은 `FAILED`다.
- 물품·용역 `BASE_AMOUNT`는 이번 작업의 핵심 범위이고, `A_VALUE`는 공식 명세와 실데이터에서 확인된 공사 경로만 유지한다.

## 2. 외부 Source 계약

공식 근거는 `docs/reference/nara/조달청_OpenAPI참고자료_나라장터_입찰공고정보서비스_1.2.docx`와 2026-08-20 직접 API 검증이다.

| businessType | BASE_AMOUNT operation | A_VALUE operation |
| --- | --- | --- |
| `CONSTRUCTION` | `getBidPblancListInfoCnstwkBsisAmount` | `getBidPblancListBidPrceCalclAInfo` |
| `GOODS` | `getBidPblancListInfoThngBsisAmount` | 현재 공식 데이터 계약에서 생성하지 않음 |
| `SERVICE` | `getBidPblancListInfoServcBsisAmount` | 현재 공식 데이터 계약에서 생성하지 않음 |

세 기초금액 operation의 조회 계약은 동일하다.

- Window: `inqryDiv=1`, `inqryBgnDt`, `inqryEndDt`, `pageNo`, `numOfRows`, `type=json`
- 단건: `inqryDiv=2`, `bidNtceNo`, `pageNo`, `numOfRows`, `type=json`
- operation별 공식 한도: 최대 30 TPS, 평균 응답 약 500ms
- 공사·물품·용역 응답의 `payload` 전체를 원문으로 취급한다.

업무 유형별 핵심 응답 계약은 다음과 같다.

- 물품은 `bidClsfcNo`가 분류 식별자이며 한 공고의 여러 분류 행을 모두 보존한다.
- 용역도 API가 반환한 모든 행과 `bidClsfcNo`를 그대로 보존한다.
- 공사는 기존처럼 주로 공고 범위 `bidClsfcNo=0`을 처리한다.
- Pipeline은 `bidClsfcNo`를 변형, 재번호화, 대표 행 선택 또는 축소하지 않는다.

A값은 기초금액 응답에 따라오는 필드 묶음이 아니라 별도 operation이다.

- 물품·용역 기초금액 명세에는 A값 여부·상세 필드가 없다.
- 공사 기초금액 명세에는 `bidPrceCalclAYn`과 공사비 기반 A 적용 필드가 있다.
- 공식 예시 공고 직접 호출 결과: 물품과 용역은 A값 `totalCount=0`, 공사는 `totalCount=1`이었다.
- 2026-08-13~20 A값 Window 1,323건 중 20건을 업무별 공고 API와 교차검증한 표본은 공사 20, 물품 0, 용역 0이었다.
- 공식 명세에 공사 전용이라는 단일 문장은 없으므로, 향후 조달청 계약이 바뀌면 별도 Backend·Pipeline capability로 재검토한다.

## 3. 책임과 Backend API 경계

### Airflow/Pipeline 책임

- 업무 유형을 엄격히 검증하고 공식 endpoint·operation 전략을 선택한다.
- 결정적 Window, pagination plan, retry, Pool, TaskGroup과 finalization을 오케스트레이션한다.
- 원문을 해석·정규화하지 않고 Backend ingestion API에 전달한다.
- Backend target/claim의 업무 유형과 target type 조합을 호출 전에 검증한다.
- 최종 나라장터 실패와 orchestration 실패를 기존 Backend failure 경계에 보고한다.

### Backend 책임

- 원문 Job·payload 멱등 접수와 업무 유형 일관성 검증
- 물품·용역 분류 행 정규화와 저장
- Recheck snapshot target 및 Manual claim 생성
- readiness 집계와 Collection Run operation 상태 전이
- 분류별 complete-snapshot 교체 정책과 도메인 조회

### 사용 API

- `POST /internal/v1/nara/collection-runs`
- `POST /internal/v1/nara/bid-notice-base-amounts/source-payloads`
- `POST /internal/v1/nara/base-amount-recheck-runs`
- `GET /internal/v1/nara/base-amount-collection-requests/pending`
- `POST /internal/v1/nara/base-amount-collection-requests/{requestId}/claim`
- `POST /internal/v1/nara/bid-notices/base-amount-collection-failures`
- 기존 Collection Run readiness·complete·failure endpoint

MAT-114 Backend 계약상 `BASE_AMOUNT`는 세 업무를 허용하고 `A_VALUE`는 `CONSTRUCTION`만 허용한다. Backend는 legacy source envelope의 null 업무 유형을 공사로 해석하지만, MAT-111이 새로 보내는 모든 요청은 non-null `businessType`을 명시한다.

## 4. Source envelope와 client 검증

모든 신규 source envelope은 기존 필드에 다음을 반드시 포함한다.

- `businessType`: `CONSTRUCTION`, `GOODS`, `SERVICE` 중 하나
- `sourceOperation`: `BASE_AMOUNT` 또는 `A_VALUE`

Window envelope은 다음 의미를 유지한다.

- `collectionOperation=BASE_AMOUNT`
- `requestScope=WINDOW`
- 양수 `pageNo`
- target·manual 필드는 없음

Recheck와 Manual 단건 envelope은 Backend가 준 canonical `requestKey`, Run·공고·target·fencing 정보를 변경하지 않는다. Client는 target/claim의 `businessType`을 필수 문자열로 검증하고 지원 enum 외 값이나 누락을 공사로 추정하지 않는다.

허용 조합은 다음과 같다.

- `BASE_AMOUNT + CONSTRUCTION|GOODS|SERVICE`
- `A_VALUE + CONSTRUCTION`

`A_VALUE + GOODS|SERVICE`가 Backend 응답에 나타나면 외부 호출 전에 non-retryable contract error로 실패한다. 자동·수동 최종 실패 보고에도 target/claim과 동일한 `businessType`을 포함한다.

## 5. Schedule과 Backfill

기존 DAG 이름, schedule과 동시성은 변경하지 않는다.

| DAG | schedule | max_active_runs |
| --- | --- | --- |
| `mate-base-amount-window` | `*/5 * * * *` | 1 |
| `mate-base-amount-recheck` | `2-59/5 * * * *` | 1 |
| `mate-base-amount-manual` | `4-59/5 * * * *` | 4 |

Window의 `window_minutes`, `overlap_minutes`, `window_start`, `window_end`, `num_of_rows` 의미도 유지한다. 하나의 `build_collection_window`가 결정적 Window를 한 번 만들고 세 업무 TaskGroup이 같은 기간을 소유한다. 수동 Window backfill도 업무 선택 selector를 새로 만들지 않고 세 업무를 함께 실행한다.

## 6. DAG와 Task 책임

### Window

`plugins/mate_pipelines/base_amount/window_flow.py`에서 orchestration만 소유한다.

```text
build_collection_window
 ├─ construction TaskGroup
 │   └─ create run → first page → remaining pages → readiness → complete → finalizer
 ├─ goods TaskGroup
 │   └─ create run → first page → remaining pages → readiness → complete → finalizer
 └─ service TaskGroup
     └─ create run → first page → remaining pages → readiness → complete → finalizer
```

- TaskGroup ID는 `construction`, `goods`, `service`로 고정한다.
- 각 그룹은 자체 Collection Run context, first-page control result, remaining-page mapping, sensor와 finalizer를 가진다.
- first page 결과에는 `pageNo`, `totalCount` 같은 작은 pagination control 값만 남긴다.
- remaining page task는 기존처럼 `do_xcom_push=False`다.
- 그룹 내부 finalization branch는 `all_done`으로 필수 task state를 확인한다.
- 그룹 Run 생성 뒤 필수 task가 실패하면 해당 Run의 failure endpoint를 한 번 호출한 후 task를 실패시킨다.
- 그룹 Run 생성 전 실패는 Backend Run 없이 Airflow 실패로 명확히 드러낸다.
- 그룹 사이 downstream dependency나 global success join을 두지 않아 한 그룹 실패가 형제 그룹을 skip하지 않게 한다.

### Recheck

기존 graph를 유지한다.

```text
build window → Backend immutable snapshot → mapped targets → readiness(all_done)
→ complete → terminal status assertion → operation finalizer
```

- 하나의 snapshot에 서로 다른 업무 유형 target이 섞일 수 있다.
- mapped target별 `businessType` 전략으로 BASE_AMOUNT endpoint를 선택한다.
- 최종 Nara 실패는 기존처럼 Backend target failure로 보고하고 다른 target을 계속 처리한다.
- Backend `PARTIALLY_FAILED`는 기존 성공 terminal status로 인정한다.
- readiness·complete 자체가 실패하면 operation Run을 `FAILED`로 확정한다.

### Manual

기존 mapped `process_manual_request` TaskGroup graph를 유지한다.

- claim의 `businessType`과 `targetType`으로 endpoint를 선택한다.
- 한 요청 실패가 다른 mapped 요청의 실행을 막지 않는다.
- Nara 최종 실패는 Backend에 보고한 뒤 해당 mapped request를 실패시켜 DagRun 실패 가시성을 유지한다.

## 7. 멱등성, Pagination과 실패 복구

### Collection Run key

기존 공사 Window key는 과거 Window 재처리 호환성을 위해 보존한다.

```text
CONSTRUCTION: NARA:BASE_AMOUNT:{collectionMode}:{inqryBgnDt}:{inqryEndDt}
GOODS:        NARA:BASE_AMOUNT:GOODS:{collectionMode}:{inqryBgnDt}:{inqryEndDt}
SERVICE:      NARA:BASE_AMOUNT:SERVICE:{collectionMode}:{inqryBgnDt}:{inqryEndDt}
```

공사 key를 일괄 변경하면 기존 requestKey가 새 Collection Run ID와 충돌하여 Backend consistency error가 날 수 있으므로 변경하지 않는다. 물품·용역은 업무 유형이 들어간 새 key로 독립 Run을 보장한다.

### Source requestKey

- Window는 실제 공식 operation name, 조회구분, 기간, page와 page size로 deterministic requestKey를 만든다.
- 세 업무의 operation name이 달라 같은 기간·page도 서로 다른 requestKey가 된다.
- Recheck·Manual은 Backend canonical requestKey를 그대로 사용한다.
- worker 재시작과 Airflow retry는 같은 Run·requestKey를 재사용하고 Backend duplicate 응답으로 수렴한다.

### Pagination과 빈 결과

- 업무별 first page의 검증된 `totalCount`로 해당 그룹의 page 2+ plan만 만든다.
- `totalCount=0` 또는 공식 no-data는 remaining mapping이 비어도 성공 경로로 완료한다.
- page size보다 단건 결과가 많으면 기존 Manual 안전 계약대로 실패하며 원문을 축소하지 않는다.

### Retry와 resource

- Nara HTTP task: `nara_api` Pool 유지
- retry: 2회, exponential backoff, delay 1분, 최대 2분 유지
- priority: Window 50, Recheck 10, Manual 100 유지
- readiness sensor: reschedule, 60초 poke, 30분 timeout 유지
- 세 신규 Window TaskGroup도 동일한 shared Pool을 사용하므로 공식 operation별 30 TPS보다 보수적이다.

## 8. Configuration, secret과 observability

공개 endpoint 설정을 추가한다.

- `NARA_GOODS_BASE_AMOUNT_URL`
- `NARA_SERVICE_BASE_AMOUNT_URL`

기존 설정을 유지한다.

- `NARA_CONSTRUCTION_BASE_AMOUNT_URL`
- `NARA_BID_PRICE_CALCULATION_A_URL`
- `NARA_BASE_AMOUNT_NUM_OF_ROWS`
- `NARA_BASE_AMOUNT_TIMEOUT_SECONDS`
- `NARA_SERVICE_KEY`
- Backend URL, timeout과 ingestion token

`.env.example`과 `docker-compose.yaml`에는 공개 URL과 설정 이름만 기록한다. ServiceKey, token과 실제 환경값은 로그·XCom·계획·테스트 fixture에 남기지 않는다.

관측 가능성은 다음으로 보장한다.

- TaskGroup ID와 typed Run key로 업무 유형을 식별한다.
- 기존 safe request key, collection run ID, pageNo, target type과 operation status 로그를 유지한다.
- payload 내용과 requestParams의 ServiceKey는 로그하지 않는다.
- Backend readiness count와 terminal state가 silent failure를 방지한다.
- 신규 alert infrastructure는 이번 범위에 추가하지 않는다.

## 9. PR slice와 coding steps

MAT-111은 하나의 `mate-pipelines` child PR로 유지한다. endpoint selector, envelope, Backend client와 세 실행 모드는 하나의 source contract를 함께 소비하므로 별도 coding child로 나누면 독립적으로 사용할 수 없다.

1. `plugins/mate_pipelines/nara/client.py`, `nara/base_amount_payloads.py`
   - 엄격한 업무 유형 전략과 공식 operation·endpoint 경계 추가
   - 공통 Window·단건 fetch와 request metadata 구성
   - 모든 envelope에 `businessType` 추가
   - raw payload와 `bidClsfcNo` 무변형 보존
2. `plugins/mate_pipelines/backend/base_amount_client.py`
   - Recheck target와 Manual claim의 `businessType` 검증·반환
   - automatic/manual failure request의 `businessType` 검증·전달
   - Backend response consistency 검증 확장
3. `plugins/mate_pipelines/base_amount/window_runtime.py`
   - 공유 Window에서 업무별 context·Run key·page plan 생성
   - 업무 유형 endpoint 전략으로 page 수집
   - 공사 legacy key와 물품·용역 typed key 보장
4. `plugins/mate_pipelines/base_amount/window_flow.py`
   - 공사·물품·용역 독립 TaskGroup 구성
   - 그룹별 readiness·complete·failure finalization과 형제 격리
5. `plugins/mate_pipelines/base_amount/recheck_runtime.py`, `manual_runtime.py`
   - Backend businessType을 source 수집과 failure report까지 전달
   - BASE_AMOUNT와 A_VALUE 허용 조합 검증
6. 기존 3개 DAG module
   - DAG ID·schedule·params·동시성을 유지하고 설명만 실제 범위와 일치시킨다.
7. `.env.example`, `docker-compose.yaml`
   - 물품·용역 기초금액 공개 endpoint 설정 추가
8. 관련 기존 tests·fixtures
   - source/client/runtime/DAG graph/config/Pool 회귀와 신규 업무 유형 계약 검증

## 10. 허용 범위와 Non-goals

### 허용 파일

- 기존 base amount DAG 3개
- `plugins/mate_pipelines/base_amount/**`
- `plugins/mate_pipelines/nara/base_amount_payloads.py`와 관련 `nara/client.py` 경계
- `plugins/mate_pipelines/backend/base_amount_client.py`
- `.env.example`, `docker-compose.yaml`
- 관련 기존 tests·fixtures
- `implementation_plan.md`

### Non-goals

- Backend DB, 정규화, 조회 API 변경
- 물품·용역 A값 지원
- Admin 화면
- 신규 DAG, schedule, business selector 또는 alert infrastructure
- 원문 내부 필드 해석·대표값 선택
- `mate-docs`를 MAT-111 Pipeline PR에 혼합

## 11. Risk checks

- 세 업무 page Job이 같은 Collection Run에 섞이지 않는다.
- 한 TaskGroup 실패가 다른 그룹을 skip하지 않는다.
- 물품 공고의 여러 `bidClsfcNo` 행이 모두 원문에 남는다.
- `A_VALUE + GOODS|SERVICE`가 공사 endpoint로 잘못 호출되지 않는다.
- 모든 신규 source·failure 요청에 검증된 `businessType`이 있다.
- raw payload가 Backend 접수 전에 XCom 또는 로그로 노출되지 않는다.
- 기존 공사 schedule, Window 의미, retry, Pool과 priority가 유지된다.
- retry·backfill이 같은 논리 Run·requestKey로 수렴한다.
- 그룹별 finalizer가 Backend operation을 정확히 한 번 terminal 상태로 확정한다.
- Backend contract rejection이 retryable Nara 오류로 오분류되지 않는다.

## 12. Pipeline conventions check

| 관점 | 설계 결과 | 근거와 구현 확인 지점 |
| --- | --- | --- |
| DAG import·책임 | PASS | DAG/flow는 선언과 dependency, runtime/client는 I/O·검증 소유 |
| 결정적 Window·task ID | PASS | 공유 Window와 고정 TaskGroup ID, 업무별 deterministic key |
| retry·idempotency | PASS | 기존 retry, legacy 공사 key, typed 신규 key, Backend duplicate 수렴 |
| pagination·empty | PASS | 업무별 first-page totalCount, zero-length mapping 성공 경로 |
| partial failure | PASS | Window 형제 그룹 격리, Recheck PARTIALLY_FAILED, Manual 형제 요청 계속 |
| Backend·data 경계 | PASS | raw source envelope만 전달하고 정규화는 MAT-114 Backend 소유 |
| security·logging | PASS | secret/runtime env 유지, raw payload·ServiceKey 비로그·비XCom |
| resource | PASS | 기존 `nara_api` Pool, priority, sensor timeout 유지 |

Implement 완료 시 실제 path:line과 validation 결과로 다시 대조하고 미해결 FAIL이 있으면 Test workflow에 인계하지 않는다.

## 13. Validation

### Focused implementation validation

```bash
PYTHONPATH=plugins python -m unittest \
  tests.test_nara_client_and_payloads \
  tests.test_nara_base_amount_payloads \
  tests.test_backend_base_amount_client \
  tests.test_nara_base_amount_dags \
  tests.test_mat42_runtime_config \
  tests.test_nara_api_pool
python -m compileall dags plugins tests
docker compose --env-file .env config --quiet
git diff --check
.agents/bin/workflow check
```

Focused tests는 다음 반례를 포함한다.

- 세 공식 operation·endpoint 선택과 잘못된 businessType 거부
- 물품 다중 `bidClsfcNo` raw 보존
- A_VALUE non-construction 호출 차단
- target/claim/failure의 businessType 누락·불일치
- 세 TaskGroup graph와 실패 격리
- 공사 legacy Run key 및 물품·용역 typed key
- pagination 0/1/N page와 remaining raw 비XCom
- retry·Pool·priority·sensor·schedule 회귀
- Backend duplicate·contract error·failure finalization

### Inspect full QC

```bash
airflow db migrate
PYTHONPATH=plugins python -m unittest discover -s tests -p 'test_*.py'
docker compose --env-file .env exec airflow-scheduler airflow dags list-import-errors
git diff --check
git diff --name-only
```

## 14. Standalone merge, 배포와 Rollback

- MAT-114가 이미 배포 가능한 Backend 호환 계약을 제공하므로 MAT-111은 단독 Pipeline merge가 가능하다.
- Backend의 null→construction legacy 처리는 구버전 Pipeline과의 배포 호환성을 유지하지만, MAT-111 신규 요청은 항상 explicit businessType을 보낸다.
- Pipeline rollback은 본 PR revert로 공사 전용 동작으로 복원할 수 있다.
- 새 DB migration이나 Backend rollback은 필요하지 않다.
- 물품·용역 endpoint env는 rollback 후 사용되지 않는 공개 설정으로 남아도 무해하다.

## 15. Wiki Update Check

`../mate-docs/docs/domain/bid-notice-base-amount.md`는 MAT-114 이전의 공사 중심 설명과 다중 분류 미결정 내용을 포함해 현재 계약과 drift가 있다. 그러나 MAT-111 allowed files와 repository slice 밖이므로 이 PR에서 수정하지 않는다.

- MAT-111 구현을 막지 않는 문서 후속 대상이다.
- 총괄 설계에서 `mate-docs` 전용 child 또는 기존 문서 이슈에 공사·물품·용역 분류 계약, A값 공사 범위, complete snapshot 교체 규칙을 반영한다.

## 16. Implement 인계

- branch: `codex/MAT-111-base-amount-business-types`
- workflow: `.agents/bin/workflow implement`
- implementation approval은 이 계획의 coding steps와 allowed files를 기준으로 별도 implement 대화에서 받는다.
- design 단계에서는 production code, commit, push와 PR을 수행하지 않는다.
