---
status: approved
readiness: ready
active_track: MAT-262-industry-sync-completion
linear_issue: MAT-262
repository: mate-pipelines
parent_issue: MAT-261
---

# MAT-262 — 업종 전체 수집 회차와 Backend 최종 반영 확인

범위 원천은 [Linear MAT-262](https://linear.app/mate-pjt/issue/MAT-262)다. 이 계획은 해당 계약의 구현 선택과 검증·인계 정보를 구체화하며, Linear의 goal/done_when/non_goals/allowed_files/risk_checks를 별도 범위 원천으로 복제하지 않는다. Backend 선행 계약은 [MAT-260](https://linear.app/mate-pjt/issue/MAT-260), 공동 전달은 [MAT-261](https://linear.app/mate-pjt/issue/MAT-261)이 소유한다. MAT-19 전체를 흡수하지 않는다.

## 1. 승인·작업 기반·readiness의 의미

- 2026-10-07 사용자는 총괄의 ‘기존 관계·공고 이력 보존, 삭제 이유가 불명확한 관계 자동 복원 금지, 전체 수집·검증 완료만 관계 갱신, Airflow 최소 연동 별도 PR, 같은 범위에서 단계별 재확인 없이 구현→테스트→리뷰→PR’ 제안에 **“승인할께”**라고 승인했다. 이 채팅의 작업 지시와 실제 MAT-262/MAT-260의 승인 기록을 함께 확인했다.
- 같은 날 총괄의 후속 지시는 common draft를 기준으로 최소 wire를 하나의 표에 구체화하고 **proposed / pending cross-repo confirmation**으로 표시하라는 것이다. 이후 총괄은 이 계획 §3을 읽고 **MAT-260에 전달할 단일 조정 기준으로 채택**했으며 GET APPLIED의 최종 집계 필수성만 명확히 하도록 지시했다. 필드명·nullable 경계 정리는 승인 범위의 기술 상세다. 사용자에게 같은 정책을 다시 묻지 않는다.
- `status: approved`, `readiness: ready`는 이 범위의 설계·합성 구현 착수 승인을 뜻한다. **Backend DTO 구현, 양쪽 wire 확정, 실제 제품 연동 검증이나 운영 준비 완료를 뜻하지 않는다.** 아래 표를 기준으로 구현할 수 있지만 MAT-260과 대조하기 전 연동 완료로 보고하지 않는다.
- repository: `/Users/sanghoon/Desktop/shoon/project/mate/mate-pipelines`; branch: `codex/MAT-262-industry-sync-completion`; base: `origin/main`의 `cfd156f529fc4be0a6e2217ac3beca7285018d0f`. 진입 시 clean과 HEAD를 확인했다. 기존 MAT-242 plan은 base commit에 보존된다.
- 설계 근거: `/private/tmp/mat261-plan.e7UqTd/MAT-261.md` §5, §8, §9. 이 보존본의 과거 draft/미승인 문구보다 위 최신 승인 범위가 우선한다. 공통안의 정책을 확장하지 않는다.
- Backend 참조 경로는 `/Users/sanghoon/Desktop/shoon/project/mate/.worktrees/mate-backend-prod-cicd`다. 설계 착수 시 MAT-259 작업 중이라 새 DTO 구현 증거가 없었다. 이후 MAT-260의 실제 DB·HTTP 검증 fixture를 전달받아 §14에서 Python client 소비를 확인했다. Backend 파일은 읽기만 했다.
- 사용자 가시적인 implement/test/review는 각 별도 채팅에서 직접 수행한다. strategy/step label, 편집 guard, focused validation, 완료 보고와 self-audit는 유지하되 재승인 대기를 반복하지 않는다. inspect·commit·push·PR·Linear 변경은 총괄 소유다. 이 설계 채팅은 plan과 로컬 승인 기록만 수정한다.

## 2. 확인한 현재 동작과 책임 선택

현재 `nara_industry_master_sync`는 매일 KST 03:20(`20 3 * * *`), `catchup=False`, start date 2026-01-01이다. 기본 task retry는 1회다. `nara.airflow_config.build_nara_http_task_kwargs`는 외부 수집 task에 공통 `nara_api` pool과 2회 retry/backoff를 적용한다. 이 설정과 기존 6개 task ID, 다른 DAG 계약을 유지한다.

현재 `nara/keys.py`의 업종 key는 snapshot 날짜·page·rows로 결정되어 같은 날 서로 다른 실제 실행이 충돌한다. `industry_master/sync_flow.py`에는 first/remaining collect→post가 있으나 두 post 이후 join/completion이 없다. `sync_runtime.py`는 공통 ingest 응답을 반환하고 `PROCESSED`를 최종 관계 게시와 구분하지 않는다.

Airflow는 실제 실행 identity, 고정된 FULL 요청 조건, 페이지 원문 전송, transport metadata 검산과 최종 결과 확인을 소유한다. Backend는 원문/current processing Job, 도메인 해석·동일 회차 이름 보완·실패 이력, 전체 페이지 검증, 최신성 fence, 관계 publication TX를 소유한다. 페이지 처리나 Airflow 성공 상태가 관계 변경 권한이 되지 않는다.

재사용 선택:

- HTTP·인증 header·크기 제한·remote error 분류는 `backend/client.py`, `task_execution.execute_remote_call`, `remote_errors.py`를 재사용한다. 업종 전용 작은 `backend/industry_master_client.py`에서 request/response 계약만 검증한다. 공고 collection-run completion DTO나 공통 `ACCEPTED_STATUSES`를 업종에 맞춰 변경하지 않는다.
- `bid_notice_enrichment/page_lifecycle.py`의 first/remaining/delivered dependency 원칙과 `base_amount/window_flow.py`의 `reschedule` sensor 패턴을 재사용한다. 기존 업종은 collect/post가 분리되어 있으므로 `wire_paginated_pages`의 합쳐진 sync task 인터페이스에 억지로 맞추지 않는다. 공통 helper 수정 없이 업종 flow에서 작은 wiring으로 연결한다.
- collect와 post의 분리는 응답 유실 후 **기존 수집 결과를 그대로 재전송**하기 위해 유지한다. 수집과 전송을 하나의 task로 합쳐 retry마다 원천을 다시 읽지 않는다. 범용 workflow·재처리·state framework나 별도 storage를 만들지 않는다.
- 장기 맥락은 `../mate-docs/llms.md`에서 선택한 `docs/runtime/collection/recovery-and-readiness.md` 하나를 참고했다. 문서의 readiness/terminal 구분만 적용하고 업종에 없는 공고 endpoint를 가져오지 않는다.

## 3. 공동 wire 계약 — 총괄 채택, 실제 fixture 대조

다음은 **총괄이 MAT-260 전달용 단일 조정 기준으로 채택한 계약**이다. 설계 당시의 제안·확인 항목을 표에 보존하며, 실제 Backend DB·HTTP fixture와 Python client의 대조 결과·범위는 §14를 따른다. URI는 공통 보존본 §9에 있는 것만 사용한다. 기본 prefix는 `/internal/v1/nara/industry-master`다. `syncRunId`로 통일하고 `runId`, `collectionRunId`, `id` fallback을 새 업종 DTO에 두지 않는다. 이름·타입 조정은 두 저장소의 동일 표/fixture를 함께 맞추는 기술 조정이며 새 제품 정책 승인을 요구하지 않는다.

| 항목 | 제안하는 정확한 wire와 의미 | 근거·확정해야 할 사항 |
| --- | --- | --- |
| 인증·envelope | 기존 `Authorization: Bearer <internal token>`, JSON. 성공 HTTP 200 + `{"isSuccess":true,"data":{...}}`. 내부 권한만 사용. 오류 본문 message/raw를 로그에 사용하지 않음 | 기존 CommonResponse·ingest 확인. 새 endpoint도 동일 적용. 신규 업종 client는 bare DTO나 `success` alias를 성공 계약으로 확대하지 않음 |
| FULL 등록 | `POST /sync-runs`; body `producerRunKey: string`, `scope:"FULL"`, `firstPageNo:1`, `numOfRows: integer 1..999`, `source:"NARA"`, `operation:"getIndstrytyBaseLawrgltInfoList"`, `requestParams:{"type":"json"}` | URI·핵심 필드는 §5.1. **고정 query 필드의 이름/구조 `requestParams`는 이 표의 제안**. page/rows는 별도 필드, 표시용 snapshotDate·serviceKey·code/name/date filter는 고정 query에서 제외. query 조건을 중복 저장하지 않음 |
| 등록 응답 | `syncRunId: positive JSON integer`, `producerRunKey: string`(요청과 같음), `previousAppliedRunId: positive integer 또는 null` | 새 ID의 실제 Long 타입·key 길이·null 직렬화 확인 필요. 제안은 previousAppliedRunId를 명시 null로 반환. 호출자가 previousAppliedRunId를 변경하거나 completion에 다시 지정하지 않음. 동일 key/계약은 동일 run/baseline, 변경된 계약은 409 |
| 페이지 ingest | 기존 `POST /source-payloads/ingest`; 기존 `source, operation, requestKey, requestParams, payloadJson, fetchedAt` 그대로 + top-level `syncRunId: positive integer`, `pageNo: positive integer`. requestParams.pageNo 및 원문 body.pageNo와 일치 | §5의 syncRunId와 §9의 runId 혼용을 **syncRunId**로 해소. run 없는 기존 호출은 두 필드를 모두 생략; MAT-262 FULL flow는 둘 다 필수. 둘 중 하나만 있는 입력은 거절 |
| 페이지 key·불변성 | `NARA:getIndstrytyBaseLawrgltInfoList:syncRunId=<decimal>:page=<decimal>`; `(syncRunId,pageNo)` 한 원문. key 최대 200자 이내. 동일 원문·조건 재전송은 동일 sourcePayloadId. 내용/조건 충돌은 409 | 현재 ingest requestKey 제한 200자 확인. 공통 Job 내부 key 제한 250자와 혼동하지 않음. canonical JSON hash는 Backend 소유. 새 fetchedAt로 기존 원문 최신성을 올리지 않음 |
| ingest 응답 | 기존 `sourcePayloadId, requestKey, status, receivedItemCount, processedItemCount, failedItemCount, insertedCount, updatedCount, skippedCount, duplicate` 유지. 추가 `syncRunId, pageNo, processingJobId, relationPublicationStatus` | syncRunId/pageNo echo는 혼합 탐지를 위한 제안. ID 양의 정수, duplicate boolean. `RECEIVED/PROCESSED/PARTIALLY_PROCESSED`는 전달 접수 결과만 수용. `FAILED`는 task 최종 실패. 진행 Job은 호환상 RECEIVED, 실제 PROCESSING/RETRY_WAIT는 GET에서 집계 |
| 게시 상태 언어 | `relationPublicationStatus` enum `WAITING_FOR_RUN / LEGACY_OBSERVATION_ONLY / COMMITTED / BLOCKED` | §5.1의 값. FULL ingest에서는 LEGACY_OBSERVATION_ONLY 거절. WAITING_FOR_RUN/COMMITTED 접수 가능, BLOCKED 실패. 같은 회차 이름 보완으로 해소 가능한 PARTIAL만으로 BLOCKED를 확정하지 않고 완료 검산 전에는 WAITING_FOR_RUN으로 둔다는 의미를 함께 확정. 알 수 없는 enum·필수 필드 누락은 계약 실패 |
| 회차 조회 | `GET /sync-runs/{syncRunId}`; completion과 같은 상태 응답 DTO 사용. 공통 필드 `syncRunId`, `producerRunKey`, `runRevision: nonnegative integer`, `runStatus`, `relationPublicationStatus`, 아래 페이지·최종 집계 | URI는 §9. revision 이름은 **runRevision**, completion 입력만 expectedRunRevision. 초기/처리중 상태도 `INCOMPLETE`, 최종 `BLOCKED/APPLIED`의 3값 제안. MAT-260이 별도 초기 enum을 필요로 하면 명시 합의 후 client 허용 집합/fixture 동시 수정; unknown 상태를 pending으로 간주하지 않음 |
| 상태 DTO의 페이지 집계 | `totalCount`, `expectedPageCount`, `sourcePayloadCount`, `missingPageCount`, `pendingPayloadCount`, `processedPayloadCount`, `partiallyProcessedPayloadCount`, `failedPayloadCount`. 정해진 값은 nonnegative JSON integer, expectedPageCount는 1 이상 | pending은 RECEIVED+PROCESSING+RETRY_WAIT. sourcePayloadCount는 귀속 원문 페이지 수. terminal/pending 합=sourcePayloadCount. 첫 페이지 전에는 totalCount/expectedPageCount/missingPageCount가 **명시 null**, 나머지 실제 수신·Job 집계는 0. 첫 페이지의 유효 metadata 고정 후 앞의 세 값도 non-null이며 expected-source=missing. GET은 일관된 snapshot. 이 flow는 join 이후 조회하므로 이때 null이면 계약 실패 |
| 완료 요청 | `POST /sync-runs/{syncRunId}/completion`; body는 `{"expectedRunRevision":<integer>}`만 | §5.2. manifest/raw/caller 성공 수/force/previousAppliedRunId를 보내지 않음. revision은 join 뒤 GET의 현재 terminal 상태에서 고정. 등록 시 revision을 완료까지 재사용하지 않음 |
| GET·completion의 최종 집계 | 같은 상태 응답 DTO에 `finalUnresolvedItemCount`, `finalDeferredRelationItemCount`, `resolvedNameCount`, `addedRelationCount`, `updatedRelationCount`, `deactivatedRelationCount` 포함. 완료 요청도 HTTP 200의 동일 data 구조로 반환 | 아직 최종 검산하지 않은 세 검산 집계는 명시 null, 아직 게시하지 않은 세 차이 집계도 명시 null. 0으로 치환하거나 필드를 생략하지 않음. **GET이든 completion이든 APPLIED이면 모든 페이지·최종 집계가 필수 non-null 정수**이며 COMMITTED, totalCount>0, pending/missing/failed page=0, 최종 미해결/보류=0. 완료 당시 저장 집계를 그대로 재응답. 음수/boolean/문자열 불허. 과거 PARTIAL Job의 실패 집계는 보존하므로 그 값까지 0을 요구하지 않음 |
| 완료 중복·유실 | APPLIED가 commit된 뒤 동일 syncRunId/동일 expectedRunRevision 요청은 같은 APPLIED/COMMITTED와 저장된 publication 집계를 반환. terminal 멱등 재응답을 오래된 revision 거절보다 먼저 판단 | **MAT-260 contract test에서 필수 확인**. HTTP 200만으로 성공 처리하지 않음. 응답을 잃어도 key/revision/body를 바꾸거나 새 run을 만들지 않음 |
| 충돌 | 등록 key/조건 불일치, 페이지 귀속/내용 불일치, completion revision/current Job 변경, previousAppliedRunId가 현재 APPLIED와 다른 stale run은 HTTP 409 | 원인별 안전한 Backend code명은 MAT-260이 확정. 이 flow는 모든 409를 비재시도 실패 처리하므로 새 오류코드를 임의 발명할 필요 없음. 자동 GET→revision 갱신→force/rebase 금지. 동일 run 복구 재검산 또는 새 FULL run 판단은 별도 운영 절차 |
| 다른 실패 | 400/404/401/403 및 malformed/누락/identity 불일치 응답은 영구 실패. 408/429/5xx/connection/timeout은 기존 분류에 따라 유한 retry | Backend 미배포 404를 legacy ingest 성공으로 우회하지 않음. 새 업종 HTTP 응답은 `_request_backend_json`의 bounded 경로, expected status 200, 최대 1 MiB 적용. body free text/예외 cause 노출 없이 고정 오류 문구 |

**공동 기준 확인 기록(2026-10-07):** 총괄 채택 뒤 실제 Backend의 등록 query shape, ID·명시 null, ingest echo/current Job ID, 초기·처리중·부분처리·ready·APPLIED GET, completion/replay, 400/401/409 응답을 §14 fixture로 대조했다. 정상 client 소비 13개와 오류 소비 4개 사례가 통과했고 제품 client 수정은 필요하지 않았다. Backend의 모든 DB 경쟁·게시 정책을 이 fixture 하나로 재검증했다는 주장은 아니다. revision·파일 hash·검증 XML과 최신 QC 근거는 §14에 기록한다.

## 4. 실제 실행 identity와 FULL 입력

`producerRunKey`는 실제 `context["dag"].dag_id`와 `context["dag_run"].run_id`만으로 만든다. 누락/빈 값은 호출 전에 실패하고 logical_date, snapshotDate, task try_number, 현재 시각, 임의 UUID로 대체하지 않는다.

제안 encoding은 `airflow:industry-master:v1:` + SHA-256(UTF-8 canonical JSON 배열 `[dag_id, run_id]`, `ensure_ascii=False`, separators `(',', ':')`)의 64자리 lowercase hex다. 구분자 충돌·길이 초과를 피하며 key는 200자 이하다. 같은 task retry/clear는 같은 identity, 같은 날짜의 새 scheduled/manual DagRun은 다른 identity다. Backend는 producer key를 opaque string으로 저장한다.

- build plan에서 page_no는 정확히 1, rows는 1..999로 검증하고 등록 뒤 모든 page plan에 동일 syncRunId/rows/표시 날짜와 최초 totalCount를 전파한다. 문자열 숫자 입력 정규화는 가능하나 boolean/소수/음수는 허용하지 않는다.
- FULL flow에 제한 코드·이름·기간 필터를 추가하지 않는다. 실제 source 요청은 기존 `build_industry_master_params`의 pageNo/numOfRows/type/serviceKey뿐이다. runtime URL override가 추가 query 필터를 포함해 FULL 계약을 어기면 등록·수집 전에 실패한다.
- snapshot_date는 추적용이며 원천 과거 snapshot을 재현하는 필터가 아니다. 기존 명시 날짜/논리 날짜 표시를 유지한다. logical_date 없는 수동 실행은 명시 snapshot_date를 요구하고 안전한 오류로 끝낸다; wall-clock을 identity로 대신 쓰지 않는다.
- 이 FULL DAG의 page_no>1 실행은 Backend 등록 전에 거절한다. 기존 run 없는 payload builder/key 경로는 legacy 호출 호환을 위해 유지하되, 이 DAG가 partial 입력을 조용히 legacy 경로로 전환하지 않는다. 별도 partial DAG나 branch를 추가하지 않는다.
- page count는 `max(1, ceil(totalCount/numOfRows))`; totalCount=0이어도 page1을 보존·전달한다. 누락 items/metadata, 잘못된 구조, 값 불일치를 정상 0건으로 바꾸지 않는다. 정상 empty 표현은 Backend parser 계약과 맞춰 whitelist하고 나머지는 보류/실패다.
- 원천 서비스가 페이지 요청 사이에 바뀔 수 있다. 보장 대상은 해당 실행의 전체 관측 집합과 Backend 원자 반영이며 외부 단일 시점 snapshot이 아니다. 개수·중복·조건 충돌이면 새 실행 검토 대상이다.

## 5. DAG graph와 원문 전달

기존 task ID 6개는 보존하고 다음 4개를 추가한다. DAG 파일은 schedule/params/declaration, sync_flow는 dependency·task policy, sync_runtime은 실행 logic을 소유한다.

```text
build_industry_collection_plan
  -> register_industry_sync_run
  -> collect_first_industry_master_page
  -> post_first_industry_source_payload_to_backend
  -> build_remaining_industry_page_plans
  -> collect_remaining_industry_master_page.expand
  -> post_remaining_industry_source_payload_to_backend.expand

post_first_industry_source_payload_to_backend -----+
build_remaining_industry_page_plans ---------------+-> all_industry_pages_delivered
post_remaining_industry_source_payload_to_backend -+       |
                                                          v
                                       wait_for_industry_sync_readiness
                                                          |
                                                          v
                                            complete_industry_sync_run
```

- 등록 결과는 원래 plan과 syncRunId/producerRunKey/previousAppliedRunId를 담은 작은 context로 후속 task에 전달한다. 등록 성공 전에 외부 페이지를 수집하지 않는다.
- first raw는 기존처럼 post에 전달한다. first post는 syncRunId/pageNo/sourcePayloadId/processingJobId/requestKey와 검증된 totalCount/numOfRows/expectedPageCount만 담은 안전한 receipt를 반환한다. remaining plan 작성은 **first post 성공에도 의존**하며 page1 접수 전에 remaining을 전달하지 않는다. source 원문은 재구성하거나 도메인 정규화하지 않는다.
- 원문을 반환하는 collect task는 `show_return_value_in_logs=False`로 설정한다. 기존 XCom은 post 재시도 시 같은 payloadJson/requestParams/fetchedAt을 읽는 용도로 유지한다. 새 join/sensor/completion에는 raw XCom을 입력하지 않고 작은 receipt/context만 전달한다. 별도 원문 복제 저장소를 만들지 않는다.
- source metadata 검산은 pageNo/numOfRows/totalCount/정상 items 구조·실제 개수까지만 맡는다. first total을 고정하고 각 중간/마지막 page 예상 item 수를 확인한다. 기본 코드 고유성, 관계 문법·이름 해석·합집합·삭제 판단은 Backend가 다시 검산한다.
- 정상 HTTP 응답의 원문을 Backend로 보존할 수 있도록 엄격한 pagination 검산은 가능한 한 ingest 후 receipt 작성 경계에서 한다. 기존 collect의 numOfRows 검산을 이동할 때는 정상 원문이 그대로 전달되고 불일치가 성공으로 바뀌지 않는 회귀를 둔다. Backend가 접수 자체를 거절하면 해당 오류를 보존하고 새 key로 우회하지 않는다.
- `all_industry_pages_delivered`: `none_failed_min_one_success`, `do_xcom_push=False`. first post, remaining plan producer, 모든 mapped post에 명시 dependency를 둔다. remaining 0개로 map이 skip되어도 first post+plan 성공으로 join이 실행된다. producer 실패/first post 실패/어느 mapped post 실패도 join 성공으로 숨기지 않는다.
- join은 전송 의존성의 barrier일 뿐 publication 증명이 아니다. 예상 페이지 대비 Backend 수신 집합·metadata 검산이 추가되므로 예상 밖 mapped skip도 완료 성공으로 우회하지 못한다. map 결과 원문 목록을 펼쳐 completion 인수로 가져오지 않는다.
- 최종 leaf는 APPLIED 확인 task 하나다. `all_done` 성공 reporter·cleanup leaf·자동 failure endpoint를 추가하지 않는다. upstream 실패로 completion이 실행되지 않으면 Backend run은 열린 상태일 수 있으며 기존 관계는 유지된다.

## 6. 대기·완료·실패·복구

기존 sensor 패턴을 써서 GET 대기와 고정 revision의 완료 요청을 분리한다. 이렇게 해야 전송/처리 동안 바뀐 revision을 등록 시점 값과 혼동하지 않고, 완료 응답 유실 후에는 같은 body를 재전송할 수 있다.

1. `wait_for_industry_sync_readiness`: 전체 전달 join 뒤 GET만 수행. `mode=reschedule`, poke 60초, timeout 30분, soft_fail=False. identity·예상 페이지 수·totalCount·집계 등식을 first receipt와 대조한다. missing>0/failedPayloadCount>0/BLOCKED/불일치는 영구 실패, pending>0이면 대기한다. PARTIALLY_PROCESSED 자체는 거절하지 않는다. 같은 회차 이름 보완으로 최종 해소할지는 Backend completion 소유다.
2. pending=0이고 페이지 집합이 충족되면 `{syncRunId, expectedRunRevision:runRevision}`를 작은 XCom으로 반환한다. 이미 APPLIED이면 GET에도 필수로 포함된 모든 페이지·최종 집계와 COMMITTED 불변식을 completion과 같은 validator로 확인하고 같은 식별자를 넘긴다. 일반 INCOMPLETE에서 아직 null인 최종 집계를 성공으로 간주하지 않는다. 자동 revision rebase나 processing-attempts 호출은 하지 않는다.
3. `complete_industry_sync_run`: 기본 all_success, `mode=reschedule`, poke 60초, timeout 10분, soft_fail=False. 위 XCom에서 고정한 body로 completion을 요청한다. APPLIED+COMMITTED와 최종 집계 일관성이 확인될 때만 is_done=True. INCOMPLETE이고 missing/failed/최종 차단 사유 없이 pending만 남으면 bounded 대기한다. BLOCKED·terminal INCOMPLETE·0건 보호·모순 응답은 실패한다. totalCount=0인데 APPLIED로 반환해도 보호 계약 위반으로 실패하며, Airflow가 Backend 변경을 되돌렸다고 주장하지 않는다.
4. 두 sensor 모두 HTTP 호출은 기존 execute_remote_call을 통과한다. 기술 오류 retry는 1회, delay 60초로 유한하게 둔다. 각 poke execution_timeout은 60초, HTTP timeout은 기존 MATE_BACKEND_HTTP_TIMEOUT_SECONDS(기본10초)를 쓰되 새 Backend 호출에는 양의 값 및 30초 상한을 검증한다. sensor timeout 소진은 실패이며 성공/skip으로 바꾸지 않는다. 수동 clear는 별도의 명시 실행이며 자동 대기 budget 연장이 아니다.
5. 등록·post는 기존 기본 retry 1회를 유지하고 실행 timeout 60초를 명시한다. Nara collect task의 기존 pool/2회 retry/backoff는 그대로다. 전역 retry 분류·스케줄·pool slot·DAG concurrency를 바꾸지 않는다. worker 안의 무한 loop/sleep/poll thread는 없다.

운영 결과와 복구 의미:

| 상황 | Airflow 결과와 보존 원칙 |
| --- | --- |
| 정상 한 페이지 / 여러 페이지 | 모든 전달 뒤 GET→completion. APPLIED/COMMITTED만 최종 success |
| 정상 totalCount=0 | page1 보존, remaining mapping=0, join 실행. Backend의 전체0건 보호로 BLOCKED가 되어야 하며 최종 실패. 0건을 force apply하거나 성공 처리하지 않음 |
| 원천 일부 page 실패·Backend 접수 실패 | 해당 task 실패, final success 불가. Backend 기본정보의 부분 성과는 남을 수 있으나 관계 갱신 권한으로 사용하지 않음 |
| PARTIAL page | 전달 receipt로는 수용. 과거 실패 수를 0으로 고치지 않음. Backend의 run 최종 미해결0·APPLIED 증명만 전체 성공 |
| 아직 RECEIVED/PROCESSING/RETRY_WAIT | GET의 pending 집계로 제한 시간 동안 대기. timeout이면 미확인 실패; terminal FAILED/PARTIAL 자동 복구는 호출하지 않음 |
| 등록/ingest 응답 유실 | 같은 producerRunKey 또는 같은 page requestKey/body로 재시도. 수집 task를 재실행하거나 새 UUID로 우회하지 않음 |
| completion commit 후 응답 유실 | readiness에서 고정한 expectedRunRevision/body를 재전송. Backend의 동일 APPLIED 결과를 확인. 새 revision·새 run·현재 시각으로 요청을 바꾸지 않음 |
| 409 revision/current Job 경쟁 | 자동 재시도 없이 실패. 명시 재검산은 Backend 복구 후 별도 절차. 이 flow가 내부 원문 Job을 reset하지 않음 |
| 409 stale previousAppliedRunId | 이전 run은 최신 관계를 덮어쓸 수 없음. 새 전체 DagRun 검토 대상; 기존 run force/rebase 금지 |
| 401/403/400/404·미배포 Backend | 비재시도 실패. 기존 legacy 경로/사용자 JWT로 fallback하지 않음 |
| clear로 이미 귀속된 page를 다시 수집했는데 원천 내용 변경 | Backend 409를 보존. 원문/key 덮어쓰기나 과거 FAILED 재업로드로 복구하지 않음. 새 실제 전체 실행이 필요 |

전송 성공과 relation publication 사이에는 시간차가 있다. timeout 후 Backend가 APPLIED를 commit할 수 있으므로 Airflow 실패를 DB rollback 보장으로 설명하지 않는다. 다음 명시 확인에서 동일 회차 상태를 읽는다. 실패·0건·stale의 안전한 ID/집계만 남기고 실제 복구·운영 수집은 이번 승인 범위 밖이다.

## 7. 설정·로그·자원·함수 경계

기존 runtime 설정 이름만 사용한다: `NARA_INDUSTRY_MASTER_URL`, `NARA_SERVICE_KEY`, `NARA_INDUSTRY_MASTER_NUM_OF_ROWS`, `NARA_INDUSTRY_MASTER_HTTP_TIMEOUT_SECONDS`, `MATE_BACKEND_BASE_URL`, `MATE_BACKEND_HTTP_TIMEOUT_SECONDS`, `MATE_BACKEND_INGESTION_TOKEN`. 실제 값이나 .env를 읽어 설계 근거로 사용하지 않는다. 신규 sensor budget은 위 코드 상수로 고정하여 env/Compose/배포 변경을 요구하지 않는다.

DAG import는 가벼운 task/dependency 선언만 수행한다. runtime 환경 해석·API·DB·filesystem 접근은 import에서 하지 않는다. page당 최대999와 기존 Airflow mapping 한도를 유지하며 한도를 넘는 회차는 실패한다; 페이지 계획을 잘라 FULL로 완료하지 않는다. raw XCom 규모는 기존 페이지 단위이며 최종 단계에서 전체 원문을 다시 합치지 않는다. 외부 응답 크기 제한을 새로 전역 변경하지 않는다.

로그는 기존 PipelineLogContext/PipelineEventCode의 operation/request_key/page_no/status/안전한 count를 사용한다. 업종 syncRunId를 공고 collectionRunId로 가장하지 않는다. page key에는 syncRunId가 이미 포함되므로 별도 공통 logger 필드 추가가 필수는 아니다. 등록 key는 해시, 완료 로그는 안전한 run ID를 포함하는 고정 형식의 식별 key를 쓴다. raw/requestParams/serviceKey/token/URL query/response message/알 수 없는 enum 원문을 출력하지 않는다.

기존 `_unwrap_backend_response`와 `_raise_for_backend_rejection`은 자유형 code/status/requestKey를 예외에 포함할 수 있으므로 업종 경계에서는 먼저 엄격한 envelope/enum/echo 검산과 고정 오류 변환을 적용한다. 공통 함수의 다른 DAG 동작은 바꾸지 않는다. 모든 신규/의미 변경 task·client·orchestration·비직관적 helper는 역할 중심 한국어 docstring/이유 주석을 남긴다.

## 8. 정확한 파일과 coding steps

아래 외에는 제품 편집을 계획하지 않는다. shared helper는 read-only 재사용한다. 각 step은 변경 전 전략을 간단히 알리고, 이 문서의 포괄 승인 근거로 해당 label을 기록한 뒤 편집한다. 완료 뒤 focused validation과 complete step을 수행한다.

### Step 1 — `mat262-wire-and-identity`

입출력: 실제 dag/run 식별자와 고정 FULL 계약 → deterministic producer/page key 및 typed sync-run HTTP 요청/안전한 응답.

- 수정: `components/mate_pipelines/nara/keys.py`, `tests/test_nara_window_and_keys.py`, `.dockerignore`, `implementation_plan.md`.
- 신규: `components/mate_pipelines/backend/industry_master_client.py`, `tests/test_backend_industry_master_client.py`.
- 방식: 위 공동 wire 표의 pending 항목을 Backend 설계와 대조하고 근거를 기록한다. actual DTO가 아직 없으면 proposed 상태로 합성 구현하되 연동 완료로 주장하지 않는다. 작은 업종 client는 공통 bounded HTTP/header/error 분류만 재사용하고 다른 collection-run response를 끌어오지 않는다. 새 runtime/test 파일의 exact allowlist를 .dockerignore에 추가한다.
- 불변식: actual identity 없음→실패, 같은 run retry 동일 key, 다른 run 다른 key, key≤200, 엄격한 envelope·ID·enum·집계, 인증/409 영구 오류, 원문 없는 오류. pending wire가 제품 의미 충돌로 바뀌면 총괄 판단 대상으로 기록한다.
- focused: `PYTHONPATH=components:plugins python -m unittest tests.test_backend_industry_master_client tests.test_nara_window_and_keys tests.test_backend_client_and_runtime_config tests.test_remote_errors_and_logging -v`.

### Step 2 — `mat262-full-page-membership`

입출력: FULL context와 수집한 원문 → 불변 syncRunId/pageNo membership, 검증된 compact receipt 및 나머지 page plan.

- 수정: `components/mate_pipelines/industry_master/sync_runtime.py`, `components/mate_pipelines/nara/industry_payloads.py`, `tests/test_nara_industry_master_payloads.py`, `.dockerignore`, `implementation_plan.md`.
- 신규: `tests/test_industry_master_sync_runtime.py`.
- 방식: 등록 runtime, plan 입력 검증, first/remaining context 전달, run 없는 기존 helper 호환, ingest 후 metadata 검산/receipt와 execute_remote_call 연결. snapshot 기반 legacy key는 기존 호출용으로만 남기고 FULL DAG는 새 key를 필수 사용한다.
- 불변식: page_no>1/필터/잘못된 run 실패, 원문·fetchedAt 재전송 보존, totalCount/page/rows/실제 items 검산, 0건의 명시 증거, PARTIAL 접수와 publication 성공 구분. 도메인 파싱·복구 API 호출 없음.
- focused: `PYTHONPATH=components:plugins python -m unittest tests.test_industry_master_sync_runtime tests.test_nara_industry_master_payloads tests.test_nara_window_and_keys tests.test_backend_industry_master_client -v`.

### Step 3 — `mat262-join-and-applied`

입출력: 기존 first/remaining post 성공 → all-pages barrier → bounded GET readiness → 고정 revision completion → APPLIED final leaf.

- 수정: `components/mate_pipelines/industry_master/sync_flow.py`, `components/mate_pipelines/industry_master/sync_runtime.py`, `dags/nara_industry_master_sync.py`(FULL 제약/필요 설명만), `tests/test_nara_industry_master_dag.py`, `tests/test_industry_master_sync_runtime.py`, `tests/test_component_package_loading.py`, `tests/test_deployment.py`, `.dockerignore`, `implementation_plan.md`.
- 신규: `tests/test_industry_master_completion_runtime.py`, `tests/fixtures/industry_master_completion_runtime_dag.py`.
- 방식: 기존 6개 task 유지, 등록/join/GET sensor/completion sensor 추가. 실제 flow builder를 쓰는 synthetic fixture DAG와 기존 Airflow runtime test 패턴으로 mapping/skip/leaf 결과를 확인한다. source/Backend 외부 경계만 합성 대체하며 성공 task 상태를 직접 주입한 검사를 실행 증거로 주장하지 않는다.
- 불변식: mapping0이면 완료 확인 실행, first/remaining 실패는 final 성공 불가, 처리 중은 유한 대기, completion 유실 재시도 동일 body, APPLIED/COMMITTED 외 최종 성공 없음, import 무부작용, 다른 9개 DAG 계약/스케줄/pool 불변, 원문 반환 로그 차단.
- focused: `PYTHONPATH=components:plugins python -m unittest tests.test_nara_industry_master_dag tests.test_industry_master_sync_runtime tests.test_industry_master_completion_runtime tests.test_nara_api_pool tests.test_component_package_loading tests.test_deployment -v`.

`backend/client.py` 자체는 이번 좁힌 계획에서 수정하지 않는다. 공통 transport 결함 때문에 꼭 필요하다면 먼저 해당 결함과 영향받는 기존 DAG 회귀를 이 계획에 기록하고 Linear 허용 범위 안에서만 최소 수정한다. `page_lifecycle.py`, 공고 completion, runtime_config, pipeline_logging, Nara client, 다른 DAG, .env/Compose/CI/Backend 제품 수정은 예정하지 않는다.

## 9. 합성 검증과 최종 QC 인계

**이 설계에서는 제품 테스트를 실행하지 않았다.** 아래는 후속 implement/test/inspect용 명령이다. Dockerfile에 고정된 Airflow 3.2.1/Python 3.13과 일회성 clean metadata DB를 사용하고 실제 env/운영 DB/원천 API에 연결하지 않는다.

focused 명령 전제: 격리된 AIRFLOW_HOME 및 테스트용 SQLite 경로를 지정한 환경에서 `airflow db migrate`를 한 번 수행한다. 설정 출처를 모르는 host 환경에서 그대로 실행하지 않는다. 최종 inspect 공식 경로는 다음과 같다.

```bash
bash ops/ci/verify_image.sh
```

이 공식 launcher는 verification/runtime 이미지를 만들고 network none, read-only, 임시 /tmp metadata DB, synthetic Backend 주소/token으로 `airflow db migrate`와 전체 `python -m unittest discover -s tests -p 'test_*.py' -q` 및 runtime 패키징을 검증한다. image cache/빌드 환경이 없어 실행하지 못했다면 성공으로 기록하지 않는다. registry publish·운영 deploy는 실행하지 않는다.

이미 준비된 동일 격리 Airflow 환경에서 공식 full suite를 직접 실행할 때:

```bash
airflow db migrate
PYTHONPATH=components:plugins python -m unittest discover -s tests -p 'test_*.py'
git diff --check
```

독립 test 채팅이 실제 diff에서 matrix를 확정한다. 설계의 필수 위험 인계는 다음과 같다: 동일 날짜 다른 run/동일 run retry, 등록 및 ingest 응답 유실, 같은 page 다른 raw 409, 정상1/복수 page와 0개 mapping의 실제 dependency, explicit0과 missing items 구분, 첫/나머지 post 실패, pending→terminal/timeout, 해소 가능한 PARTIAL과 최종 BLOCKED, completion commit 후 유실, stale409/권한오류/미배포404, 잘못된 envelope/ID/수치·원문 포함 오류, import 시 외부 I/O 없음, packaging 새 파일 포함과 기타 DAG 회귀.

구현 완료 전 implementation-self-audit는 승인 계획과 **실제** DAG graph·production diff·수행 결과를 PASS/FAIL/N/A+근거로 대조한다. 아직 없는 테스트 결과나 Backend 제품 구현을 PASS로 쓰지 않는다. 공동 기준은 총괄이 채택했지만 MAT-260의 최종 DTO/contract fixture와 대조하지 못했다면 wire 일치 항목은 FAIL로 남고 완료/test 인계를 선언하지 않는다. 구현 전략·합성 코드 진행 승인은 이 기술 의존성을 없애지 않는다.

## 10. 전달 순서·독립성·rollback

1. MAT-262는 이 branch의 단일 Pipelines PR이다. Backend MAT-259→MAT-260은 MAT-261 공동 Backend PR의 선행 작업이다. 양쪽 계획 wire를 먼저 맞추고 각 저장소의 합성 구현·검증은 별도 진행한다.
2. plan/제품 코드의 독립 review·test·revert는 가능하다. 그러나 **구 Backend와 새 FULL DAG의 실행 호환은 없다**. Backend 계약 전 새 DAG를 실행하면 등록404로 실패해야 한다. 독립 merge가 운영 동시 배포 가능을 뜻하지 않으며, 총괄이 자동 배포 gate와 실제 실행 중 run 부재/전환 창을 확인하기 전 운영 반영하지 않는다. 이 설계가 gate 값을 읽거나 변경하지 않는다.
3. 신 Backend를 먼저 준비하고 양쪽 contract test를 대조한다. 기존 legacy ingest는 접수 호환을 유지하되 MAT-260 이후 관계 publication은 새 FULL completion만 가능하다. 전환 중 관계 갱신 공백을 성공으로 보고하지 않는다.
4. rollback은 이 Pipelines PR을 되돌릴 수 있으나 legacy DAG로는 새 Backend의 관계 전체 반영을 완료할 수 없다. 이미 APPLIED된 Backend 관계를 코드 revert가 복원한다고 주장하지 않는다. 열린 run/원문/Job/이력은 삭제하지 않고 조사 가능한 상태로 남긴다.
5. PR은 `Fixes MAT-262`, `Refs MAT-261`과 Backend MAT-260 의존을 표시한다. 사용자 승인 범위의 commit/push/PR 준비는 총괄 inspect에서 수행한다. 운영 수집·DAG 재개·배포·DB 보정은 여전히 제외다.
6. Inspect 문서 영향 후보: 업종의 페이지 접수/부분 처리/전체 APPLIED 구분과 실제 run identity. Wiki Update Check 최종 판정은 inspect가 하며 이 설계는 mate-docs를 수정하지 않는다.

## 11. 설계 검산·다음 채팅 시작

| 설계 항목 | 판정·근거 |
| --- | --- |
| 현재 이슈·작업 기반·승인 | PASS — Linear MAT-262/MAT-260 read, branch/HEAD/clean 확인, 최신 사용자 포괄 승인과 총괄 wire 지시 반영 |
| DAG·책임 경계 | PASS(설계) — 기존 collect/post 보존, 명시 all-pages join, 최종 APPLIED leaf, Backend 도메인/DB 소유 |
| 멱등성·partial·pagination·복구 | PASS(설계) — 실제 run key, 불변 page, fixed expectedRunRevision, bounded pending, 409/0건/부분 결과 실패 의미 명시 |
| secret·import·자원 | PASS(설계) — 기존 runtime 설정, raw 반환 로그 차단, 작은 최종 XCom, bounded 응답/대기, page/map 한도 보존 |
| 독립 merge/test/review/revert | PASS(설계, 운영 제약 명시) — 단일 repo slice/합성 QC, Backend 선행 활성화와 rollback 후 갱신 공백을 §10에 기록 |
| 공동 wire 기준 / 실제 제품 연동 | PASS(설계 기준 채택) / N/A(제품 검증) — 총괄이 §3 채택. actual DTO 미구현, 후속 구현 최종 audit 전에 Backend DTO/fixture 대조 근거 필요 |
| 제품 구현·테스트·실제 수집 | N/A — 이 채팅의 허용 작업은 설계뿐. test/외부 수집/DB/배포/commit/Linear 변경 미실행 |

다음 사용자 가시적 implement 채팅에는 이 plan, MAT-262, base/branch, §3 wire 표와 Backend 확인 근거만 전달한다. 과거 이슈 장문 대화는 근거로 사용하지 않는다. 시작 명령:

```bash
.agents/bin/workflow implement
.agents/bin/refresh-rules
.agents/bin/workflow check
.agents/bin/workflow approve strategy mat262-industry-sync
.agents/bin/workflow approve step mat262-wire-and-identity
.agents/bin/workflow guard edit mat262-wire-and-identity
```

실행 주체는 해당 implement 채팅이다. 여기서는 implement launcher나 strategy/step/commit 승인을 미리 기록하지 않는다. 각 step 상세와 결과는 사용자에게 알리되 위 포괄 승인 근거로 진행하고, 새로운 제품 의미 충돌만 총괄에게 남긴다. test/review/inspect는 각자의 실제 검증을 생략하지 않는다.

## 12. fixture 연동 전 구현 진행 근거 — 이력

이 implement 채팅은 §1의 실제 사용자 포괄 승인과 Linear MAT-262(In Progress)를 확인했다. `mat262-industry-sync` strategy 및 `mat262-wire-and-identity` step 승인을 기록했다. 공동 wire는 §3을 사용하며 Backend actual DTO 대조는 계속 pending이다.

기존 CI의 배포 경계 `/usr/local/sbin/mate-deploy-pipelines`는 유지한다. 이번 slice에서 해당 명령 실행, 배포 gate 변경, DAG 재개 또는 운영 DB 변경은 하지 않는다.

기존 로컬 Compose 구성 확인 지침은 `docker compose --env-file .env config --quiet`를 사용해 환경값을 출력하지 않는 것이다. 이번 합성 검증에서는 이 명령을 실행하거나 실제 `.env`를 읽지 않았다.

- Step 1 focused 검증: 공식 Airflow 3.2.1/Python 3.13 이미지, network none/read-only/clean SQLite에서 71개 PASS. focused 실행 순서의 기존 logging 초기화 순환은 `import airflow` 선행으로 해소했고 제품 logging은 변경하지 않았다.
- 경량 `ops/tests`: 읽기 전용 저장소·network none 컨테이너에서 33개 PASS. `/tmp`의 실행 fixture를 위해 tmpfs `exec`만 추가했고 no-new-privileges는 유지했다.
- Step 2 구현 후 focused 검증은 shared Docker의 Backend 집중 검증과 자원 경합으로 실행 중이다. 총괄의 후속 지시로 **검증 pending을 유지한 채 Step 3 구현·정적 점검을 선행**한다. Step 2 complete label이나 성공을 아직 기록하지 않는다. 추가 full image QC는 Backend 실행 종료 안내 뒤 수행한다.

- Step 2 실제 종료 확인: `/private/tmp/mat262-step2.log`, 36개 PASS, exit 0. FULL 제한/등록/원문 보존 후 metadata 검산/receipt/legacy 회귀를 통과했으며 이후 `mat262-full-page-membership` complete를 기록했다. Step 3 편집 label을 다시 활성화했다. 앞선 pending 기록은 당시 상태이며 현재 결과는 PASS다.

- Step 3 정적 보강: 나머지 페이지 목록 생성 전에 기존 Airflow `core.max_map_length`를 확인한다. 한도 초과를 잘라서 전달하지 않고 실패시킨다. Backend 기존 parser가 수용하는 빈 배열 `items:[]` 및 `items:{item:[]}`만 FULL의 명시 0건 구조로 수용한다. 누락/null/빈 문자열은 ingest 뒤 검산에서 실패한다.
- Step 3 첫 focused 실행: `/private/tmp/mat262-step3.log`, 46개 중 45개 PASS. 실제 생산 flow builder의 DAG.test runner/API/DB에서 단일·복수 page, mapping0, 0건 실패, 첫/mapped post 실패, pending reschedule/timeout, completion 응답 유실 재시도는 모두 통과했다. 유일한 실패는 graph 검사에서 `str(TriggerRule)`을 wire 문자열과 비교한 test 오류다. 별도 읽기 전용 graph probe에서 extra/missing edge가 모두 빈 집합임을 확인했고 test의 비교를 enum `.value`로 수정했다. 해당 수정의 최종 확인은 이어서 실행한 공식 QC 결과에 기록한다. 생산 graph·성공 조건은 이 진단에서 변경하지 않았다.

### 착수 당시 Backend 대조 기록

읽기 전용 확인 시점의 Backend HEAD는 `d4e603e545f7fb49ec4e36b226db7a3dc645554b`다. 참조 worktree의 `mate-api/src/main/java/kr/co/mate/mate_api/adapter/input/web/industry/request/IndustrySourcePayloadIngestRequest.kt`에는 아직 `syncRunId/pageNo`가 없고, `response/IndustrySourcePayloadIngestResponse.kt`에는 `syncRunId/pageNo/processingJobId/relationPublicationStatus`가 없다. 새 업종 sync-run DTO도 확인하지 못했다. 따라서 §3 기준의 합성 구현과 실제 MAT-260 wire 일치는 구분한다.

남은 대조는 등록의 requestParams shape/positive Long/명시 null, ingest echo와 current Job ID, GET·completion의 동일 DTO/페이지 등식/최종 집계, revision 변경 규칙, APPLIED 중복 응답 우선순위, 409 stale/current Job 경쟁 의미다. 기존 parser의 빈 구조 확인은 새 FULL DTO 검증 완료를 뜻하지 않는다. Backend 제품·plan·DB에는 수정이나 실행을 하지 않았다.

## 13. fixture 연동 전 구현 self-audit — 이력

이 절은 실제 Backend fixture가 준비되기 전 판정 이력이다. 후속 연동과 최신 최종 판정은 §14에 기록한다.

세 coding step의 코드 적용과 로컬 검증은 끝났다. **실제 MAT-260 wire 대조가 미해결 FAIL이므로 전체 구현 완료나 test workflow 인계를 선언하지 않는다.** 이는 Backend가 없는 상태에서 합성 구현을 먼저 수행하라는 승인 범위를 반영한 결과다. 독립 test/review와 최종 inspect는 별도 사용자 가시적 채팅의 소유다.

### 실행 결과

| 검증 | 실제 결과 |
| --- | --- |
| Step 1 — client/key/기존 Backend·remote logging | PASS — 71 tests. `/private/tmp/mat262-step1.log` |
| Step 2 — FULL membership/payload/key/client | PASS — 36 tests. `/private/tmp/mat262-step2.log` |
| Step 3 첫 focused — DAG/runtime/completion/pool/package/deployment | 46 tests 중 45 PASS, enum의 문자열 표현을 비교한 test 1 FAIL. 실제 graph의 extra/missing edge 없음. `.value` 비교로 보정한 뒤 아래 전체 검사에서 해당 검사는 PASS. `/private/tmp/mat262-step3.log` |
| 공식 `bash ops/ci/verify_image.sh` 1차 | 722 tests, 667.027초, 제품·DAG 검증 포함 721 PASS. `test_documented_compose_validation_is_quiet`의 plan 문구 1 FAIL로 launcher exit 1. `/private/tmp/mat262-official-qc.log` |
| 위 문서 실패 보정 뒤 관련 module | PASS — `python -m unittest tests.test_mat87_runtime_config -v`, 3 tests. 이미지의 계획에 quiet Compose 안내를 복원했으며 실제 `.env`/Compose 검증은 실행하지 않음. `/private/tmp/mat262-doc-validation.log` |
| 공식 script의 남은 runtime 검사 | PASS — 실제 entrypoint 출력 `3.2.1`, runtime inventory에서 tests/개발 설정 없음, UID 50000/root 소유/read-only 파일 확인. `/private/tmp/mat262-runtime-inventory.log` |
| 최종 소스 공식 전체 재실행 — 2026-10-07 | PASS — 총괄의 후속 요청에 따라 `bash ops/ci/verify_image.sh` 전체를 재실행. **722 tests 모두 PASS, unittest 502.912초, launcher exit 0**. 실제 entrypoint `3.2.1` 및 runtime inventory/파일 소유권·권한 확인까지 같은 실행에서 PASS. `/private/tmp/mat262-official-qc-rerun.log` |
| 경량 CI 및 exact allowlist | PASS — `ops/tests` 33 tests. 이후 신규 fixture까지 최종 파일 목록과 exact allowlist를 재대조했고 전체 검사의 packaging 검사도 PASS. `/private/tmp/mat262-ops-container.log` |
| 최종 diff 형식·범위 | PASS — `git diff --check`, 승인 파일 범위와 production 함수 주석 확인. HEAD/branch 변경 없음 |

공식 1차 실행 뒤 변경한 제품 코드는 없다. 당시 문서 보정은 관련 검사로 재검증하고 runtime 검사를 이어서 수행했으며, 그 시점에는 전체 launcher의 단일 성공 실행이 아니었다. 이후 2026-10-07 총괄이 현 최종 소스의 공식 전체 재검증을 명시 요청하여 위 재실행에서 **단일 exit 0**을 확인했다. 실행 전후 변경 파일 16개의 SHA-256을 대조해 검증 중 파일 변경이 없음을 확인했고, 이번 재개에서는 결과를 기록하는 이 계획만 수정했다. 이전 실패·집중 보정 기록은 이력으로 보존한다.

재개 시 implement launcher/refresh/check를 수행하고 기존 승인 범위의 strategy와 `mat262-official-qc-rerun` step을 기록한 뒤 편집 guard로 결과 기록을 보호했다. 별도 제품 수정·다른 repository build·실제 env/secret/원천·운영 DB 접근·원격 상태 변경은 하지 않았다. **실제 MAT-260 Backend wire 미대조 FAIL은 그대로 유지하며, 이 로컬 QC 성공은 전체 구현 완료나 독립 test/review 인계를 의미하지 않는다.** 실제 DTO 대조는 총괄의 후속 요청을 기다린다.

Focused 실행은 고정 Airflow 3.2.1/Python 3.13 verification 이미지에서 `network none`, read-only root, 임시 AIRFLOW_HOME/SQLite metadata DB, synthetic Backend URL/token으로 수행했다. DB migration을 먼저 했고 focused unittest 진입은 기존 logging 초기화 순환을 피하도록 `import airflow; import unittest; unittest.main(module=None)`를 사용했다. 실제 DAG.test는 성공 task 상태를 주입하지 않고 생산 flow의 task runner/Execution API/XCom/metadata DB를 실행했다. fixture만 retry delay/poke/timeout을 짧게 했으며 생산 schedule·trigger rule·성공 조건은 그대로 검사했다. 이는 실제 Backend 또는 scheduler/worker 배포 E2E 검증은 아니다.

### 필수 audit

| Area | 판정과 근거 |
| --- | --- |
| Approved contract | PASS(합성 계약) — 실제 dag/run key→FULL 등록→page membership→first receipt→나머지 전송→join→GET revision 고정→completion 경로를 `keys.py`, `sync_runtime.py`, `sync_flow.py`에서 구현. APPLIED·COMMITTED와 필수 최종 집계만 성공 |
| Scope | PASS — 아래 16개 파일만 변경/추가. 기존 미커밋 설계 plan을 보존하고 구현 근거를 추가. 다른 DAG·공통 client/Job·환경·Backend 제품·Linear·branch·commit·push·PR 변경 없음 |
| DAG graph | PASS — 10 tasks와 19 edges를 실제 DagBag에서 대조. 기존 6개 task ID 유지. first post/remaining plan/all mapped post가 join의 직접 upstream이며 `none_failed_min_one_success`, join XCom 없음. final leaf는 completion 하나. 실제 mapping0·복수 page·upstream 실패·reschedule·timeout·응답 유실 실행 근거 있음 |
| Responsibilities | PASS — DAG 선언, flow의 dependency/task 정책, runtime의 FULL·receipt·완료 정책, 전용 client의 HTTP/wire, payload module의 원문 metadata 검산으로 분리. 도메인 해석·Job 복구·publication/DB 쓰기는 Backend 소유 |
| Data boundary | FAIL(외부 대조 미완료) — §3 합성 wire의 envelope/ID/enum/count/echo, 원문·fetchedAt 보존과 compact receipt는 검증됨. 그러나 실제 Backend request/response에 신규 필드가 없고 sync-run DTO/contract test 대조 증거가 없어 실제 일치를 PASS로 판정할 수 없음 |
| Failure and recovery | PASS(합성) — 동일 producer/page key와 body 재전송, 고정 expectedRunRevision, 409/권한/404/잘못된 응답 영구 실패, pending 유한 대기, PARTIAL 접수와 최종 publication 구분, total0 성공 금지. 자동 force/rebase/reset 호출 없음 |
| Capacity and scheduling | PASS — KST 03:20/catchup=False/start date/기존 nara_api pool·2회 retry/backoff 유지. Backend 1회 retry, HTTP 최대30초/실행60초. reschedule 60초 poke와 30분/10분 timeout. rows≤999, 기존 mapping 한도를 목록 생성 전에 확인 |
| Configuration and security | PASS — 실제 env/secret/원천/운영 DB를 읽거나 호출하지 않음. runtime에서만 설정 해석. query/filter 포함 source URL 사전 거절. 공통 bounded HTTP 1MiB/HTTP200 재사용. 오류 자유문 미노출, 안전한 ID 기반 log context, collect 반환 로그 차단. import I/O spy와 fresh process package 검사 PASS |
| Function documentation | PASS — 아래 모든 신규/의미 변경 production 함수를 검토. task/client/runtime/key/metadata 경계에 역할 중심 한국어 docstring, 내부 검산 check에는 실패 이유 주석. 필요한 주석 생략 없음 |
| Maintainability | PASS — 업종 client 143줄, runtime 225줄, flow 83줄의 기존 경계 안에서 구현. 전역 framework/helper 변경이나 공고 DTO fallback 없음. legacy run 없는 payload helper와 key 계약은 기존 검사로 보존 |
| Validation integrity | PASS — 실제 production diff·graph·경계와 실제 runner 결과로 판정. 최초 enum 비교 오류는 검사 표현만 보정했고, 기존 문서 계약은 기대를 낮추지 않고 문구 복원 후 재검증. 1차 실패/집중 보정/별도 runtime 확인과 이후 공식 전체 재실행 722 PASS·exit 0을 구분해 기록. 재실행 전후 파일 내용 동일 확인 |
| Residual risk | PASS(명시) — 실제 wire/Backend terminal 멱등성은 미확인. 구 Backend 등록404는 실패하며 운영 호환 없음. Backend 선행 준비·별도 test/review/inspect·운영 전환 gate가 남음. 운영 변경/실수집/DB 보정/배포는 이번 검증의 대상이 아니므로 N/A |

### 함수 주석 검토 목록

- `backend/industry_master_client.py`: `require`, `integer`, `_enum`, `_request`, `register_sync_run`, `ingest_page`, `validate_run_state`, `fetch_sync_run`, `complete_sync_run` — 모두 한국어 역할 docstring.
- `industry_master/sync_runtime.py`: `_input_integer`, `_full_source_url`, `_backend_options`, `_backend_url`, `_call`, `build_collection_plan`, `register_industry_sync_run`, `collect_industry_master_page`, `build_remaining_page_plans`, `post_industry_source_payload`, `_check_delivered_state`, `fetch_industry_sync_readiness`, `complete_industry_sync_run`, 내부 `deliver/fetch/complete` — 모두 한국어 역할 docstring. mapping 한도에 이유 주석 추가.
- `industry_master/sync_flow.py`: `build_sync_flow`와 10개 task 함수 전부 한국어 역할 docstring.
- `nara/industry_payloads.py`: `collect_industry_master_source_payload`, `_metadata_integer`, `validate_full_industry_page` — 한국어 역할 docstring. 내부 `check`는 원문 미노출 이유 주석. 기존 의미가 바뀌지 않은 legacy helper는 수정하지 않음.
- `nara/keys.py`: `build_industry_producer_run_key`, `build_industry_sync_page_key` — 한국어 역할 docstring. DAG 파일의 변경은 description 한 줄이며 신규 함수 없음.

### 실제 변경 파일

- 제품: `components/mate_pipelines/backend/industry_master_client.py`(신규), `components/mate_pipelines/industry_master/sync_runtime.py`, `components/mate_pipelines/industry_master/sync_flow.py`, `components/mate_pipelines/nara/industry_payloads.py`, `components/mate_pipelines/nara/keys.py`, `dags/nara_industry_master_sync.py`.
- 검증: `tests/test_backend_industry_master_client.py`(신규), `tests/test_industry_master_sync_runtime.py`(신규), `tests/test_industry_master_completion_runtime.py`(신규), `tests/fixtures/industry_master_completion_runtime_dag.py`(신규), `tests/test_nara_industry_master_dag.py`, `tests/test_nara_window_and_keys.py`, `tests/test_component_package_loading.py`, `tests/test_deployment.py`.
- 패키징·기록: `.dockerignore`, `implementation_plan.md`.

Inspect 문서 영향 후보는 업종의 접수/PARTIAL/APPLIED 구분과 실제 실행 identity다. Wiki Update Check의 최종 판정과 장기 문서 변경은 inspect에 남긴다.

## 14. 실제 Backend wire fixture 연동 — 2026-10-07

총괄이 검증된 실제 Backend fixture를 전달하고 기존 승인 범위의 연속 구현으로 소비 검증·공식 전체 QC·최종 self-audit를 요청했다. 별도 재승인 없이 `implement` launcher/refresh/check, `mat262-industry-sync` strategy와 `mat262-actual-wire-fixture` step 승인 기록, edit guard를 실행했다. Backend 제품/설정/빌드/서버, 다른 채팅, branch/commit/push/PR/Linear는 변경하지 않는다.

- 원본: `/Users/sanghoon/Desktop/shoon/project/mate/.worktrees/mate-backend-prod-cicd/mate-api/src/test/resources/industry-sync/mat262-wire-contract.json`.
- 복사본: `tests/fixtures/mat262-wire-contract.json`. 마지막 빈 줄까지 포함한 22,904 bytes를 `apply_patch`로 보존했으며 양쪽 SHA256은 `1cce69abeca304fb57b2f1fb754720e9b93def0ebd200d574708b08b5c95487b`로 일치한다.
- Backend 기준 HEAD: `e9f2d94918a9c1cbcdba64c89941e5023284463c`. fixture 검증 당시 총괄 확인 source 목록 hash `6e235a2f34e5f444dff8d0f2a811a5d3a59f165635da032d65b3d35137378865`, diff hash `48d61dee5aed4a7bc9694bb476e4b5c6228bd1e0a217acd47787a8f1e95de89f`. 해당 HEAD에 모든 제품 변경이 commit됐다는 뜻은 아니며 최종 source hash/commit은 Backend 최종 QC 뒤 총괄이 보완한다.
- Backend 증거: `IndustryMasterSyncWireContractTest.actualHttpSerializationMatchesSharedFixture`, 실제 DB 상태 전이와 HTTP 직렬화를 대조한 **unittest 1개 / 응답 사례 19개**. 기존 XML을 읽어 tests=1, failures/errors/skipped=0, timestamp=`2026-10-07T07:44:52.459Z`를 확인했다. 이 채팅에서 Backend 검증을 재실행하지 않았다.
- 승인된 최소 변경: 기존 `tests/test_backend_industry_master_client.py`에 fixture 소비 검사 3개, JSON fixture, `.dockerignore`의 exact fixture 예외와 `tests/test_deployment.py`의 대응 목록, `tests/fixtures/.gitattributes`의 해당 JSON bytes 보존 속성, 이 계획의 근거 기록. 이번 연동에 따른 제품 코드 수정은 없다.
- 19개 사례 중 성공 13개와 오류 4개를 실제 Python client 경계에서 소비한다. 정상 public client 16개 사례와 unknown completion field 오류에 대한 공통 `_request` 1개 사례다. public completion 함수는 `force` 필드를 만들지 않는다. 개별 payload 조회 2개는 MAT-262가 호출하지 않는 Backend 관측 API라 N/A이며 client 검증 건수에 넣지 않는다.
- HTTP 호출만 fixture 응답으로 대체하고 production bounded transport/envelope/ID/count/state 검증을 실행한다. request body·인증·timeout·stream·응답 close와 원문 불변성도 검산한다. 응답 객체·상태·집계를 재작성하지 않는다. 400/401/409는 안전한 영구 오류이며 성공으로 받아들이지 않는다.
- focused: 고정 Airflow 3.2.1/Python 3.13 verification 이미지에서 `tests.test_backend_industry_master_client`와 exact packaging 검사 실행. 이후 `bash ops/ci/verify_image.sh` 전체를 실행한다. 기존 합성 DAG 실행 증거와 실제 Backend fixture 증거를 구분하며 운영 E2E로 주장하지 않는다.

### 연동 focused 결과

`tests.test_backend_industry_master_client` + `tests.test_deployment`: **23 tests / 12.989초 / 전부 PASS, exit 0**. 새 fixture unittest는 3개이며 그 안에서 성공 13개·오류 4개 사례를 소비했다. fixture 보존 19개와 실행한 tests 23개를 혼동하지 않는다. 로그: `/private/tmp/mat262-wire-focused.log`; 이미지 빌드 로그: `/private/tmp/mat262-wire-focused-build.log`. JSON의 마지막 빈 줄 1 byte가 최초 복사에서 빠졌으나 실행 전에 원본과 동일하게 복원하고 SHA256 일치를 확인했다. production 수정이나 기대값 완화는 없었다.

### 공식 전체 QC와 파일 무결성

`bash ops/ci/verify_image.sh`: **725 tests 모두 PASS, 551.384초, launcher exit 0**. skip/failure/error 없음. 실제 기본 entrypoint 출력 `3.2.1`, runtime inventory에서 tests/개발 설정 제외, UID 50000·root 파일 소유·쓰기 권한 제거까지 같은 실행에서 PASS. 로그: `/private/tmp/mat262-wire-official-qc.log`.

공식 검사 전후 기존 변경 파일 17개의 SHA256이 모두 동일하다. 검사 중 추가한 `tests/fixtures/.gitattributes`는 이 fixture 한 파일에만 `-text`를 지정하는 Git metadata이며 Docker exact context에 포함되지 않는다. 현재 호스트의 줄바꿈 자동 변환으로 이후 checkout에서 원본 bytes가 바뀌는 것을 막는다. `core.autocrlf=true/input/false` 세 설정에서 filtered/unfiltered Git blob이 동일함을 읽기 전용으로 확인했고 JSON SHA256도 원본과 일치했다. 전체 변경 범위는 기존 16개 + JSON + fixture 속성 파일 = 18개다. QC 뒤 변경은 이 계획의 결과 기록뿐이다.

검사는 고정 Airflow 3.2.1/Python 3.13 이미지, network none, read-only root, 임시 SQLite metadata DB, synthetic URL/token에서 수행했다. Backend 서버·빌드·운영 DB·Nara API를 호출하지 않았다. Backend 실제 DB/HTTP 검증, 이 저장소의 fixture replay, 합성 경계를 사용하는 실제 Airflow DAG runner 검증은 서로 다른 근거다. 운영 E2E 검증으로 확대하지 않는다.

### 최종 implementation self-audit

§13의 외부 wire 대조 미완료 FAIL은 아래 실제 fixture 소비 근거로 해소했다. 필수 12개 항목을 최종 production diff, 승인 계획, 실제 DAG graph와 실행 결과에 다시 대조했으며 **미해결 FAIL 없음**이다. 구현 완료 후 독립 test/review/inspect로 인계할 수 있다.

| Area | 최종 판정과 근거 |
| --- | --- |
| Approved contract | PASS — 실제 dag/run identity → FULL 등록 → 원문 page membership → compact receipt → 전체 전송 join → GET revision 고정 → completion을 구현. `keys.py`, `sync_runtime.py`, `sync_flow.py`와 725개 전체 검사에서 승인된 성공·실패 경계를 확인 |
| Scope | PASS — 최종 18개 파일은 §13 목록 + 공유 JSON/fixture 속성 파일. 이번 연동은 테스트·fixture 패키징·기록만 변경. 다른 DAG·공통 client·환경·Backend 제품·원격 상태 변경 없음 |
| DAG graph | PASS — `test_exact_graph_and_publication_only_leaf`가 10 tasks/19 edges, 기존 6개 ID, join의 직접 upstream/trigger rule, completion 단일 leaf를 검산. 실제 runner의 mapping0·다중 page·upstream 실패·reschedule·timeout·응답 유실 검사도 전체 QC에서 PASS |
| Responsibilities | PASS — DAG 선언, flow의 task 정책/dependency, runtime의 FULL/receipt/완료 정책, 전용 client의 transport/wire, payload의 metadata 검산으로 분리. Backend 도메인 처리·Job 복구·DB/publication 소유권 유지 |
| Data boundary | PASS — SHA 고정 실제 Backend fixture의 성공 13개·오류 4개를 생산 client 경계로 소비. 등록 query/명시 null, ingest membership/current Job/원문 재전송, GET 초기·처리중·PARTIAL·ready·APPLIED, completion/replay 집계가 일치. 기존 payload/key 검사는 원문/fetchedAt 불변성·pagination·compact XCom을 검산. 호출하지 않는 개별 payload GET 2개는 N/A |
| Failure and recovery | PASS — 실제 fixture 400/401/409는 안전한 영구 실패. 실제 APPLIED replay는 오래된 revision으로도 저장 집계를 동일 소비하며 PARTIAL 과거 실패 수를 지우지 않음. 전체 QC는 응답 유실 시 동일 body, bounded retry/wait, BLOCKED/terminal INCOMPLETE/total0 실패와 자동 rebase/force 없음도 검산 |
| Capacity and scheduling | PASS — KST 03:20/catchup=False, 기존 source pool·retry/backoff·priority 유지. Backend HTTP≤30초/실행60초, sensor reschedule·60초 poke·30분/10분 timeout. rows≤999와 목록 생성 전 mapping 한도 검사 유지 |
| Configuration and security | PASS — runtime 설정 해석과 URL query/인증정보 검산, 공통 bounded HTTP 1MiB/HTTP200, 고정 오류 문구·안전한 ID 로그 유지. 실제 DAG import I/O 방지 및 fresh process packaging 검사, runtime inventory 모두 PASS. fixture는 syntheticDataOnly이며 실제 secret/원문 환경값 없음 |
| Function documentation | PASS — §13 함수별 목록을 최종 source와 재대조. client 9개/runtime 16개/flow 11개 함수에 docstring 존재를 AST로 재확인하고 key·metadata helper의 한국어 역할/이유 주석을 읽어 확인. 이번 연동에서 production 함수 변경 없음 |
| Maintainability | PASS — 기존 모듈 경계와 143줄 client/225줄 runtime/83줄 flow 유지. 추가 framework나 DTO alias 없음. 기존 client 테스트 module에 fixture 소비 3개 검사만 추가하고 원본 JSON을 재작성하지 않음 |
| Validation integrity | PASS — Backend 1 test/19 응답 사례, Pipelines 새 fixture 3 tests/17 소비 사례, focused 전체 23 tests, 공식 전체 725 tests를 구분. 기대값 완화·성공 상태 주입·제품 수정 없이 실제 client 실행. 공식 단일 exit 0, 검사 대상 17개 파일 hash 불변, Git bytes 보존 속성 별도 확인 |
| Residual risk | PASS(명시) — fixture 검증 당시 Backend source/diff hash는 위에 기록. Backend 최종 source hash·commit과 최종 QC 보완은 총괄 소유. 독립 test/review/inspect와 Backend 선행 배포·실행 전환 gate가 남는다. 운영 E2E·실수집·배포·DB 보정은 승인 범위 밖으로 N/A이며 완료로 주장하지 않음 |

최종 `git diff --check`와 workflow check를 확인하고 `mat262-wire-final-qc` step을 완료한다. 장기 문서 영향 후보(접수/PARTIAL/APPLIED 구분·실제 실행 identity)의 Wiki Update Check 최종 판정은 inspect가 수행한다.

## 15. 독립 test workflow — 2026-10-07

총괄의 시작 gate 확인 뒤 별도 test 채팅에서 launcher/refresh/check 및 필수 세 skill을 직접 읽었다. Linear MAT-262의 goal/done_when/non_goals/allowed_files/risk_checks, 승인 계획, 기준 `cfd156f529fc4be0a6e2217ac3beca7285018d0f` 대비 실제 diff와 Backend 계약을 독립 대조한다. Linear는 In Progress이며 상단의 wire 미완료 설명은 §14와 총괄의 최신 인계보다 오래된 기록이다. 원격 상태 변경은 총괄 소유다.

기존 연속 승인을 적용한 matrix label은 `mat262-independent-contract-matrix`다. 제품 코드는 수정하지 않고 기존 테스트 3개 파일과 이 계획 안에서 실제 위험 공백만 보강한다. 기존 테스트의 기대값·skip·성공 기준은 완화하지 않는다.

### 독립 matrix와 실행 단위

| ID / 우선순위 | 반례·경계와 기대 결과 | 기존 근거와 이번 보강 | focused module |
| --- | --- | --- | --- |
| T1 / P0 | 실제 dag/run 누락은 실패, 같은 실행 retry 동일 key, 새 run 다른 key, 등록 응답 유실에도 같은 FULL body | key·DAG actual context 검사 유지, 등록 유실 재전송 추가 | `tests.test_nara_window_and_keys`, `tests.test_nara_industry_master_dag`, `tests.test_industry_master_sync_runtime` |
| T2 / P0 | FULL page1/rows≤999/무필터, 원문·fetchedAt 불변, total/page/rows/items 모순은 보존 후 실패 | 기존 원문·metadata·empty·legacy 회귀 및 mapping 한도 검사 유지 | `tests.test_industry_master_sync_runtime`, `tests.test_nara_industry_master_payloads` |
| T3 / P0 | mapping0은 join 실행, 첫/나머지 post·source·계획 생산자 실패는 join 및 final 성공 금지 | 실제 runner의 post 실패 검사에 source·계획 실패 추가 | `tests.test_industry_master_completion_runtime` |
| T4 / P0 | 모든 전송 성공이어도 GET missing/failed/BLOCKED/초기 null이면 completion 불가 | 실제 runner에서 전송2개 성공 뒤 Backend missing 응답 추가 | `tests.test_industry_master_completion_runtime` |
| T5 / P0 | readiness revision 고정, completion 유실 같은 body, 409 자동 GET/rebase/force 금지 | 기존 fixed revision·유실 검사 유지, 400/401/403/404/409의 단일 POST·GET 없음 명시 | `tests.test_industry_master_completion_runtime` |
| T6 / P0 | APPLIED+COMMITTED 및 최종 unresolved/deferred=0만 성공, 과거 PARTIAL 수는 보존, zero-total FULL 실패 | 실제 fixture와 synthetic 엄격 DTO/집계·terminal INCOMPLETE 검사 유지 | `tests.test_backend_industry_master_client`, `tests.test_industry_master_completion_runtime` |
| T7 / P1 | bool/string 수치·필드 누락·잘못된 identity/enum 거절, 명시 null과 미제공 구분 | ingest DTO 전체 필수 필드와 numeric 타입/상태 반례 보강 | `tests.test_backend_industry_master_client` |
| T8 / P1 | 408/429/5xx/network retry 분류, 실제 retry budget/대기 timeout 소진은 실패 | 기존 분류·readiness timeout 유지, 실제 completion 429 2회 소진 및 pending timeout 추가 | `tests.test_backend_industry_master_client`, `tests.test_industry_master_completion_runtime`, `tests.test_task_execution` |
| T9 / P1 | raw/secret 로그 금지, bounded Backend 응답/HTTP timeout, import I/O 없음, 기존 schedule/pool/Nara retry 유지 | 기존 로그·DAG·client·pool/package 검사를 독립 재실행 | `tests.test_remote_errors_and_logging`, `tests.test_nara_industry_master_dag`, `tests.test_nara_api_pool`, `tests.test_component_package_loading` |
| T10 / P1 | 실제 Backend fixture SHA·직렬화 근거, 해당 JSON만 Git bytes 보존, runtime 패키징 제외 | 원본/복사본 bytes·Backend source/diff hash·XML 직접 대조, Git 변환 별도 검사 | `tests.test_backend_industry_master_client`, `tests.test_deployment`, 별도 read-only hash 검사 |

### Backend 원본 증거 독립 확인

- fixture 원본과 복사본 모두 22,904 bytes, SHA256 `1cce69abeca304fb57b2f1fb754720e9b93def0ebd200d574708b08b5c95487b`. 총 19사례, Pipelines 성공13/오류4 소비, 개별 payload GET2는 N/A다.
- Backend HEAD `e9f2d94918a9c1cbcdba64c89941e5023284463c`. Backend plan의 산출법으로 changed+untracked production78 경로를 다시 계산해 source manifest SHA256 `6e235a2f34e5f444dff8d0f2a811a5d3a59f165635da032d65b3d35137378865`, diff SHA256 `48d61dee5aed4a7bc9694bb476e4b5c6228bd1e0a217acd47787a8f1e95de89f` 일치 확인. manifest 보존: `/private/tmp/mat262-independent-backend-source-manifest.json`.
- `IndustryMasterSyncWireContractTest.kt`를 직접 읽어 MockMvc→실제 controller/serializer, 공통 claim→handler/finalizer, DB의 APPLIED/관계/실패이력 assertion과 19사례 전체 대조를 확인했다. 현재 XML은 tests1/failures0/errors0/skipped0, timestamp `2026-10-07T07:48:52.056Z`, suite 65.976초다. 이는 §14가 읽은 이전 XML 시각과 구분한다. Backend build/test를 이 채팅에서 재실행하지 않았다.
- `tests/fixtures/.gitattributes`는 `mat262-wire-contract.json -text` 한 줄뿐이며 다른 fixture에는 기존 `text/eol=lf` 속성이 유지된다. `core.autocrlf=true/input/false` 각각 filtered/raw blob 일치를 직접 확인했다. 전역 Git 설정·기존 파일 변환 없음.

### 실행 기록

검증은 공식 고정 이미지의 network none/read-only/임시 SQLite와 synthetic URL/token만 사용했다. 당초 focused 후 공식 `bash ops/ci/verify_image.sh` 실행을 예정했으나, 아래 F1 발견 뒤 총괄의 명시 지시로 전체 QC를 시작하지 않았다. 시작 파일18개의 SHA 보존본은 `/private/tmp/mat262-independent-test-start-sha.json`이다. 제품6개 파일은 독립 검사 시작 이후 불변이다.

### Finding F1 — P1 / CI 전달 fixture 누락 — 독립 재검증으로 해소

**현재 판정: CLOSED / PASS — §17의 독립 재검증으로 해소.** 아래는 최초 실패 당시의 증거이며 과거 결과를 보존한다.

**최초 판정: FAIL, 제품 수정 미수행.** `.dockerignore:205`에 추가한 `tests/fixtures/mat262-wire-contract.json`은 `ops/ci/runtime_context.py:14`의 `FIXED_INPUTS`에 없고, `allowed_input`(:49–53)의 Python 파일 정규식에도 맞지 않는다. 실제 Git inventory에는 fixture가 있으며, 두 입력 집합의 차이는 정확히 이 JSON 한 파일이다. 따라서 `.github/workflows/ci.yml:45`의 경량 CI 검사 `WorkflowContractTests.test_dockerignore_is_an_exact_file_allowlist_matching_build_inputs`가 실패한다. 이 검사를 건너뛰더라도 같은 workflow :78의 `runtime_context.py prepare`→`committed_inputs`(:64 이후)는 이 fixture를 검증 입력 bundle에서 제외한다. 로컬 Docker build 성공만으로 검증·게시 입력의 동일성을 입증할 수 없다.

기대 계약은 Docker verification과 검증된 CI 전달 입력이 동일한 정확한 파일 목록을 갖는 것이다. 전역 JSON/디렉터리 허용 확대는 필요하지 않으며 이 test 채팅은 `ops/ci/runtime_context.py`를 수정할 승인이 없다. 총괄의 2026-10-07 후속 지시에 따라 진행 중 focused 검증을 마치고 결과/보강 diff/finding을 인계한다. **F1 미해결 상태에서 공식 전체 QC를 반복 실행하지 않는다.** 이는 테스트 성공 또는 finding 해소 판정이 아니다.

최소 재현(추가 의존성·외부 호출 없음):

```bash
python3 - <<'PY'
from pathlib import Path
from ops.ci.runtime_context import allowed_input
fixture = 'tests/fixtures/mat262-wire-contract.json'
print(Path(fixture).is_file())
print('!' + fixture in Path('.dockerignore').read_text().splitlines())
print(allowed_input(fixture))
PY
```

실제 출력은 `True / True / False`다. 재현 로그 `/private/tmp/mat262-independent-ci-finding.log`, 실제 목록 차이 `/private/tmp/mat262-independent-ci-input-manifest.json`.

기존 단일 검사의 독립 재현 명령(아래 이미지는 이 채팅이 공식 Dockerfile verification target으로 만든 동일 소스 이미지):

```bash
docker run --rm --pull never --network none --read-only \
  --tmpfs /tmp:rw,nosuid,size=128m --cap-drop ALL --security-opt no-new-privileges \
  --mount type=bind,src=/Users/sanghoon/Desktop/shoon/project/mate/mate-pipelines,dst=/workspace,readonly \
  -w /workspace -e AIRFLOW_HOME=/tmp/airflow -e PYTHONDONTWRITEBYTECODE=1 \
  --entrypoint python mate-pipelines:mat262-independent-verification \
  -m unittest ops.tests.test_ci_contract.WorkflowContractTests.test_dockerignore_is_an_exact_file_allowlist_matching_build_inputs -v
```

진단 가설은 ① CI exact allowlist 누락 ② untracked fixture가 Git 목록에 빠짐 ③ 줄바꿈/경로 불일치 순서였다. 직접 `allowed_input=False`와 실제 manifest의 단일 차이로 ① 확인, Git inventory 포함과 exact bytes/SHA·checkout 확인으로 ②③ 제외. 테스트 기대값/fixture 내용/allowlist를 우회하지 않았다.

### 환경 실패의 분리

- 호스트 Python3.14 경량 검사: loader 1 ERROR, `ModuleNotFoundError: yaml`; 제품 테스트가 실행되기 전 의존성 실패. `/private/tmp/mat262-independent-ops.log`. 설치·환경 변경 없음.
- 동일 검증 이미지에서 경량33 검사: 32.009초, failure assertion8, error/skip0. 1개는 위 F1이다. 나머지7은 합성 sudo/docker 대체 스크립트가 해당 amd64 컨테이너 환경에서 실행되지 않아 실제 image 내부 명령으로 빠진 환경 실패다(2 sudo assertion + 5 stage subtest). 임시 합성 스크립트 직접 실행 exit127 및 command lookup이 `/bin/sudo`로 빠지는 최소 확인을 수행했다. 네트워크·Docker socket·권한 상승은 차단되어 있었으며 운영 작업은 수행되지 않았다. `/private/tmp/mat262-independent-ops-container.log`. 이 실패를 제품 결함7개나 경량33 PASS로 기록하지 않는다.
- YAML이 없는 다른 기존 Python 런타임도 확인했으나 추가 설치하지 않았다. F1은 위 단일 검사로 환경 실패와 별도 재현한다.

### 독립 실행 최종 결과와 총괄 인계

| 검사 | 결과 / 로그 |
| --- | --- |
| 위 matrix의 focused 11 modules | **PASS — 100 tests, 473.607초, failure/error/skip0, exit0.** `/private/tmp/mat262-independent-focused.log` |
| 실제 Backend fixture replay | 위 100개에 포함된 기존3 unittest에서 성공13/오류4 응답 소비 PASS. fixture19사례와 실행 unittest 수는 구분한다. 개별 payload GET2 N/A |
| CI exact 입력 목록 단일 검사 | **FAIL — 1 test, 0.147초, failure1/error0/skip0, exit1.** `/private/tmp/mat262-independent-ci-minimal.log` |
| 실제 파일 집합 대조 | Docker202 / CI201, Docker에만 `tests/fixtures/mat262-wire-contract.json` 존재, CI에만 있는 경로 없음. `/private/tmp/mat262-independent-ci-input-manifest.json` |
| Git checkout bytes | **PASS** — 임시 repository의 실제 `checkout-index`에서 core.autocrlf true/input/false 모두 지정 fixture SHA 유지. current repository Git 변경/commit 없음. `/private/tmp/mat262-independent-fixture-checkout.log`. Backend의 해당 exact 경로에도 `-text`임을 직접 확인 |
| 공식 전체 QC | **미실행** — F1 잔존 상태에서 반복 실행하지 말라는 총괄의 지시 적용. 이전 구현 채팅의725 PASS를 독립 최종 소스 검증으로 재사용하지 않음 |
| diff·workflow·파일 무결성 | PASS — `git diff --check`, workflow check. 시작 대비 제품6개 SHA 불변. 독립 변경은 아래 테스트3개와 이 계획뿐 |

최초 Matrix 판정(F1 수정 전): **T1–T9 PASS**, **T10은 fixture 출처/바이트 보존 PASS, CI 전달 경계 FAIL(F1)**. 당시에는 독립 test 단계의 전체 PASS 또는 review/inspect readiness를 의미하지 않았다. 당시 미해결 finding F1과 경량 검사 환경 실패7개의 해소 여부는 §17에서 독립 확인했다. **현재 Matrix는 T1–T10 PASS, 미해결 FAIL 없음, 독립 test gate PASS**다. Review 및 inspect의 별도 판정을 대신하지 않는다.

집중 검사 재현 명령:

```bash
docker buildx build --platform linux/amd64 --network=none --load \
  --target verification --tag mate-pipelines:mat262-independent-verification .
docker run --rm --pull never --network none --read-only \
  --tmpfs /tmp:rw,nosuid,size=1g --cap-drop ALL --security-opt no-new-privileges \
  -e AIRFLOW_HOME=/tmp/airflow \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow/airflow.db \
  -e MATE_RUNTIME_IMAGE_QC=1 -e MATE_BACKEND_BASE_URL=http://backend.test \
  -e MATE_BACKEND_INGESTION_TOKEN=test-token \
  --entrypoint /bin/bash mate-pipelines:mat262-independent-verification -euc \
  'airflow db migrate >/tmp/migration.log 2>&1 || { tail -n 35 /tmp/migration.log; exit 1; }; python -c "import airflow; import unittest; unittest.main(module=None)" tests.test_backend_industry_master_client tests.test_industry_master_sync_runtime tests.test_industry_master_completion_runtime tests.test_nara_industry_master_dag tests.test_nara_industry_master_payloads tests.test_nara_window_and_keys tests.test_nara_api_pool tests.test_component_package_loading tests.test_deployment tests.test_remote_errors_and_logging tests.test_task_execution -v'
```

빌드 로그는 `/private/tmp/mat262-independent-focused-build.log`다. 초기 sandbox Docker socket 접근은 거절됐고 승인된 동일 격리 빌드를 권한 검토 경로로 재실행해 성공했다. 독립 test 기록을 plan에 쓰기 전 빌드한 이미지이므로 image의 계획은 §15 추가 전 상태였으나 검사 대상 제품·테스트·fixture는 실행 후 SHA로 불변 확인했다. 계획 문서까지 포함한 최종 전체 검사는 아래 후속 gate에 남긴다.

이번 보강 diff(새 test method3개, 기존 assertion 확장; 성공 사례 복제 없음):

- `tests/test_industry_master_sync_runtime.py:88`: 실제 run key의 등록 응답 유실 시 같은 FULL 요청/plan으로 재전송하며 수집을 호출하지 않는 검사 추가.
- `tests/test_backend_industry_master_client.py:200`: 기존 ingest 검사를 확장해 PARTIAL/PROCESSING/UNKNOWN, 잘못된 publication/duplicate, 모든 필수 필드 누락과 bool/string/음수/null 수치를 거절하는지 검산.
- `tests/test_industry_master_completion_runtime.py:65`: 계약 HTTP 오류의 단일 POST 및 GET/rebase 없음 명시. 기존 실제 runner failure 시나리오에 원천 page와 계획 생산자 오류 주입을 추가해 join/GET/completion 차단 확인. :197의 전송 성공 뒤 Backend missing, :206의 completion429 정확히2회 소진·pending timeout을 새 검사2개로 추가. :88 이후 합성 evidence는 source page 호출도 기록하며 성공 task 상태를 주입하지 않는다.
- `implementation_plan.md` §15: 독립 matrix/원본 증거/실패 분류/명령/결과 기록.

총괄 후속: F1의 정확한 fixture 전달 경계 수정을 구현 채팅에서 수행한 뒤 **같은 test 채팅에서** 실제 수정 diff와 CI 단일 검사·경량33개를 재검증한다. 이후 필요 focused와 공식 inspect full-suite `bash ops/ci/verify_image.sh`를 현재 최종 소스 기준으로 실행한다. 전역 allowlist 확대·환경 설정·Backend 제품 수정·운영 Airflow/DB/Nara 호출·branch/commit/push/PR/Linear 변경·다른 채팅 메시지는 이 test 단계에서 수행하지 않았다. 실제 Backend 배포 E2E와 운영 전환은 N/A다.

## 16. F1 CI fixture 전달 보완 — 구현 재개

총괄은 독립 test의 F1/P1을 구현 workflow로 반환하고 `ops/ci/runtime_context.py`, `ops/tests/test_ci_contract.py`를 이 exact fixture 전달 수정에 한하여 Linear allowed_files에 추가했다고 전달했다. 기존 MAT-262 연동·패키징의 연속 승인에 따라 `implement` launcher/refresh/check, strategy `mat262-ci-fixture-delivery`, step `mat262-f1-exact-fixture-input`, edit guard를 실행했다. §15와 독립 test의 세 파일은 수정하지 않는다.

### 추가 전략과 재현

- 결과: Docker와 CI 전달 입력을 같은 202개 exact 경로로 맞추고, 공유 fixture bytes가 committed input→bundle→manifest 검증을 통과하도록 한다.
- 변경 파일: `ops/ci/runtime_context.py`의 `FIXED_INPUTS` 한 경로, `ops/tests/test_ci_contract.py`의 회귀 4개, 이 계획의 기록만. allowed_input 정규식·manifest/commit/identity 검사·deploy/runner/secret 계약은 변경하지 않는다.
- 가설 순위: ① CI exact allowlist 누락 ② untracked fixture가 Git inventory에서 제외 ③ 경로/줄바꿈 불일치. 변경 전 검사에서 Docker202/CI201, 차이는 JSON 한 경로이고 Git inventory에는 존재하지만 allowed_input=False임을 확인해 ①로 좁혔다. `[DEBUG-F1]` 계측은 명령 출력만 사용했으며 제품 debug 코드는 추가하지 않았다.
- 환경: 기존 호스트 Python3.11로 `/private/tmp/mat262-ci-f1-venv`를 만들고 저장소 `ops/requirements-ci.txt`를 `pip install --require-hashes`로 적용했다. PyYAML6.0.3만 임시 환경에 설치했고 전역·다른 repository 환경은 변경하지 않았다. 설치 로그 `/private/tmp/mat262-f1-env.log`. 공식 CI와 같은 Python3.11을 사용해 독립 test의 호스트 yaml 누락·amd64 합성 executable 실패를 분리한다.
- 변경 전 F1 단일 검사: **1 test, failure1, 0.036초, exit1**. `!tests/fixtures/mat262-wire-contract.json`이 expected에 없는 실제 실패를 재현했다. `/private/tmp/mat262-f1-before.log`.
- 회귀: 실제 SHA 고정 JSON의 임시 Git commit/bundle 왕복·manifest hash, 다른 JSON/인증 파일/유사 경로 배제 및 bundle 주입 거절, 전달 fixture 누락/변조 거절, 필수 committed fixture 누락 거절. temp fixture repository 안의 합성 commit만 사용하며 현재 저장소에는 commit하지 않는다.
- 검증 순서: F1 단일 검사 → 신규 ContextContractTests 4개 → 전체 경량 CI → 실제 Git inventory/Docker allowlist의 exact 집합 대조 → 공식 `bash ops/ci/verify_image.sh` → self-audit/최종 hash. 모든 결과는 실제 실행 뒤 기록한다.

### F1 보완 실행 결과

| 검사 | 실제 결과 |
| --- | --- |
| F1 기존 단일 검사 | PASS — 1 test, 0.023초, exit0. `/private/tmp/mat262-f1-after.log` |
| F1 + 신규 bundle 경계 회귀4 | PASS — 5 tests, 7.784초, failure/error/skip0, exit0. `/private/tmp/mat262-f1-focused.log` |
| 전체 경량 CI | PASS — 기존33 + 신규4 = **37 tests**, 21.229초, failure/error/skip0, exit0. `PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat262-ci-f1-venv/bin/python -m unittest discover -s ops/tests -p 'test_*.py' -v`. `/private/tmp/mat262-f1-lightweight.log` |
| 실제 exact bundle 입력 | PASS — Docker202 / CI202 / bundle202, 차이 없음. 현재 허용 입력만 복사한 임시 Git snapshot을 새로 checkout한 뒤 실제 `runtime_context.prepare`와 `validate` 실행. 202개 bytes 모두 verified checkout과 동일, 공유 fixture SHA 원본과 일치. `/private/tmp/mat262-f1-bundle-clean-checkout.log` |

환경은 Python3.11.9/PyYAML6.0.3이다. 기존33개 검사의 기대값을 바꾸지 않고 실제 명령 계약 검사까지 통과했으며, §15에서 분리한 yaml 누락·amd64 합성 executable 실패7개를 이번 정상 호스트 환경의 실패나 skip으로 숨기지 않았다. Infra 환경은 사용하지 않았다.

실제 bundle probe의 최초 raw 파일 복사와 같은 작업 디렉터리의 checkout-index 시도는 `Build input changed after verification`으로 거절됐다. 세 진단 가설(줄바꿈 정규화, 복사 중 변경, 기타 Git 변환) 중 `tests/test_nara_industry_master_payloads.py` 한 파일의 CRLF→LF 차이만 계측으로 확인했다. CI와 같은 **새 checkout**을 만든 뒤 같은 검증기를 통과했다. 원본 파일을 포맷하거나 검증기·manifest를 완화하지 않았고 최종 probe에는 debug 계측을 제거했다. 실패·계측 로그는 `/private/tmp/mat262-f1-bundle-check.log`, `/private/tmp/mat262-f1-bundle-diagnostic.log`, `/private/tmp/mat262-f1-bundle-final.log`에 보존한다. 임시 검사 스크립트는 `/private/tmp/mat262-f1-bundle-check.py`이며 fixture repository 밖에는 Git 변경을 하지 않는다.

### 최종 전체 QC·보존 확인

`bash ops/ci/verify_image.sh`를 독립 test 보강과 F1 수정을 포함한 최종 scope에서 직접 실행했다. **728 tests / 519.253초 / failure/error/skip0 / launcher exit0**. 실제 기본 entrypoint `3.2.1`과 runtime inventory의 tests·개발 설정 제외, UID/소유권/쓰기 권한 검사도 같은 실행에서 PASS. `/private/tmp/mat262-f1-official-qc.log`. Docker 전체728과 호스트 경량37은 별도 suite이며 개수를 합치거나 이전725 PASS를 재사용하지 않는다.

전체 QC 시작·종료 시 변경 파일20개의 SHA256은 모두 동일했다. 재개 시점에 있던 18개 파일 중 plan을 제외한 17개는 모두 불변이며, 독립 test가 보강한 테스트3개와 기존 DAG/client 제품6개도 그대로다. §15는 기존 전체 문구를 보존하고 §16만 뒤에 추가했다. 이 단계의 실제 diff는 `ops/ci/runtime_context.py` **2줄 추가**, `ops/tests/test_ci_contract.py` **69줄 추가**, plan §16 기록이다. 전역 입력 패턴·기존 assertion·manifest/commit 검사는 바꾸지 않았다.

QC 뒤에는 이 결과 기록만 plan에 반영한다. 최종 문서까지 포함한 202개 exact bundle을 같은 clean-checkout probe로 다시 확인하고 `/private/tmp/mat262-f1-bundle-clean-checkout.log`에 최신 결과를 남긴다. 최종 변경 파일20개와 branch/HEAD의 해시 목록은 `/private/tmp/mat262-f1-final-sha256.json`에 보존한다. 임시 가상환경은 다음 독립 test 채팅의 재현에도 사용할 수 있으며 root의 Infra 가상환경은 사용하지 않았다.

### F1 보완 후 implementation self-audit

아래는 이번 구현자가 최종 diff·실행 결과를 근거로 판정한 audit다. **F1 구현 수정·자체 검증 완료, 미해결 implementation FAIL 없음**. §15의 독립 test 전체 FAIL 판정을 이 채팅이 임의로 덮어쓰지 않는다. 총괄이 동일 독립 test 채팅으로 재검증을 연결한 뒤 그 단계의 최종 판정을 갱신한다.

| Area | 최종 판정과 근거 |
| --- | --- |
| Approved contract | PASS — 승인된 공유 fixture 전달 누락만 수정. 고정 JSON이 Docker/CI/bundle의 동일 202개 입력에 포함되고 실제 prepare/validate를 통과. 기존 FULL→APPLIED 계약은 전체728에서 재검증 |
| Scope | PASS — 총괄이 추가 승인한 `ops/ci/runtime_context.py`, `ops/tests/test_ci_contract.py`와 plan §16만 이번에 편집. 독립 test3파일·§15 및 기존 제품 파일 SHA 불변. Backend/운영/원격 상태 변경 없음 |
| DAG graph | PASS — DAG/flow diff 추가 없음. 기존10 tasks/19 edges·join·completion leaf와 독립 보강의 원천/계획 실패·전송 후 누락·completion429 소진/timeout을 최종 전체728에서 검산 |
| Responsibilities | PASS — CI 입력 전달 책임은 runtime_context, 입력 경계 검증은 ops/tests에 유지. DAG/Task/client 및 Backend 도메인·DB 책임을 변경하지 않음 |
| Data boundary | PASS — SHA 고정 원본 fixture bytes가 임시 commit→새 checkout→bundle→manifest 검증을 통과. 기존 실제 wire 소비13성공/4오류 및 raw/pagination/XCom 검사는 전체728에 포함. 미사용 payload 조회2는 N/A |
| Failure and recovery | PASS — 필수 committed fixture 누락은 bundle 생성 전 실패, 전달 뒤 누락/변조/추가 입력은 validate 실패. 기존 task retry·fixed revision·APPLIED replay·terminal 실패 계약도 전체 QC 유지 |
| Capacity and scheduling | PASS — source Pool/retry/backoff·mapping 한도·sensor timeout/reschedule·schedule/catchup 변경 없음. 기존 DAG 정책과 실행 검사가 최종 전체 QC에서 PASS |
| Configuration and security | PASS — exact JSON 한 경로만 추가. unknown JSON/credentials.json/.docker/config.json/token.pem/유사 경로/경로 우회는 거절. 정규식·secret 제외·manifest·source identity·symlink 검사와 deploy/runner 설정 그대로. 경량37 failure/error/skip0 |
| Function documentation | PASS — 신규 production 함수 없음. `FIXED_INPUTS`의 이유를 한국어 주석으로 명시하고 해당 집합을 사용하는 `allowed_input`, `committed_inputs`, `prepare`, `validate`의 기존 역할 docstring과 구현을 재검토. 기존 제품 함수 주석은 불변 |
| Maintainability | PASS — production 변경은 기존 set의 한 경로와 주석2줄. 별도 입력 확장 framework·glob·JSON 일반 허용 없음. 기존 ContextContractTests의 임시 Git/prepare/validate pattern으로 실제 경계 회귀4개 추가 |
| Validation integrity | PASS — 변경 전 F1 단일 실패를 재현하고 변경 후1 PASS, focused5 PASS, 전체 경량37 PASS, exact bundle202 PASS, 공식 전체728 PASS 확인. 호스트 의존성·amd64 실행·raw copy 줄바꿈 환경 문제와 제품 결과를 구분. 실패 로그 보존, 기존 assertion/skip 완화 없음, QC 중20파일 SHA 불변 |
| Residual risk | PASS(명시) — 같은 독립 test 채팅의 F1 재검증·전체 판정 갱신, 이후 review/inspect와 commit/PR은 총괄 소유. 이번 결과는 독립 test 전체 PASS나 운영 배포 준비 완료를 뜻하지 않는다. 실제 Backend/Nara/운영 DB·배포 E2E는 N/A. 현재 dirty checkout 자체를 게시용 prepare에 넣지 않고 임시 committed snapshot의 새 checkout으로 경계를 검증 |

최종 `git diff --check`와 workflow check, fixture SHA·보존 hash를 확인한 뒤 `mat262-f1-final-qc` step을 완료한다. Wiki Update Check 최종 판정은 기존대로 inspect가 수행한다.

## 17. F1 Closure — 같은 test 채팅의 독립 재검증

2026-10-07 총괄이 구현 채팅 idle 및 §16 보완 완료를 전달하여 같은 독립 test 채팅에서 재개했다. `test` launcher/refresh/check, 기존 필수 skill 계약과 실제 두 파일 diff를 확인하고 기존 연속 승인 아래 matrix label `mat262-independent-f1-closure`로 검증했다. 이번 재개에서 repository 편집은 §15 판정 갱신과 이 §17 기록뿐이다. 제품·테스트 코드는 수정하지 않았다.

### 실제 diff와 기존 증거의 유효성

- `ops/ci/runtime_context.py`는 `FIXED_INPUTS`에 공유 fixture exact 경로와 한국어 이유 주석을 넣은 **2줄 추가**뿐이다. 허용 정규식, source identity, commit/worktree bytes 대조, symlink, manifest, prepare/validate 검사는 그대로다. `REQUIRED_INPUTS`에도 기존 집합 합성으로 포함되어 누락 시 거절된다.
- `ops/tests/test_ci_contract.py`는 **69줄 추가 / 새 검사4개**다. 실제 fixture SHA/bytes 왕복, 다른 JSON·credentials·유사/우회 경로 배제, bundle의 필수 fixture 누락/변조 거절, committed fixture 누락 시 생성 전 거절을 확인한다. 기존 assertion·skip·성공 기준 완화가 없다.
- 인계 manifest `/private/tmp/mat262-f1-final-sha256.json` 자체 SHA256을 직접 계산해 `86bfa9a4b11ce9269e56cbbb150e229381c19479f6653ba23b59f22975aae8fd`와 일치했고, 명시된 **20개 파일 모두** 현재 bytes 해시와 일치했다.
- 이전 독립 검사의 `/private/tmp/mat262-independent-test-end-sha.json`과도 별도로 대조했다. 이전18경로 중 plan을 제외한 **17경로 전부 불변**이며 제품6개·보강 테스트3개·공유 fixture·DAG runtime fixture·Git 속성·패키징 파일을 포함한다. 따라서 이 채팅이 직접 수행한 focused100 PASS/473.607초 근거를 유지하며 목적 없이 재실행하지 않았다. Branch와 HEAD도 동일하다.
- 무결성 로그: `/private/tmp/mat262-independent-f1-integrity.log`. 구현자가 보고한728 PASS·37 PASS·bundle PASS를 이번 독립 실행 결과로 복사하지 않았다.

### 독립 실행 결과

| 대상 | 독립 결과와 근거 |
| --- | --- |
| F1 기존 단일 검사 | **PASS — 1 test / 0.060초 / failure0/error0/skip0 / exit0**. `/private/tmp/mat262-independent-f1-closure-single.log` |
| 전체 경량 CI | **PASS — 37 tests / 21.711초 / failure0/error0/skip0 / exit0**. `/private/tmp/mat262-independent-f1-closure-lightweight.log`. 기존33 및 신규4를 모두 실행했으며 이전 환경 실패7개도 같은 정상 호스트 실행에서 통과 |
| 실제 현재 파일→임시 commit→fresh checkout→prepare/validate | **PASS — Docker202 / CI202 / actual bundle202, 정확한 경로 집합 동일**. 202개 파일 모두 verified checkout bytes 및 manifest SHA 일치. `/private/tmp/mat262-independent-f1-bundle.log` |
| 실제 fixture bytes | **PASS — 22,904 bytes 및 SHA256 `1cce69abeca304fb57b2f1fb754720e9b93def0ebd200d574708b08b5c95487b` 유지**. JSON 한 경로에 `text: unset`인 source Git 속성을 확인. 속성 파일 자체는 CI bundle에서 제외 |
| 실제 bundle 반례 | **PASS — 실제 JSON 삭제, 1 byte 변조, synthetic credentials 경로 추가는 validate 거절**. 복원 후 같은 bundle validate 성공. source 임시 commit에서 필수 JSON을 제거하면 prepare가 bundle 생성 전에 실패 |
| 기존 focused100 | **PASS 유지 / 이번 재실행 없음** — 위 입력 불변 근거로 이전 동일 채팅 실행을 유지. 변경된 CI 전달 경계만 이번에 새로 검증 |
| 공식 full suite | **이번 독립 test 재실행 없음**. 총괄 inspect의 `bash ops/ci/verify_image.sh`는 별도 gate. §16의 구현자728 PASS를 독립 full-suite 결과로 주장하지 않음 |

경량 실행은 기존 `/private/tmp/mat262-ci-f1-venv/bin/python`의 Python3.11.9/PyYAML6.0.3을 재사용했고 전역·다른 repository 의존성을 변경하지 않았다. 정확한 명령:

```bash
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat262-ci-f1-venv/bin/python -m unittest \
  ops.tests.test_ci_contract.WorkflowContractTests.test_dockerignore_is_an_exact_file_allowlist_matching_build_inputs -v
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat262-ci-f1-venv/bin/python -m unittest \
  discover -s ops/tests -p 'test_*.py' -v
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat262-ci-f1-venv/bin/python \
  /private/tmp/mat262-independent-f1-bundle-probe.py
```

실제 bundle 검사는 구현자의 probe를 읽되 별도 스크립트를 작성해 실행했다. 현재 Git inventory의 허용202개와 fixture 전달 속성만 임시 repository로 복사하고, 임시 commit을 **새 checkout**으로 꺼낸 후 기존 production `prepare`/`validate`를 그대로 호출했다. 임시 repository 안의 합성 commit만 사용했으며 현재 저장소의 branch/index/commit은 변경하지 않았다. 원래 작업 트리에서 CRLF인 `tests/test_nara_industry_master_payloads.py`만 fresh checkout에서 기존 `*.py text eol=lf`에 따라 LF가 됐고, 이 차이를 직접 확인했다. 원본 포맷이나 검증기를 완화하지 않았다.

Bundle manifest는 `/private/tmp/mat262-independent-f1-bundle-manifest.json`에 보존했다. 이 manifest의 plan은 이번 §15/§17 결과 기록 전 내용이며, 검사 뒤에는 계획 문서만 갱신했다. 제품/테스트/fixture/CI 파일의 실행 전후 불변과 최종 문서의 diff check는 별도로 확인한다. 따라서 문서 기록 이후 최종 source 전체 QC의 소유권은 여전히 inspect에 있다.

### 최종 독립 test gate

**F1/P1: CLOSED / PASS. T1–T10: PASS. 미해결 FAIL 0건. 독립 test gate: PASS, review 인계 가능.** T1–T9는 이전 직접 실행100개와 입력 불변 확인으로 유지하고, T10의 미완료였던 CI 전달은 이번 단일·경량37·actual bundle 검증으로 해소했다. 새 제품 finding은 없다.

후속 review/inspect의 독립 판단, 공식 full QC, Wiki Update Check, commit/push/PR/Linear 및 운영 전환은 총괄 소유다. Backend build/Gradle·운영 Airflow/DB·실제 Nara 호출·배포 E2E는 이번 독립 test 범위 밖 N/A이며 수행하지 않았다.

## 18. 독립 review — 2026-10-07

별도 review 채팅에서 launcher→refresh-rules→check 및 `pipeline-conventions-check`, `pipeline-test-planner`, `diagnose`를 직접 읽고 수행했다. Linear MAT-262의 최신 실행 계약과 §3–10/§15–17, base `cfd156f529fc4be0a6e2217ac3beca7285018d0f` 대비 최종 미커밋 20경로, 실제 Backend DTO·인증·shared wire test를 근거로 판단했다. 구현/test의 PASS 자체를 정답으로 사용하지 않았다. branch는 `codex/MAT-262-industry-sync-completion`, HEAD는 base와 같다.

**Pipelines review gate: PASS. 신규 actionable finding 0건, 미해결 P0/P1 0건. 기존 F1/P1은 CLOSED를 유지한다. 총괄 inspect로 인계 가능하며 운영 release 승인은 아니다.** 이 채팅의 저장소 편집은 기존 연속 승인 아래 `mat262-independent-review-record` label과 edit guard를 거친 이 §18 기록뿐이다. 제품·테스트·fixture·CI 코드와 §15–17은 수정하지 않았다.

### Finding 처리표

| ID / severity | 재현 조건·영향과 위치 | 처리 / 독립 review 결론 |
| --- | --- | --- |
| 기존 F1 / P1 | Docker에 공유 JSON이 있지만 CI exact 입력에는 없을 때 경량 검사 실패 및 prepare bundle 누락. 최초 위치는 §15, 수정 위치는 `ops/ci/runtime_context.py:18`, 대응 회귀는 `ops/tests/test_ci_contract.py:396` | 반영 / CLOSED. exact 경로 한 개와 이유 주석만 추가됨. REQUIRED_INPUTS에도 포함. 이번 review의 관련5검사 PASS, §17 actual fresh-checkout→prepare/validate의202경로 및 누락·변조·credentials 반례 로그 확인. 입력 패턴·source identity·commit/bytes·manifest·symlink 검사를 완화하지 않음 |
| 신규 finding | 네 관점의 실제 diff·실행 결과 대조 | 없음. 수정 권고나 구현 복귀 요구 없음. Backend 별도 review finding을 Pipelines finding으로 중복 등록하지 않음 |

### 책임과 계약별 독립 결론

| 계약 / 위험 | 결론·실제 근거 |
| --- | --- |
| DAG 선언·flow·runtime·client·parser/key 책임 | PASS — `dags/nara_industry_master_sync.py:14`는 선언, `sync_flow.py:11`은 task 정책/edge, `sync_runtime.py:80` 이후는 입력/전송/완료 정책, `backend/industry_master_client.py:47` 이후는 bounded transport/DTO, `nara/industry_payloads.py:156`은 metadata 검산, `nara/keys.py:73`은 identity. 도메인 해석·관계 TX·DB 쓰기는 Backend 소유. CI 전달 책임은 별도 `runtime_context.py`에 유지 |
| 실제 실행별 key / 등록 응답 유실 | PASS — flow:18–20이 실제 dag_id/run_id만 전달하고 key:73에서 canonical 배열 SHA256을 사용. 날짜/try_number/현재 시각 fallback 없음. runtime:107의 재등록은 고정 FULL body. 동일 실행 retry 동일 key, 새 실행 다른 key. 등록 전 원천 호출 없음 |
| FULL 조건 / 원문·fetchedAt / pagination | PASS — runtime:82–104의 page1/rows1..999/무필터 및 URL query 거절, :149–176의 원문 그대로 ingest 후 검산. payloads:106–145에서 수집 결과/fetchedAt을 한 번 생성하고 post는 재생성하지 않음. 첫 receipt의 총수/rows를 나머지에 고정하고 실제 item 수·page/rows/total 불일치를 실패 처리. Backend 접수 자체가 거절되는 원문을 보존 성공으로 주장하지 않음 |
| 첫/나머지 전송 join / mapping0 / 누락 | PASS — flow:70–83의 실제10 tasks/19 edges. first post·remaining plan·mapped post를 모두 join에 연결, join은 `none_failed_min_one_success`, readiness/completion은 `all_success`. 단일 페이지의 mapped skip은 허용하되 생산자·전송 실패는 차단. 예상 밖 누락도 runtime:179–186의 Backend 집계 검산으로 차단. final leaf는 completion 하나 |
| pending/PARTIAL/FAILED / 최종 성공 | PASS — client:100–130은 상태 쌍·페이지 합·명시 null·정수 형식을 검산. runtime:189–225는 pending만 대기하고 missing/failed/BLOCKED/terminal INCOMPLETE를 실패 처리. 최종 APPLIED+COMMITTED, total>0, missing/pending/failed=0, 최종 unresolved/deferred=0 및 모든 최종 집계 non-null을 요구. 과거 PARTIAL count를 지우거나 접수/처리 성공을 관계 게시로 간주하지 않음 |
| total0 보호 | PASS — payloads:177에서 expectedPageCount≥1, page1 원문 전달 및 mapping0 join 허용. completion의 BLOCKED/terminal INCOMPLETE는 실패하며 잘못된 total0 APPLIED도 client:124에서 거절. force apply 없음 |
| 유한 대기·retry / fixed revision / 유실 / 409 | PASS — readiness30분, completion10분, reschedule60초, poke execution60초, Backend HTTP≤30초, 기술 retry1회. readiness의 terminal GET revision만 XCom에 고정. completion 요청은 expectedRunRevision 하나, 응답 유실에도 동일 body. 400/401/403/404/409는 공통 분류와 execute_remote_call에서 즉시 AirflowFailException. 자동 GET/rebase·무한 retry 없음 |
| 실제 wire / 기존 CommonResponse·internal auth | PASS — Backend controller/request/response와 CommonResponse 및 InternalApiSecurityConfigurer를 읽어 HTTP200/isSuccess/data·Bearer internal 경계, syncRunId/producerRunKey/명시 null/최종6counts를 대조. Backend completion은 APPLIED 재응답을 revision 검사보다 먼저 수행. fixture19개 중 정상13/오류4를 실제 Python client로 이번에 소비했고 payload GET2개는 N/A. bool/string/누락/unknown state/identity 모순 거절 |
| import·schedule·Pool·기존 수집 회귀·로그 | PASS — schedule `20 3 * * *`, catchup=False, 기존6 task ID와 원천 `nara_api` Pool/2회 retry/backoff 유지. 신규 runtime 설정/외부 I/O는 함수 실행 내부에 위치. 원문 collect 반환 로그 off, 이후 XCom은 compact receipt/context. client의 고정 오류와 공통 safe logger 재사용. 신규·의미 변경 함수의 한국어 역할 docstring/이유 주석 확인. 공통 client/Nara client/다른 DAG diff 없음 |
| test oracle / fixture / CI 무결성 | PASS — 실제 DAG.test 사례는 외부 source/HTTP만 합성하며 성공 task 상태를 주입하지 않음. timeout/retry를 짧게 조정한 fixture와 production 정책 검사를 구분. 기존 DAG 단위검사의 runtime 정책은 분리된 runtime/client 검사에 존재하며 성공 기준 완화 없음. CI JSON 전역 허용/경로 guard 완화 없음. 원본 SHA·bytes와 exact Git 속성 보존 |
| non_goals / 범위 | PASS — 제품6개 외 CI 경계1개 및 대응 테스트·패키징·계획만 최종20경로에 포함. 운영 DAG/수집/DB/서버/배포/secret·Backend 제품·전역 설정·branch/index/commit/push/PR/Linear/다른 채팅 메시지 변경 없음. 임시 Git fixture에서만 CI 회귀의 합성 commit 수행 |

### review 직접 실행과 근거 유효성

| 실행 / 대조 | 결과와 한계 |
| --- | --- |
| 현재 소스 집중 검사 | **29 tests / 0.299초 / failure0/error0/skip0 / exit0.** client9 + runtime10 + completion policy4 + DAG6. `/private/tmp/mat262-review-focused-corrected.log`. 새 DAG.test 전체 재실행은 아님 |
| F1 관련 경계 검사 | **5 tests / 7.873초 / failure0/error0/skip0 / exit0.** 기존 exact allowlist1 + 실제 fixture 왕복/금지 입력/전달 누락·변조/committed fixture 누락4. `/private/tmp/mat262-review-ci.log` |
| fixture 원본 대조 | Backend 원본과 Pipelines 복사본 모두22,904 bytes, SHA256 `1cce69abeca304fb57b2f1fb754720e9b93def0ebd200d574708b08b5c95487b`. 정확한 JSON 경로만 `text: unset`, Python fixture의 `text/eol=lf` 유지 |
| 기존 독립 focused100 / F1 closure | 로그의100 PASS/473.607초와37 PASS/21.711초, actual bundle202/202/202 및 반례 거절을 읽고 소스 해시 직접 대조. 이전 focused 입력17개, F1 handoff의 plan 제외19개 모두 불변. 이번 review의29/5와 합산하거나100/37 재실행으로 주장하지 않음 |
| Backend HTTP/DB 근거 | 실제 wire test의 MockMvc→controller/serializer→Job/DB 전이와19응답 비교·관계/실패이력 assertion을 읽음. 보존 XML `/private/tmp/mat260-independent-test/runtime-baseline/TEST-kr.co.mate.mate_api.adapter.input.web.industry.IndustryMasterSyncWireContractTest.xml`은1/0/0/0, timestamp `2026-10-07T08:08:01.839Z`, 53.192초. Backend 검사를 이번에 실행한 결과가 아님 |
| 실행 전후 입력 | `/private/tmp/mat262-review-start-sha.json`의20경로는 검사 종료 후 기록 직전까지 모두 동일. 기존 manifest와의 직접 대조는 `/private/tmp/mat262-review-integrity.log`. 문서 기록 후에는 plan만 변경됨 |

집중 검사는 로컬의 고정 Airflow3.2.1/Python3.13 검증 이미지 `sha256:b9d978442f81f2aab4ec124813398b71892ef7593afea16c55e3bc1643c86132`에 현재 checkout을 `/workspace:ro`로 연결하고 `--network none --read-only --tmpfs /tmp --cap-drop ALL --security-opt no-new-privileges`로 실행했다. 제품 소스는 기존 이미지 복사본이 아니라 현재 read-only mount에서 읽었다. 외부 서버/metadata DB를 사용하지 않았고 합성 URL/token만 전달했다. 핵심 실행 명령은 다음과 같다.

```text
PYTHONPATH=/workspace/components:/workspace/plugins:/workspace/config python -c 'import airflow; import unittest; unittest.main(module=None)' tests.test_backend_industry_master_client tests.test_industry_master_sync_runtime tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests tests.test_nara_industry_master_dag -v
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat262-ci-f1-venv/bin/python -m unittest ops.tests.test_ci_contract.ContextContractTests.test_shared_wire_fixture_round_trip_preserves_exact_bytes ops.tests.test_ci_contract.ContextContractTests.test_other_json_credentials_and_paths_remain_excluded_and_rejected ops.tests.test_ci_contract.ContextContractTests.test_transferred_wire_fixture_missing_or_tampered_is_rejected ops.tests.test_ci_contract.ContextContractTests.test_missing_committed_wire_fixture_blocks_bundle_creation ops.tests.test_ci_contract.WorkflowContractTests.test_dockerignore_is_an_exact_file_allowlist_matching_build_inputs -v
```

최초 집중 호출은 reviewer가 mount용 PYTHONPATH에 config 경로를 빠뜨려 `log_config` import에서 실패했고 테스트는 시작되지 않았다. 가설을 경로 누락→이미지 모듈 누락→import 초기화 순서로 좁혀 Dockerfile의 기존 config 경로를 확인한 뒤 실행 인자만 보정했다. 원래 실패 로그 `/private/tmp/mat262-review-focused.log`를 보존했으며 제품/테스트 수정 또는 실패 은폐 없음. 초기 sandbox의 Docker socket 접근 거절은 자동 권한 검토를 통과한 동일 격리 검증으로 진행했다.

### Residual risk와 총괄 inspect 인계

1. 운영 release는 차단 상태다. `POST /internal/v1/nara/industry-master/sync-runs`, `GET /internal/v1/nara/industry-master/sync-runs/{id}`, `POST /internal/v1/nara/industry-master/sync-runs/{id}/completion`의 프록시 허용, Backend 선행 배포, old writer 이관/전환 승인 전 DAG 재개 금지다. 프록시/Infra 변경과 사용자 운영 승인은 이 review 밖이다. 구 Backend의404를 legacy 성공으로 우회하지 않는다.
2. Backend는 별도 review F1/F2 보완 중이다. 이전78경로 manifest와 현재를 직접 비교하면 JobHandler 안전 예외 경계와 normalization command 주석의2경로가 달라졌다(기존 삭제2경로의 null hash는 삭제 유지로 판정). shared fixture 및 HTTP DTO는 그대로이나 과거 Backend source hash를 최종 소스 증거로 재사용하지 않는다. Backend plan §17의 후속 focused/wire 및 원래 review의 finding closure·최종 source hash/QC는 총괄이 확보해야 한다. 이 사실은 Pipelines 신규 제품 finding이나 Backend 완료 선언이 아니다.
3. 실제 원천의 페이지 간 단일 시점 snapshot, 실제 프록시·배포 E2E, 운영 DB·수집·재개는 N/A다. 실패 후 열린 run/raw/Job/복구·관계·공고 이력을 보존한다. HTTP timeout 뒤 Backend가 commit할 수 있으므로 Airflow 실패를 DB rollback 보장으로 설명하지 않는다.
4. 총괄 inspect의 공식 최종 명령은 `bash ops/ci/verify_image.sh`와 `python -m unittest discover -s ops/tests -p 'test_*.py' -v`다. 구현자 전체728 PASS, 독립 test100/37, 이번 review29/5는 서로 다른 근거이며 합산하지 않는다. 최종 plan까지 포함한 QC, Wiki Update Check 판정, commit/push/PR/Linear는 inspect 소유다. 리뷰에서 장기 문서 갱신 여부를 판정하지 않았다.

## 19. shared fixture EOF 형식 보완 — 2026-10-07

총괄 inspect가 공식 QC728 PASS(543.870초), 경량37 PASS(26.685초), 변경20파일 불변을 확인한 뒤 exact20개를 stage했으나 신규 JSON line765의 `new blank line at EOF`로 cached diff check가 거절됐다고 전달했다. 총괄은 자신이 stage한20개만 복원해 index를 비웠으며 commit/push/PR은 수행하지 않았다. 이 결과를 이번 채팅의 재실행으로 주장하지 않는다.

동일 승인 범위의 검증자료 형식 정리로 implement launcher/refresh/check 및 필수 skill을 다시 적용하고 strategy/step `mat262-fixture-eof-format`, edit guard를 기록했다. 이번 수정은 공유 JSON 마지막 LF1byte, `tests/test_backend_industry_master_client.py`와 `ops/tests/test_ci_contract.py`의 exact SHA assertion 각1곳, 이 새 절만이다. 기존 §1–18과 역사 SHA, `-text`, 제품6개와 CI production 코드는 보존한다. Backend 원본은 별도 Backend 채팅이 같은 보완을 담당하며 이 채팅은 다른 repository를 수정하거나 메시지하지 않는다.

### 원인·불변식·검증 전략

- 진단 가설은 ① EOF LF1byte 과다 ② 다른 whitespace/JSON 변경 ③ Git 속성 차이다. 변경 전 원본은 22,904 bytes, 끝이 `}\n\n`이며 SHA256 `1cce69abeca304fb57b2f1fb754720e9b93def0ebd200d574708b08b5c95487b`임을 확인했다.
- 현재 fixture와 기존 Git 속성을 임시 repository에 신규 파일로 stage해 실제 `git diff --cached --check`를 실행했다. exit2, `tests/fixtures/mat262-wire-contract.json:765: new blank line at EOF.`를 재현했다. `text: unset`, `whitespace: unspecified`도 확인했다. 로그 `/private/tmp/mat262-eof-before.log`.
- 기존 unstaged `git diff --check`는 미추적 JSON을 검사하지 않았으므로 이 신규 파일 오류를 잡지 못했다. 검사 면제나 경고 숨기기 없이 마지막 LF만 제거한다.
- 예상 정규형은 22,903 bytes, 끝 `}\n`, SHA256 `45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde`다. 수정 후 bytes가 기존 bytes의 마지막1byte만 뺀 값인지, 파싱한 JSON이 deep-equal인지와19사례/배열순서/필드값 보존을 확인한다.
- 검증은 실제 client의 공유 fixture 소비3 unittest(성공13/오류4, 미사용 조회2 N/A), CI exact 목록 및 bundle 왕복·누락·변조·금지 입력 focused5, 실제202개 exact bundle, 임시 Git 신규 파일 상당 cached diff check다. 전체728은 반복하지 않으며 최종 QC 유효성·새 파일 차이 판정은 총괄 inspect에 남긴다.

### 형식 보완 결과와 검증

**old → new:** 22,904 → 22,903 bytes, SHA256 `1cce69abeca304fb57b2f1fb754720e9b93def0ebd200d574708b08b5c95487b` → `45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde`. 기존 bytes를 base64 보존한 뒤 새 bytes가 정확히 `old_bytes[:-1]`임을 검산했다. 마지막 제거 byte는 LF이며 파싱한 JSON은 deep-equal,19사례와 배열순서/필드값은 불변이다. `/private/tmp/mat262-eof-after.log`.

| 검증 | 실제 실행 결과 |
| --- | --- |
| 실제 client 공유 fixture 소비 | **PASS — 3 tests / 0.041초 / failure/error/skip0 / exit0**. 정상13·오류4 응답 사례 소비, 미사용 payload 조회2는 N/A. `/private/tmp/mat262-eof-client-focused.log` |
| CI exact 입력·bundle focused | **PASS — 5 tests / 7.908초 / failure/error/skip0 / exit0**. exact 목록, 새 SHA JSON 왕복, 금지 입력, 전달 fixture 누락/변조, 필수 committed fixture 누락 검산. `/private/tmp/mat262-eof-ci-focused.log` |
| 실제 exact bundle | **PASS — Docker202 / CI202 / bundle202**, prepare/validate 및 verified checkout bytes·manifest 검산 통과. 공유 JSON은 새 SHA로 전달. 기존 임시 probe를 새 파일로 복제해 SHA만 갱신했고 과거 probe/로그는 보존. `/private/tmp/mat262-eof-bundle.log` |
| Git 신규 파일 상당 whitespace 검사 | **PASS — 임시 Git에 JSON과 기존 Git 속성을 신규 파일로 stage한 `git diff --cached --check` exit0**. 수정 전 같은 검사 exit2/line765 EOF 경고를 재현. `text: unset`, `whitespace: unspecified`, 면제 추가 없음. 현재 repository index는 변경하지 않음. `/private/tmp/mat262-eof-before.log`, `/private/tmp/mat262-eof-after.log` |
| Backend 원본 bytes 대조 | **PASS — 읽기 전용 확인 시 Backend 원본도22,903 bytes/새 SHA이며 Pipelines 복사본과 bytes가 동일**. Backend의 후속 wire focused 실행 여부는 담당 채팅/총괄이 확인하며 이 채팅의 실행 결과로 주장하지 않음 |
| 수정 범위·기존 기록 보존 | **PASS — 시작20경로 중 JSON·두 assertion 파일·plan만 변경**. 두 test 파일은 새 SHA를 old SHA로 역치환한 hash가 수정 전과 정확히 동일. plan의 기존108,431 bytes prefix SHA도 그대로여서 §1–18과 모든 역사 SHA/리뷰·테스트 기록 보존. 제품6개·CI production·기존 `-text` hash 불변 |

Client focused는 기존 고정 Airflow3.2.1/Python3.13 이미지 `sha256:da65e3342825b0fdddb6ef14ccab12ef81b2cdf43d6a87d0d141d4ea519e921b`에 현재 checkout을 `/workspace:ro`로 연결해 network none/read-only/tmpfs/합성 URL·token에서 실행했다. 현재 소스·fixture를 읽도록 `PYTHONPATH=/workspace/components:/workspace/plugins:/workspace/config`, `import airflow; import unittest; unittest.main(module=None)`와 `tests.test_backend_industry_master_client.BackendWireFixtureTests -v`를 사용했다. CI focused는 기존 Python3.11.9/PyYAML6.0.3 임시 환경의 기존5개 검사를 실행했다. 전체728 및 경량37 전체는 이번에 재실행하지 않았다.

### 형식 보완 self-audit와 인계

| Area | 판정과 근거 |
| --- | --- |
| Approved contract | PASS — 승인된 EOF LF1byte와 대응 exact SHA만 보완. JSON 의미·19사례 불변 |
| Scope | PASS — JSON/두 test assertion/새 §19의4경로만 변경. 제품6개·CI production·기존 기록 불변 |
| DAG graph | PASS(불변) — DAG/flow hash 동일. 이 형식 정리로 graph·trigger rule 변경 없음 |
| Responsibilities | PASS(불변) — 검증자료 형식과 해시 기대값만 변경, 생산 책임 경계 유지 |
| Data boundary | PASS — 두 저장소 fixture bytes 동일·JSON deep-equal·client 소비3 tests/17사례 및 exact bundle 검산 |
| Failure and recovery | PASS — 오류4사례 영구 실패와 bundle 누락·변조·금지 입력 거절이 focused에서 유지 |
| Capacity and scheduling | PASS(불변) — 관련 제품/정책 파일 hash 동일 |
| Configuration and security | PASS — `-text` 유지, whitespace 면제 없음, exact 입력/manifest·CI production 변경 없음 |
| Function documentation | N/A — 신규·의미 변경 production 함수 없음. 기존 함수/주석 bytes 유지 |
| Maintainability | PASS — JSON 재직렬화·field 재정렬 없이 마지막 LF1byte만 제거 |
| Validation integrity | PASS — 신규 파일 상당 cached diff check를 실제 재현·해소. 기존 unstaged 검사에 포함되지 않았던 한계를 명시. 변경 전후 bytes·assertion-only·기존 plan prefix를 별도 검산 |
| Residual risk | PASS(명시) — Backend 후속 wire focused와 최종 QC의 새 파일 차이 판정은 총괄 소유. 이번 focused를 전체728 재실행으로 주장하지 않음. 기존 운영 release/Backend 선행 배포·프록시·전환 gate 유지 |

이번 형식 보완의 미해결 FAIL은 없다. 최종 plan을 포함한 exact bundle과 신규 파일 whitespace·diff/workflow를 확인하고, 변경20경로의 최신 해시를 `/private/tmp/mat262-eof-final-sha256.json`에 보존한 뒤 step을 완료한다. 현재 index/branch/commit/push/PR/Linear와 운영 상태는 변경하지 않는다.
