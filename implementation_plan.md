status: approved
readiness: ready
active_track: MAT-268-industry-partial-outcome
linear_issue: MAT-268
repository: mate-pipelines
parent_issue: MAT-19

# MAT-268 업종 부분 반영 소비 계약 — 승인된 설계

최종화: 2026-10-12 KST. 설계 승인과 구현 실행 권한을 구별한다. 이 대화는 설계만 수행하며, 제품 구현은 MAT-268 implement 전용 대화에서 전체 전략·각 step 승인 절차를 따른다.

## 1. 승인 근거와 범위 원천

총괄 대화 `01a0edc7-9174-7d62-a0ac-3cc4e9536880`가 전달한 사용자 명시 승인:

> 좋아 이해했어. 보류된 건 다음 수집에서 다시 확인하고, Airflow는 성공으로 끝내되 부분 반영이랑 보류 건수는 경고로 남기자. 이대로 구현·테스트·리뷰까지 진행해줘. 운영 배포는 아직 하지 말고.

이에 따라 부분 게시 회차는 고정하고 다음 새 수집에서 갱신한다(B). 정상 관계 반영·문제 관계 보류·보류 시 부재 삭제 금지·기존 원문/실패 기록 재사용, DAG 성공+부분 결과/보류 건수 WARNING가 확정되었다. 같은 회차 재게시, 별도 실패 leaf, 새 mode/version 요청, validation history 플랫폼, 외부 알림 체계는 이번 설계에 포함하지 않는다.

범위 원천은 [MAT-268](https://linear.app/mate-pjt/issue/MAT-268/pipelines-업종-동기화-부분-반영-계약과-완료-결과-구분), 연동은 MAT-267, parent는 MAT-19다. 실제 Linear의 goal/done_when/non_goals/allowed_files/risk_checks/validation_commands와 dependency를 재조회했다. 이 문서는 그 필드를 별도 범위 원천으로 복제하지 않고, 승인된 소비 계약·정확한 8경로·검증 명령을 한정한다. Linear 세부 경로/승인 근거/의존 순서 동기화는 총괄 소유이며 이 대화에서는 외부 상태를 변경하지 않는다.

MAT-267의 `implementation_plan.md` §14 B1–B9 전체를 읽은 뒤, 담당 설계 대화가 B만 남겨 최종화한 approved/ready 계획의 §2 계약표·§3 집계·§12 fixture 전달을 다시 대조했다. 기준 경로는 `/Users/sanghoon/Desktop/shoon/project/mate/.worktrees/mate-backend-mat267/implementation_plan.md`, 최종 대조 SHA256은 `b36cdebf2d560c90ddf5f48bc9b15de22bb3f6c692f6f8aa71f56f0d9e52d3c7`다. 두 계획은 요청 불변·terminal 상태·집계·replay·소비자 선행·기존 test 파일 fixture 전달에 일치한다. A의 opt-in/새 이력/복수 게시 계약은 포함하지 않는다.

## 2. 저장소와 조사 근거

- 작업 폴더: `/Users/sanghoon/Desktop/shoon/project/mate/mate-pipelines`.
- branch: `codex/MAT-268-industry-partial-outcome`; base/현재 HEAD는 fetch로 확인한 main `40595fd4e6caa73a62c5c10d8e893e8a74cad011`.
- 시작 checkout은 clean MAT-262. 기존 branch HEAD `2f0b2d82f4b0a77545deec0f4feb72f491d6948e`는 main의 ancestor이고 tree 차이 없음. 병렬 미병합 Pipelines child가 없으므로 design workflow §7에 따라 기존 clean 작업 폴더를 재사용했다.
- MAT-262 branch와 그 plan은 보존했다. 이전 plan SHA256 `fd60a7677682049f5040169c00a08b459f7d45cd3fc43850b8d953255b98d378`.
- Backend primary의 다른 이슈/사용자 변경은 건드리지 않았다. MAT-267 worktree의 계약 코드와 계획만 read-only로 조사했다. 제품 코드 기준 HEAD `3362b72962a2d8757fafd7565aad48bc3cfcfee6`.
- 조사 경로: `backend/industry_master_client.py`의 validate_run_state/ingest_page/register/complete, `industry_master/sync_runtime.py`의 _check_delivered_state/readiness/complete, `sync_flow.py`, 공통 pipeline_logging/task_execution, 대응 client/runtime/DAG/로그 검사. Pipelines 약칭 prefix는 `components/mate_pipelines/`.
- Backend 근거: IndustryMasterSyncRunResponse/RunResult, RunService의 상태 매핑, PreparationService의 distinct raw/item 보류 집계, CompletionService/Finalizer의 고정 replay와 published Job 선택, source-payload duplicate ingest 응답.
- 장기 맥락은 `../mate-docs/docs/runtime/collection/recovery-and-readiness.md` 한 문서를 참고했다. 실제 동작/계약 근거는 코드와 MAT-267 B 설계다.

현행 소비자는 APPLIED/COMMITTED만 완료로 반환하고 나머지 terminal은 오류 처리한다. MAT-268은 엄격한 검산을 유지하면서 부분 terminal을 추가한다. 원문 관계 해석·충돌·DB 쓰기·실패 기록·관계 삭제 근거는 Backend가 소유한다. Pipelines는 FULL 수집·원문 전달·완료 관측만 담당한다.

## 3. 확정 wire 계약과 호환성

### 요청과 identity

기존 등록 body(producerRunKey/scope/firstPageNo/numOfRows/source/operation/requestParams), 원문 ingest body, completion body `{"expectedRunRevision": 정수}`를 유지한다. 새 mode/version/header/endpoint를 추가하지 않는다. operation은 `getIndstrytyBaseLawrgltInfoList`다.

`previousAppliedRunId`는 직전 실제 게시 회차(전체 또는 부분)를 뜻한다. null 또는 양수 ID를 검증하는 기존 client는 이 의미 확장을 수용하며, 이전 회차가 APPLIED였다고 추가 조회/추정하지 않는다. 같은 producer key 재등록은 기존 회차와 고정 baseline을 반환한다.

### GET/completion 상태 쌍

| runStatus | relationPublicationStatus | 소비자 처리 |
| --- | --- | --- |
| INCOMPLETE | WAITING_FOR_RUN | 게시 전 또는 처리 중. pending>0이면 제한된 sensor 대기 |
| BLOCKED | BLOCKED | 검산했지만 관계 게시 없음. 영구 차단으로 실패 |
| PARTIALLY_APPLIED | PARTIALLY_COMMITTED | 부분 terminal. 결과/XCom 보존, WARNING, task/DAG success |
| APPLIED | COMMITTED | 전체 terminal. 결과/XCom 보존, INFO, task/DAG success |

위 네 쌍만 허용한다. 알 수 없는 enum, INCOMPLETE+PARTIALLY_COMMITTED 같은 혼합, 부분을 APPLIED/COMMITTED로 치환하는 응답은 계약 오류다. 게시 뒤 같은 회차 current/원문 membership/집계가 동결되므로 A의 ‘재처리 중 이전 부분 게시 유지’ 상태 조합은 없다.

ingest의 기존 status 허용값 RECEIVED/PROCESSED/PARTIALLY_PROCESSED는 유지한다. publication 허용값에는 PARTIALLY_COMMITTED를 추가해 부분 게시 후 duplicate ingest를 수용한다. 기존 WAITING_FOR_RUN/COMMITTED 및 run/page/requestKey/ID/duplicate/count 검산은 유지한다. 접수 응답의 publication만으로 전체/부분 완료를 판정하지 않는다. 최종 판정은 GET/completion의 run-level 검산을 통과해야 한다. FAILED/BLOCKED/unknown 접수를 부분 성공으로 낮추지 않는다.

### 새 acceptedRelationPairCount

서로 다른 정상 방향 pair 수다. INSERT 수·item 수·그룹 수가 아니다.

| 응답 맥락 | Backend 의미 / consumer 허용 |
| --- | --- |
| PARTIALLY_APPLIED | 필수, 양수 JSON 정수. absent/null/0/음수/bool/string/float 거절 |
| APPLIED | 새 Backend의 v3 검산은 정수≥0. 기존 Backend/과거 v2 결과는 absent 또는 null 허용 |
| INCOMPLETE | absent/null만 허용. 아직 미검산이므로 0을 포함한 확정 정수값은 거절 |
| BLOCKED | 기본/페이지 검산 미완료 및 과거 결과는 absent/null 가능. 완결 검산 뒤 정상 pair가 없으면 0. 값이 있으면 정수≥0 검산하되 결과는 실패 |

consumer에는 검산 버전 식별 필드가 없으므로 APPLIED의 absent/null이 legacy인지 누락된 v3 증거인지 구별할 수 없다. APPLIED는 기존 엄격한 성공 증거로 판정하고, v3 full의 nonnull 보장은 Backend 검증과 실제 직렬화 fixture에서 확인한다. 필드 부재를 0으로 추정하거나 모드를 자동 협상하지 않는다.

새 Backend는 acceptedRelationPairCount 키를 항상 포함하고 미확정/구이력은 명시 null로 반환한다. client 반환 DTO는 구 Backend의 accepted 필드 부재를 보존해 기존 실제 wire fixture의 필드 집합을 유지한다. 필드가 있으면 상태별 검증을 통과한 null/정수를 그대로 보존한다. accepted는 client에서 게시 증거를 검산하는 데 사용하며 최종 XCom/로그에 추가 복제하지 않는다.

## 4. 상태·집계 검산

### 공통 불변식

- HTTP200 + `isSuccess is True` + dict data; 최대 response 1 MiB, Backend timeout 1..30초.
- syncRunId/producerRunKey 요청 귀속 일치. 정수는 `type(v) is int`로 검사해 bool/string/float/음수를 거절한다.
- pendingPayloadCount + processedPayloadCount + partiallyProcessedPayloadCount + failedPayloadCount = sourcePayloadCount.
- metadata 확정 시 expectedPageCount - sourcePayloadCount = missingPageCount. 초기에는 total/expected/missing이 모두 명시 null이고 sourcePayloadCount=0.
- 기존 필수 키와 명시 null 의미 유지. acceptedRelationPairCount만 §3의 legacy optional 규칙 적용. extra 자유문/응답 필드를 최종 결과에 자동 복사하지 않는다.
- delivery 이후에는 첫 receipt의 syncRunId/totalCount/expectedPageCount와 같고 missing/failedPayload=0이어야 한다.

### 게시 terminal의 추가 불변식

두 terminal 모두 totalCount>0, missing/pending/failedPayload=0, 기존 최종6counts 모두 nonnull 비음수 정수, finalUnresolvedItemCount=0을 요구한다.

- APPLIED: finalDeferredRelationItemCount=0. accepted가 정수라면 0도 허용한다. 정상 item>0·관계0의 full도 정상이다.
- PARTIALLY_APPLIED: finalDeferredRelationItemCount>0, acceptedRelationPairCount>0, deactivatedRelationCount=0. added/updated는 0이어도 된다. 이를 ‘정상 관계 없음’으로 오인하지 않는다.
- finalDeferredRelationItemCount는 distinct(raw,itemIndex) 수다. 기본/페이지 완결성을 통과한 terminal에서는 totalCount를 넘을 수 없다. 같은 item의 여러 그룹·pair 오류를 여러 item으로 합산하지 않는다.
- 정상 pair0+보류는 Backend BLOCKED다. 기본 오류/페이지 실패/중복 기본 코드가 있는 run을 부분 게시하는 확대는 없다.
- partiallyProcessedPayloadCount는 worker의 과거 처리 이력이다. 양수여도 최종 full일 수 있고, 전 page worker가 PROCESSED여도 교차 페이지 충돌 때문에 최종 partial일 수 있다.
- acceptedRelationPairCount가 nonnull인 게시 terminal은 addedRelationCount + updatedRelationCount <= acceptedRelationPairCount를 검산한다. 두 변경 집합은 서로 겹치지 않는 고유 pair이므로 같은 단위의 유효한 상한이다. accepted가 absent/null인 legacy full에는 이 추가 검사를 적용하지 않는다.
- resolvedNameCount는 실제 보완한 토큰 수, added/updated/deactivated는 고유 pair 변경 수다. acceptedPair를 totalCount 이하로 제한하거나 `totalCount=added+updated+deferred` 같은 서로 다른 단위의 등식을 만들지 않는다.

부분 회차의 부재 삭제는 0건이다. 이름 교체로 옛 행을 닫는 기술 동작은 updated에 포함되고 deactivated에 합산하지 않는다. 소비자는 partial deactivated=0을 검산하지만 DB 보존을 독립 검증했다는 주장은 하지 않는다. 관계/이력 검증은 MAT-267 테스트 소유다.

INCOMPLETE에서는 모든 기존 final 값과 accepted 값이 null이다(accepted 부재는 legacy 허용). BLOCKED의 관계 변경3counts는 null이다. 이 미확정/미게시 값을 0건 반영으로 바꾸지 않는다. 검증된 BLOCKED는 고정된 안전한 ‘업종 회차 차단’ 사유로 즉시 실패시켜 잘못된 wire/집계의 일반 계약 오류와 구별한다. raw/자유문을 예외에 넣지 않는다. 보류만 있고 정상 pair가 없어도 전체 차단은 partial이 아니다.

2026-10-12 review 보정: 원천의 실제 item 수가 헤더 totalCount를 초과해 차단된 경우, **BLOCKED/BLOCKED에는 finalDeferredRelationItemCount≤totalCount 상한을 적용하지 않고 실제 오류 수를 보존**한다. 이 예외는 게시한 FULL/PARTIAL의 상한·완결성 검산이나 모든 상태의 타입/비음수/페이지 합계를 완화하지 않는다. 현행 소비자는 BLOCKED 분기에서 상한 검사 전에 반환하므로 제품 변경 없이 이 계약을 수용하며 runtime은 계속 영구 실패한다. 과거 v2/new v3 합성 반례 검증과 실제 producer 후속 증거는 §19에 기록한다.

## 5. DAG·XCom·로그

기존 10 tasks/19 edges, completion 단일 leaf, readiness/completion all_success, 전달 join none_failed_min_one_success를 유지한다. sensor wrapper는 이미 non-null 결과를 `PokeReturnValue(is_done=True,xcom_value=result)`로 반환한다. 별도 실패/확인 task, soft_fail, all_done leaf를 추가하지 않는다.

| 완료 결과 | completion / DAG | 최종 업무 기록 |
| --- | --- | --- |
| APPLIED/COMMITTED | success | completionOutcome=FULL, INFO, 보류0 |
| PARTIALLY_APPLIED/PARTIALLY_COMMITTED | success | completionOutcome=PARTIAL, WARNING, 실제 보류 수 |
| INCOMPLETE + pending>0 | bounded reschedule | terminal XCom/최종 업무 이벤트 없음 |
| BLOCKED·계약 오류·기술 retry 소진·timeout | failed/upstream_failed | 기존 실패 처리; FULL/PARTIAL 결과로 삼키지 않음 |

readiness는 전달 검산 후 pending=0인 게시 전 snapshot의 revision을 고정할 수 있다. completion에서는 pending=0인데 terminal이 아닌 INCOMPLETE를 실패로 처리한다. partial terminal은 더 기다리거나 자동 retry하지 않는다.

### 완료 XCom — 10필드

기존 9필드(syncRunId, runStatus, relationPublicationStatus, 기존 최종6counts)에 로컬 `completionOutcome=FULL|PARTIAL` 1개만 더한다. 실제 승인된 상태 쌍으로만 매핑하고 원래 wire 상태와 final counts를 보존한다.

acceptedRelationPairCount는 client가 정상 집합의 존재와 변경 수 상한을 이미 엄격히 검산하므로 최종 XCom에 복제하지 않는다. 이는 MAT-267 최종 §2/§12의 최소 소비자 결과 계약과 같다. page counts/producer key/response revision/validationId/history/raw/개별 실패 목록도 최종 XCom에 복제하지 않는다. expectedRunRevision은 기존 readiness XCom에 남는다.

### 구조화 로그 — 이벤트1, 숫자필드1

- 이벤트 `INDUSTRY_SYNC_COMPLETED` 하나. terminal 결과를 확인했다는 뜻이며 기존 `status` 필드에 FULL/PARTIAL을 반드시 함께 출력한다.
- 기존 `operation`, `requestKey=industry-sync:{syncRunId}`, `status` 재사용.
- 신규 숫자필드 `final_deferred_relation_item_count` → `finalDeferredRelationItemCount` 하나만 PipelineLogContext/필드 매핑에 추가.
- full: INFO + 고정 메시지 `industry_sync_full`; partial: WARNING + 고정 메시지 `industry_sync_partial`. partial에서 FULL 업무 이벤트를 먼저 남기지 않는다.
- acceptedPair는 client에서만 검산하고 로그에 추가하지 않는다. 기존 최종 집계·wire 상태는 XCom에 있으므로 로그 schema에 중복 확장하지 않는다. collectionRunId/pendingCount/failedItemCount에 syncRunId/보류 수를 억지로 넣지 않는다.
- 기존 _call/execute_remote_call이 조회/HTTP를 수행한 뒤, runtime에서 검증된 non-null terminal에만 업무 이벤트를 출력한다. PROCESSING_READINESS_CHECKED는 조회 성공이며 전체 반영 성공이 아니다. 공통 executor/logger formatter/config를 변경하지 않는다.
- 실행당 terminal 관측 이벤트 1개다. worker 재시작이나 명시적 재실행 전체를 통틀어 exactly-once 로그를 보장하지 않는다. 실패하면 오류를 숨기고 success를 반환하지 않는다.
- 원문 collect의 show_return_value_in_logs=False 유지. terminal 결과/로그는 allowlist로 구성하며 Backend 자유문·인증값을 포함하지 않는다.

Airflow의 full/partial은 둘 다 초록이다. 사용자 승인에 따라 DAG success는 전송과 Backend terminal 확인 완료, FULL만 전체 반영을 뜻한다. 부분 반영 판단은 XCom/PARTIAL 경고와 보류 count로 한다. 경고가 별도 알림 발송이나 운영자 확인을 보장하지 않는다. [Airflow 3.2.1 Dag Run Status](https://airflow.apache.org/docs/apache-airflow/3.2.1/core-concepts/dag-run.html#dag-run-status).

## 6. retry·고정 회차·다음 수집

- 실제 dag_id+run_id 기반 producer identity와 FULL 조건, syncRunId+pageNo key, 원문 body/fetchedAt을 유지한다. retry 시 새 회차·새 fetch를 만들지 않는다.
- readiness에서 고정한 expectedRunRevision으로 모든 completion retry/reschedule을 수행한다. 응답 유실 때도 같은 body이며 409 자동 GET/rebase/force 완료는 없다.
- Backend의 APPLIED/PARTIALLY_APPLIED는 revision 검사보다 먼저 저장된 결과를 replay한다. 이후 다른 run이 게시되어도 옛 partial replay는 옛 결과를 반환하고 관계를 쓰지 않는다. 요청 revision과 응답 revision의 무조건 동등 검사를 새로 만들지 않는다.
- 게시 후 membership/current/published Job/검산 revision/집계가 동결된다. 새로운 reprocess key는 I010. Pipelines는 reprocess endpoint를 호출하지 않는다.
- 다음 새 producerRunKey의 FULL run은 직전 전체/부분 게시를 baseline으로 등록한다. 정상 full 완료는 현재 active 전체와 비교해 이전 partial에서 추가됐으나 이제 없는 pair도 정리할 수 있다. 기존 raw/failure/회차를 바꾸지 않는다.
- 동일 baseline의 동시 sibling은 한쪽만 게시 가능하고 다른 쪽은 I012/충돌 실패다. 소비자가 baseline을 새 것으로 바꾸지 않는다.
- 게시 전 BLOCKED의 명시적 Backend 재처리/v2→v3 검산과 이미 게시한 partial의 복구는 다르다. Pipelines는 기존 BLOCKED를 자동 재처리하지 않는다.
- schedule `20 3 * * *`, KST start_date, catchup=False, nara_api Pool, 원천 retries2/backoff, Backend retries1/delay60초/execution_timeout60초 유지. readiness30분/completion10분/reschedule60초/soft_fail=False, HTTP 최대30초, max_map_length 초과 FULL 잘라내기 금지도 유지.
- snapshot_date는 시점 FULL의 표시 정보이며 과거 날짜로 과거 원천 상태를 복원하는 backfill을 보장하지 않는다. 새로운 운영 설정/secret/flag 없음.

## 7. 혼용·적용 순서와 rollback

| consumer / producer | 검증 계약 |
| --- | --- |
| 구 / 구 | 기존 full 및 기존 failure 동작 유지 |
| 신 / 구 | 요청 동일; 기존 상태에서 accepted absent/null 허용. 기존 BLOCKED를 partial로 추정하지 않음 |
| 신 / 신 | 네 상태 쌍·acceptedPair·보류·deactivated0 및 partial duplicate/replay 검산 |
| 구 / 신 | full은 기존 모양으로 소비 가능하지만 partial/partial duplicate는 unknown enum으로 실패. 호환 아님 |

설계상 순서는 MAT-268 소비자 확장/구 Backend 호환 검증 → 모든 실제 worker/bundle의 신 소비자 사용 확인 → MAT-267 전환이다. MAT-267 dependency는 계약/최종 wire 검증 의존이며 Backend 운영 배포를 무조건 먼저 하라는 뜻이 아니다. 구 producer 호환 때문에 MAT-268 단독 merge가 가능하되 실제 consumer/producer wire 대조는 최종 검증에서 완료해야 한다.

Backend writer의 rolling 혼용은 별도 위험이다. 구 writer는 APPLIED만 baseline으로 보므로 업종 writer/worker 배수와 신 writer 소유권 확보가 필요하다. 소비자 선행이 이 위험을 해결하지 않는다. 운영 배포·일시정지·재개·DB 실행은 이번 승인에 없으며 이 문서는 순서만 정의한다.

향후 Pipelines 배포는 기존 고정 helper `/usr/local/sbin/mate-deploy-pipelines <digest-ref>` 경로를 유지한다. 이번 변경으로 CI·권한·배포 명령을 바꾸지 않으며, 실제 운영 실행은 별도 승인 대상이다.

로컬 개발 환경의 Compose 검증은 `docker compose --env-file .env config --quiet` 명령을 사용해 전체 설정과 비밀값을 출력하지 않는다.

부분 결과 저장 후 구 consumer 또는 구 Backend binary로 단순 rollback하지 않는다. 신 consumer/호환 writer 유지 및 운영 승인 아래 신규 작업 정지/forward fix가 필요하다. stored partial을 지우거나 APPLIED로 위장하지 않는다. partial 전이면 구 계약 조합으로 되돌릴 수 있지만 활성 작업과 stored 결과를 확인해야 한다.

## 8. 정확한 허용 8경로

아래는 MAT-268의 넓은 Linear 허용 문구를 승인된 소비 기능에 한정한 경로다. 기본 범위 밖 변경이 필요하면 사유를 총괄에 보고하며 임의 확대하지 않는다.

1. `components/mate_pipelines/backend/industry_master_client.py`
2. `components/mate_pipelines/industry_master/sync_runtime.py`
3. `components/mate_pipelines/industry_master/sync_flow.py`
4. `components/mate_pipelines/pipeline_logging.py`
5. `tests/test_backend_industry_master_client.py`
6. `tests/test_industry_master_completion_runtime.py`
7. `tests/test_remote_errors_and_logging.py`
8. `implementation_plan.md`

sync_flow는 APPLIED-only 역할 설명을 새 terminal 의미에 맞추며 graph/정책은 바꾸지 않는다. 기존 `tests/test_industry_master_sync_runtime.py`, `tests/test_nara_industry_master_dag.py`, `tests/fixtures/industry_master_completion_runtime_dag.py`는 수정 없이 검사/runner로 사용한다. 공통 HTTP/task_execution, Nara parser/key, DAG 선언, Docker/CI/config/Backend 파일은 변경하지 않는다.

### fixture 전달과 포장 인프라 0변경

Backend 소유 원본은 `mate-api/src/test/resources/industry-sync/mat267-wire-contract.json`이다. 이 파일명을 Pipelines의 새 JSON 파일 생성 의무로 해석하지 않는다. 총괄의 축소안 지시에 따라 작은 실제 producer 사례 묶음을 기존 `tests/test_backend_industry_master_client.py` 안의 독립 JSON 문자열 상수로 보관한다.

원본 byte를 보존하는 Python literal을 기계적으로 만들고, 복원 bytes의 SHA256·producer 검증 테스트·소스 revision(미commit이면 base+실제 검증 파일 hash)·synthetic 여부와 coverage를 대조한 뒤 json.loads로 소비한다. 재직렬화/손편집한 값을 실제 HTTP 원본이라고 부르지 않는다. 작은 export 묶음을 제공하면 그 묶음 자체를 Backend가 실제 serializer로 검증하고 hash를 제공해야 한다. 전체 export에서 임의 subset을 만들어 전체 hash를 붙이지 않는다.

실제 Backend 구현 이전에는 승인된 계약에 따른 합성 예시로 client/runtime 구현을 진행할 수 있다. 그 예시는 실제 MockMvc 직렬화 증거와 구별한다. 최종 독립 test/review 완료 전에는 실제 producer fixture를 수령·대조한다. 실패 query/reprocess 등 Pipelines가 호출하지 않는 API 사례는 소비 범위 N/A로 명시한다. 기존 mat262 JSON/19사례/원본 SHA는 그대로 보존한다.

| 기존 경로 | 변경이 불필요한 근거 |
| --- | --- |
| 루트 .gitattributes | 기존 *.py text eol=lf가 적용됨. JSON 문자열 내용은 복원 byte hash로 검증 |
| tests/fixtures/.gitattributes | 새 JSON 파일을 만들지 않으므로 기존 mat262 -text 유지 |
| .dockerignore | 기존 client test가 이미 exact 허용됨 |
| ops/ci/runtime_context.py | 기존 Python 경로를 허용하며 모든 선택 입력의 commit bytes·SHA·manifest·전달 파일 집합을 검사 |
| tests/test_deployment.py | 기존 client test는 기존 Python 파일 목록에 포함됨 |
| ops/tests/test_ci_contract.py | 현행 allowlist/manifest/누락·변조 검사를 그대로 실행. 같은 전달 규칙의 추가 복제 불필요 |

이 전달 형식으로 8경로 안에서 완료한다. Backend의 실제 export 규모 때문에 inline 유지가 어렵다면 fixture를 추가 생성하기 전에 그 사유만 총괄에 보고한다. 이 가능성을 선제적 인프라 수정 승인으로 삼지 않는다.

## 9. 구현 단계와 독립 인계

1. client: 네 상태 쌍/accepted optional·필수/terminal 집계/partial duplicate ingest를 구현. old producer 실제 fixture와 새 계약 합성 예시를 소비하고 잘못된 응답을 거절한다.
2. runtime/로그: FULL/PARTIAL 최종10필드, known BLOCKED의 안전한 구분, 이벤트1/보류숫자1, 고정 revision을 구현한다. 기존 sensor graph를 그대로 사용하고 flow 역할 설명을 갱신한다.
3. 실제 producer fixture를 수령하여 existing test에 byte 보존으로 반영하고 기존 DAG.test/로그/혼용 회귀를 실행한다. 실제 wire 수령 전 검증 결과에는 ‘계약 예시’ 한계를 표시한다.
4. 최종 production diff와 실제 DAG graph를 implementation-self-audit로 PASS/FAIL/N/A 대조하고 모든 FAIL을 해소한 뒤 별도 test 대화로 인계한다.

이 순서는 승인된 설계의 구현 분해다. implement 대화의 전체 전략·각 coding step 상세 승인은 해당 workflow에서 기록한다. 설계 승인으로 전략/step 승인을 위조하지 않는다. test/review는 각각 별도 대화에서 실제 코드·실행 결과를 독립 평가한다. 신규/의미 변경 task/client/helper에는 역할 중심 한국어 docstring 또는 이유 주석을 검토한다.

## 10. 검증 기준과 정확한 명령

| 위험 | 필수 관측 결과 |
| --- | --- |
| 상태·집계 | 네 정상 쌍, 잘못된 조합/unknown/type/null/누락/음수/bool/string/float 거절. partial accepted absent/null/0·보류0·deactivated>0·unresolved/pending/failed>0·added+updated>accepted 거절. INCOMPLETE 확정 집계와 BLOCKED 변경 집계의 null 의미 유지 |
| 단위 | distinct raw/item 보류, 정상 pair 다수/item, 변경0 partial 인정, 관계0 full 인정. 정상 pair0+보류 BLOCKED. 허위 합계식 없음 |
| legacy | accepted absent/null의 full/incomplete/blocked 및 기존 mat262 fixture 보존. 구 consumer+신 partial 비호환을 명시 |
| XCom·업무 로그 | terminal10필드와 wire 상태 그대로, acceptedPair는 client 검산 전용. full INFO/FULL/보류0, partial WARNING/PARTIAL/양수보류. partial의 FULL 업무 이벤트0개, pending/실패의 terminal 업무 이벤트0개 |
| 실제 DAG | 10tasks/19edges/completion 단일 leaf. 단일 page mapping0·다중 page, first/mapped 실패, missing/failed/BLOCKED/zero total·timeout 회귀. 성공·경고 안도 실제 실패를 숨기지 않음 |
| identity·retry | 등록/post/partial completion 응답 유실에 동일 key/body/revision. extra GET/rebase/재수집0회, 409 즉시 중단. terminal replay 후 outcome 불변 |
| baseline | previousAppliedRunId가 partial ID여도 수용. 다음 full 이후 옛 partial replay 불변. DB chain/동시 sibling 원자성 자체는 Backend 검증 근거로 연결 |
| 보안 | 합성 raw/secret/free text 표식이 terminal XCom·로그·오류에 없음. logger allowlist와 실제 formatter 렌더링 모두 검사 |
| 전달 | 실제 producer JSON→Python literal 복원 byte 동일·SHA·provenance·사례 coverage 확인. 기존 test 파일을 현행 packaged image와 CI manifest가 소비 |

고정 Airflow3.2.1/Python3.13 verification 환경에서 현재 소스와 합성 metadata DB로 실행한다. 아래 첫 두 명령은 verification 환경 내부 명령이며, 호스트의 임의 Python/공유 DB로 실행하지 않는다. 외부 호출은 합성 URL/응답으로 제한한다.

```bash
# client/runtime/로그/정적 DAG 집중 검사
python -c 'import airflow; import unittest; unittest.main(module=None)' tests.test_backend_industry_master_client tests.test_industry_master_sync_runtime tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests tests.test_remote_errors_and_logging tests.test_nara_industry_master_dag -v

# 기존 실제 Task runner와 합성 metadata DB
python -c 'import airflow; import unittest; unittest.main(module=None)' tests.test_industry_master_completion_runtime.IndustryCompletionDagRuntimeTests -v

# inspect 공식 packaged-image full unittest/DAG QC; 합성 DB migrate 포함
bash ops/ci/verify_image.sh

# 공식 Python/PyYAML 검증 환경의 ops CI 계약 검사
python -m unittest discover -s ops/tests -p 'test_*.py' -v
```

컨테이너는 공식 verify_image.sh의 network none/read-only/tmpfs/합성 환경 격리를 따른다. focused 실행은 현재 소스/fixture를 읽는지 확인한다. 이전 이미지의 소스로 통과한 결과를 현행 diff 검증으로 사용하지 않는다. Backend Gradle/build/test/설치·운영 서비스는 Pipelines 대화에서 임의 실행하지 않는다.

## 11. 설계 검산과 남은 전달물

| 설계 항목 | 결론 / 근거 |
| --- | --- |
| D1 상태/API | 확정 — MAT-267 B의 4상태쌍, 요청 불변, acceptedRelationPairCount 추가 및 legacy absent/null |
| D2 집계 | 확정 — partial accepted>0/deferred>0, unresolved/missing/pending/failed/deactivated=0, add/update0 허용. item/pair/token 단위 구분 |
| D3 Airflow | 사용자 승인 — success + PARTIAL XCom + 보류 건수 WARNING, 기존 graph 유지 |
| D4 복구 | 사용자 승인 — 부분 게시 회차 고정, 다음 새 FULL 수집에서 갱신 |
| D5 호환/전달 | 확정 — consumer 선행 확장 가능, 실제 worker 확인 뒤 Backend 전환 계획. 기존 test inline fixture로 인프라0변경 |
| 독립 merge/import/test/review | 설계 PASS — 구 producer 호환 요청/응답, 가벼운 DAG 선언 유지, 합성 독립 검증 가능. 실제 구현 검사는 별도 workflow에서 수행 |
| rollback | 경계 명시 PASS — 부분 결과 저장 뒤 구 consumer/writer 단독 rollback 불가, 삭제/위장 금지. 운영 실행 승인은 별도 |
| 범위·보안 | 설계 PASS — 8경로, 관계/DB는 Backend 소유, raw와 secret을 결과/로그에 복제하지 않음 |

미결 제품 선택은 없다. 남은 전달/실행 의존은 다음 둘이다.

1. **Backend 실제 직렬화 fixture와 검증 provenance 수령:** 구현 이후 제공되는 증거다. 승인된 계약 예시로 consumer 구현을 시작할 수 있으나 최종 test/review 완료 전에 실제 producer와 대조해야 한다.
2. **총괄의 Linear 정합성 반영과 다음 대화 연결:** 허용8경로·검증 명령·설계 승인·의존 순서를 Linear에 반영하고 별도 implement/test/review 대화로 진행한다. 이 대화는 Linear를 수정하지 않는다.

이번 설계에서 수행한 것은 launcher/refresh/check, 필수 skill 적용, 코드/계획 대조, 기존 합성 fixture의 메모리 문자열 포장 byte 왕복 확인, plan 편집/검산이다. 제품/검사/fixture 코드는 바꾸지 않았고 제품 unittest/DAG QC/Backend 검증은 실행하지 않았다. 운영 배포·DAG 활성화/재수집/task clear·commit/push/PR 없음.

최종 설계 전달 검사: workflow check와 git diff --check PASS. approved/ready 및 issue metadata, 정확한 8경로의 실제 존재/중복0, plan 단독 diff와 빈 index를 확인했다. MAT-262 branch/plan SHA도 최초 값 그대로다. 기존 합성 wire의 INCOMPLETE 4사례는 final6counts가 모두 null임을 읽기 전용으로 대조했다. 이는 제품 test 실행 결과가 아니다.

설계 metadata는 approved/ready이며 design의 plan 승인만 기록한다. 구현 전략/step 승인 기록은 없다. 다음 implement 대화는 이 branch/plan에서 launcher와 check, 필수 skills를 수행하고 전체 전략부터 시작한다.

Inspect 문서 영향 후보: 업종 부분 게시, 다음 새 회차 복구, DAG success와 전체 반영의 구분. 최종 Wiki Update Check는 inspect가 판정한다.

## 12. 구현 실행 기록 — 2026-10-12

MAT-268 Linear를 재조회하여 In Progress, 허용 8경로, 검증 명령과 일괄 승인을 확인했다. 총괄이 전달하고 Linear에도 기록된 사용자 “합의 범위 안은 일괄 진행”은 Backend 최소 변경, Pipelines 부분 결과·경고, 검사 추가·실행, 리뷰 결함 수정에 대한 단계별 진행 승인이다. 새 범위·commit/push/PR·운영 실행은 포함하지 않는다. 설계 승인만으로 구현 승인을 추정하지 않았다.

- 전체 전략 `mat268-bulk-approved-consumer`: ① client 상태·집계·legacy 호환 ② runtime 최종 결과·로그·기존 DAG 검증. 각 step 전에 상세 전략을 사용자에게 표시하고 같은 일괄 승인 근거로 workflow approve/guard/complete를 기록한다. 코드 적용 주체는 이 implement 대화다.
- `mat268-client-contract`: client, 기존 client 검사 파일, 이 계획만 편집. 네 상태 쌍과 nullable 의미, terminal accepted/deferred/변경 상한을 검산한다. enum만 확장하는 대안은 모순된 성공을 놓치므로 사용하지 않는다. 요청·원문·retry 경계는 유지한다. 공식 격리 환경에서 client focused unittest로 확인한다.
- `mat268-runtime-outcome`: runtime, flow 역할 주석, logger의 이벤트1/숫자필드1, 기존 runtime/로그 검사 파일, 이 계획만 편집. 검증된 terminal만 최종10필드와 FULL INFO/PARTIAL WARNING로 반환한다. 실제 실패는 실패, revision은 고정하며 task/edge는 불변이다. 계획 §10의 focused 단위·정적 DAG와 실제 DAG runner를 순서대로 실행한다.
- 실제 MAT-267 fixture 미수령: 현재 새 부분 계약 검사는 승인된 합성 예시다. Backend 실제 serializer·DB 동작의 증거로 주장하지 않는다. 기존 MAT-262 fixture의 19사례와 SHA는 보존한다. 새 실제 wire의 byte 보존 literal/해시·provenance 대조는 수령 뒤 연결한다.
- 독립 test/review와 inspect의 full QC는 각 전용 대화 소유다. 이 구현의 focused 검사와 self-audit로 대체하지 않는다.

### Step 1 완료

`mat268-client-contract`: client/기존 client 검사/계획의 3경로만 변경. transport와 run-level 게시 검산을 `_validate_publication`으로 분리했다. ingest의 기존 한국어 docstring은 불변 body·귀속·안전한 DTO 역할을 유지하며, 새 helper와 validate_run_state의 한국어 docstring/단위 이유 주석을 확인했다. conventions: 요청·timeout·retry·ingest 원문과 필드 allowlist 보존, 새 raw/secret 출력 없음.

공식 Dockerfile verification target을 `mate-pipelines:mat268-verification`으로 build했다(이미지 `2a657268ce472f31163374ab86dc71964137d55567979f92fa11d4952683887d`). network none/read-only/tmpfs/cap-drop/no-new-privileges, 합성 환경으로 client module **16 tests PASS**, skip 0. Python 3.13.13/Airflow 3.2.1 확인 및 container 내부 client·검사 SHA256을 현재 소스와 대조했다(`e35dd90f…38f04`, `3560b420…72f17d`). 기존 MAT-262 19사례/원본 SHA 검증 포함. git diff --check PASS, index 비어 있음. 승인 전략과 차이 없음.

### Step 2 구현 및 집중 검증

`mat268-runtime-outcome`: runtime은 검증된 전체·부분 게시를 FULL/PARTIAL로 매핑하고 10필드만 반환한다. `_call`의 조회 기록 뒤 non-null terminal에서만 `INDUSTRY_SYNC_COMPLETED`를 출력한다. full INFO/보류0, partial WARNING/실제 양수 보류. acceptedPair는 client 검산에만 쓰고 로그에는 기존 operation/requestKey/status와 새 숫자필드 하나만 사용한다. BLOCKED는 고정 안전 사유로 실패하며 잘못된 wire와 구분한다.

flow 변경은 완료 wrapper의 역할 주석 한 줄이다. 공통 HTTP/task_execution/formatter/config와 DAG 선언, 배포 포장, fixture runner는 불변이다. production 4개 모듈 전체를 재독하여 transport/client 검산, task 완료 정책, orchestration, 로그 schema의 책임을 대조했다. runtime `_check_delivered_state`, `complete_industry_sync_run`와 내부 `complete`, flow의 완료 wrapper 주석을 갱신했다. logger는 기존 dataclass/enum에 필드만 추가하여 함수 동작을 변경하지 않았다.

현재 production/검사 7개 파일을 공식 verification 이미지 `c51bf771edaa42909ebed4e4b8a21a13b26353f0d20007f54e1051fd0282e8c4`에 담고 각 SHA256을 호스트와 container에서 일치 검증했다. Airflow 3.2.1/Python 3.13.13, 공식 격리 옵션과 합성 환경에서 §10 첫 focused 명령 **48 tests PASS**, skip 0. 기존 source/identity/retry/최대 mapping/정적 graph 검사 포함이다.

같은 immutable 이미지에서 §10 두 번째 실제 DAG runner 명령을 별도 network-none/read-only/tmpfs container의 신규 SQLite metadata DB migration 뒤 실행했다. **12 tests / 21 DAG runs PASS**, skip 0, exit 0, 1842.760초. 합성 실행 로그는 `/tmp/mat268-dag-runtime-validation.log`에 있다. 각 실패 실행에는 완료 XCom/업무 이벤트가 없고, 전체·부분 성공과 응답 유실 재시도, 단일 페이지 mapping 0개가 의도대로 종료됐다.

최종 focused 결과는 **48+12=60 tests PASS**이며 Step 1의 16개는 이 60개에 포함된다. 공식 Airflow 3.2.1/Python 3.13.13만 사용했다. 검증 후 production/검사 7개 SHA가 이미지 검산값과 여전히 일치하고, diff 정확한 8경로/git diff --check/빈 index를 확인했다. 새로운 검증 실패나 승인 전략 이탈은 없었다. inspect의 full unittest/DAG QC와 ops 전체 검사는 이 대화에서 실행하지 않았다.

두 coding step의 편집 승인은 각각 complete step으로 만료한다. 이후 `mat268-self-audit-record`는 최종 self-audit 증거를 이 계획에만 기록하는 단계다. 같은 일괄 승인 범위이며 production/검사 변경은 없다. 문서 검증은 workflow check와 git diff --check로 수행한다.

## 13. Implementation self-audit — 구현 인계

Linear MAT-268의 승인 계약, §3–8, 최종 production diff와 실제 graph/실행 결과를 다시 대조했다. 아래 PASS는 **소비자 구현과 이번 focused 검증**에 대한 판단이다. 새 Backend 실제 wire 대조와 독립 test/review가 완료됐다는 의미가 아니다. 필수 12항목 PASS, 미해결 FAIL 0.

| Area | 판정 | 근거 |
| --- | --- | --- |
| Approved contract | PASS | `backend/industry_master_client.py:_validate_publication`의 네 상태 쌍, 부분 accepted>0/deferred>0/deactivated=0, null/legacy 규칙. `sync_runtime.py:complete_industry_sync_run`의 FULL/PARTIAL 10필드 및 실패/대기 구분. client/policy 24개 검사와 실제 DAG 12개 검사 통과. |
| Scope | PASS | 최종 name-only가 §8의 정확한 8경로와 일치. production 4개, 검사 3개, 기존 설계 계획에 구현 기록 추가. API 요청/endpoint, parser/key, HTTP executor, Docker/CI/config, Backend, 운영 상태 변경 없음. |
| DAG graph | PASS | `sync_flow.py`는 완료 wrapper 주석만 변경. 변경하지 않은 `test_nara_industry_master_dag.py`가 10 tasks/19 edges/완료 단일 leaf/trigger rules를 검사해 PASS. 실제 단일 페이지 mapping 0개·다중 페이지·실패 전파도 PASS. 신규 TaskGroup/branch 없음. |
| Responsibilities | PASS | client가 transport와 응답 검산, runtime이 업무 완료 정책, flow가 연결, pipeline_logging이 allowlist를 소유한다. 정상 pair 해석·관계 변경·DB 보존은 Backend 소유이며 소비자에 복제하지 않았다. |
| Data boundary | PASS | 등록/post/completion body·key 불변. accepted 부재/null 보존, 정수 타입 엄격, 단위가 같은 added+updated 상한만 적용. 원문은 기존 ingestion 경계로 전달하고 최종 XCom/로그는 allowlist. MAT-262 원본 19사례 SHA `45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde` 유지. |
| Failure and recovery | PASS | 고정 revision의 full/partial 응답 유실 재시도, 409 즉시 실패, pending reschedule/timeout, BLOCKED·잘못된 partial·page/계획/전송 실패 검증 통과. 실패 DAG에는 terminal XCom/업무 이벤트가 없고 partial은 더 polling하지 않고 success로 종료. |
| Capacity and scheduling | PASS | schedule/catchup/KST/Pool/retry/backoff/priority/timeout/reschedule/soft_fail 정책 불변을 기존 정적 DAG 검사로 확인. max_map_length 초과 시 잘라내지 않는 기존 검사도 PASS. 새 backfill 의미·스케줄·동시성 설정 없음. |
| Configuration and security | PASS | 새 환경값/secret 없음, 가벼운 import 유지. import 중 환경/HTTP 접근 금지 검사 PASS. 합성 raw/auth/free-text 표식이 완료 XCom·로그에 없고 실제 formatter가 allowlist 밖 필드를 제외함을 확인. known BLOCKED와 일반 계약 오류의 사유는 고정 문자열이다. |
| Function documentation | PASS | 아래 7개 변경/신규 함수의 역할 주석 검토 완료. enum/dataclass의 기존 한국어 class 설명도 새 schema에 유효하며 logger 함수는 변경하지 않았다. 필수 주석 생략 없음. |
| Maintainability | PASS | production 4개 모듈 전체 재독. `_validate_publication`으로 게시 상태 증거를 분리하고 기존 HTTP/오류/logger 경계를 재사용했다. event 1개/숫자필드 1개만 추가, accepted를 결과/로그에 중복 복제하지 않는다. |
| Validation integrity | PASS | 공식 verification image `c51bf771…282e8c4`, Airflow 3.2.1/Python 3.13.13. 현재 production/검사 7파일 SHA 대조, 48+12=60 tests PASS/skip0, 실제 21 DAG runs. synthetic HTTP와 신규 임시 metadata DB만 사용했고 생산 성공 조건·기존 graph 기대값을 낮추지 않았다. |
| Residual risk | PASS | 새 실제 producer fixture 미수령을 아래에 미검증 의존으로 명시했다. 부분 상태 저장 후 구 consumer/writer 단순 rollback 불가 및 consumer 선행 전환은 §7에 유지. 운영 실행·독립 test/review·inspect full QC를 수행했다고 주장하지 않는다. |

Production 함수별 주석 결정:

- `industry_master_client.ingest_page`: 기존 한국어 docstring 유지. 불변 body 전달/귀속·접수 상태 검증/안전한 DTO라는 역할에 부분 duplicate publication 수용이 포함된다.
- `industry_master_client._validate_publication`: 신규 한국어 역할 docstring, item/token과 pair 단위가 다른 이유 주석 적용.
- `industry_master_client.validate_run_state`: 조회·완료 공통 검산과 legacy accepted 필드 부재 보존을 설명하도록 갱신.
- `sync_runtime._check_delivered_state`: receipt 검산, 고정 BLOCKED 사유와 일반 계약 오류 구분을 설명하도록 갱신.
- `sync_runtime.complete_industry_sync_run` 및 내부 `complete`: 고정 revision, 전체/부분 결과, 최소 결과 필드와 terminal INCOMPLETE 실패 역할을 설명하도록 갱신.
- `sync_flow`의 완료 wrapper: 전체·부분 검산 결과가 최종 success가 된다는 역할 설명으로 갱신. 연결/정책 코드 변경 없음.

### 남은 외부 검증 의존과 N/A 경계

- **미수령/미검증:** MAT-267의 실제 serializer export와 검증 provenance. 현재 새 상태 예시는 `partially_applied`의 합성 계약 예시다. 실제 producer wire byte 보존 literal, 원본 SHA, producer 검증 test/source revision 또는 base+검증 파일 hash, synthetic 표시/coverage 대조는 수령 뒤 기존 client 검사 파일 안에서 연결해야 한다. 이 의존은 최종 독립 test/review 완료 전에 닫는다. consumer 구현을 위한 계약 결정이나 추가 허용 경로는 필요하지 않았다.
- **N/A — Backend 소유:** DB no-deactivation의 실제 보존, 게시 동결/다음 full/옛 partial replay/동시 sibling 원자성, failure query/reprocess API 자체 검증. 소비자는 `deactivatedRelationCount=0`, 저장된 응답 유지, baseline ID 수용을 검산했으며 DB 내부 증명으로 확대하지 않는다.
- **N/A — 이번 implement 권한/단계 밖:** 운영 배포·SSH·운영 DB·재수집·DAG 활성화/task clear, commit/push/PR, 별도 독립 test/review와 inspect full QC. 별도 대화를 만들거나 메시지를 보내지 않았다. Linear는 조회만 했고 In Progress를 유지한다.
- Inspect 문서 영향 후보는 기존 §11의 한 줄을 유지한다. 장기 문서 수정 여부는 여기서 확정하지 않았다.

이 인계의 구현 self-audit에는 미해결 FAIL이 없다. 총괄이 실제 wire 의존과 별도 test/review를 이어서 관리한다.

## 14. 독립 test matrix — MAT-268

독립 test 대화는 실제 Linear(여전히 In Progress), approved/ready 계획, base `40595fd4e6caa73a62c5c10d8e893e8a74cad011` 대비 diff, 기존 검사 전체와 MAT-267 최종 계획 §1–13을 직접 읽었다. 필수 pipeline-test-planner / airflow-task-implementer / diagnose를 적용했다. 구현자의 self-audit은 결론이 아니라 확인할 증거로 사용한다.

승인 label은 `mat268-independent-boundaries`다. Linear와 전달문에 있는 사용자의 “합의 범위 안은 일괄 진행”을 테스트 추가·실행에 적용해 matrix approve / guard를 기록한다. 편집은 기존 client test, completion runtime test, 이 계획에 한정한다. production 변경이 필요하면 재현 근거와 함께 총괄에 보고하며 이번 matrix로 제품 계약을 확대하지 않는다.

| ID / 우선순위 | 독립 위험·반례 | 기존 coverage / 추가 검사 | focused 명령 |
| --- | --- | --- | --- |
| T1 / P0 | 상태 혼합·PARTIAL의 FULL 위장, bool/실수/문자열·누락/null 성공 오인 | 기존 네 상태·terminal 증거·legacy 검사 유지. BLOCKED까지 accepted 타입, PARTIAL의 모든 필수 숫자 타입 및 GET/POST 귀속·페이지 합계 오류 추가 | C1 |
| T2 / P0 | item/pair/token/worker 이력의 단위 혼동, 변경0 partial 오인 | 기존 pair>item, partial add/update0, 관계0 full. nonzero final counts·deferred=total·전 worker PROCESSED partial의 실제 runtime 결과/로그 보존 강화 | C1, C2 |
| T3 / P0 | partial duplicate 접수가 잘못된 귀속·FAILED를 덮음 | 기존 duplicate/identity 검사와 별도로 PARTIALLY_COMMITTED 응답의 귀속/FAILED/duplicate 타입 오류 반례 추가 | C1 |
| T4 / P0 | 대기→partial 동안 revision 재설정·추가 GET·원문 재수집 | 기존 응답 유실·409/replay + 여러 pending 응답 revision 변화 뒤 partial. 실제 DAG reschedule→partial 1회 추가 | C2, C3 |
| T5 / P0 | 오류를 PARTIAL로 삼킴·결과/업무 경고 유출 | 기존 BLOCKED/잘못된 partial/timeout + PARTIAL receipt 불일치, 마지막 시도의 timeout/연결/408/429/503 오류와 willRetry=false 검증 | C2 |
| T6 / P1 | 10필드 XCom/INFO·WARNING/경고1개·숫자1개·비밀/원문 누출 | 기존 formatter/allowlist, 새 반례의 예외·로그 표식 검사 및 pending 동안 terminal 이벤트0 → partial 이벤트1 | C2, C4 |
| T7 / P1 | graph10/edges19·단일 leaf·reschedule/retry/timeout·import I/O 회귀 | 기존 실제 DAG 12 tests/21 runs 로그와 불변 runner/diff 대조. 정적 graph6개 독립 실행. 전체 DAG 집합을 반복하지 않고 C3만 추가 | C3, C5 |
| T8 / P0 | 실제 producer와 합성 예시를 혼동·구 fixture 변조 | MAT-262 원본19사례/SHA 유지. MAT-267 exact-byte literal/SHA/provenance는 실제 수령 전 **PENDING 실제 wire** | C1, 수령 후 추가 |

공식 verification image의 Airflow3.2.1/Python3.13 환경에서 실행한다. 수정한 검사는 공식 Dockerfile verification target으로 다시 포장하고 현행 7파일 SHA를 대조한다. 합성 URL/신규 임시 metadata DB, network none/read-only/tmpfs/cap-drop/no-new-privileges만 사용한다. host Python, Backend Gradle/DB, full QC 중복은 사용하지 않는다.

```bash
# 공통 실행 접두어 (verification 컨테이너 내부)
# python -c 'import airflow; import unittest; unittest.main(module=None)'
# C1: tests.test_backend_industry_master_client -v
# C2: tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests -v
# C3: tests.test_industry_master_completion_runtime.IndustryCompletionDagRuntimeTests.test_pending_completion_reschedules_to_partial_with_fixed_revision -v
# C4: tests.test_remote_errors_and_logging -v
# C5: tests.test_nara_industry_master_dag tests.test_industry_master_sync_runtime -v
```

DB 관계 보존·게시 동결·sibling 원자성 자체는 Backend 소유 N/A다. consumer의 count/응답 검산으로 DB 내부 보존을 증명했다고 하지 않는다. inspect full QC는 §10의 `bash ops/ci/verify_image.sh`와 공식 Python/PyYAML 환경 `python -m unittest discover -s ops/tests -p 'test_*.py' -v`로 인계한다. 결과는 아래에 실제 실행 후 기록한다.

### 독립 실행 결과 — 2026-10-12

- **이번 직접 실행: 55 tests PASS / 실패0 / skip0.** C1+C2+C4+C5를 한 번 실행해 client19 + completion policy11 + 기존 runtime10 + logging8 + 정적 DAG6 = **54 tests**, 0.289초, exit0. 이어 신규 C3 **1 test / 실제 DAG run1**, 31.816초, exit0. 추가한 test method는 단위6 + DAG1이며, 기존 terminal 결과 검사에는 nonzero 집계/보류=total/전 worker PROCESSED 반례를 넣었다. subTest 조합은 별도 test 수로 부풀리지 않았다.
- 공식 Dockerfile verification target 새 이미지 `sha256:96f4e02efcff0404887a3c46902a201fdd141a9cdc49f784bc505919ddd00830`, Airflow3.2.1/Python3.13.13. production4/test3의 실제 container SHA를 호스트와 대조해 전부 일치했다. 검증 후에도 7파일 SHA는 동일하다. 기존 MAT-262 fixture SHA `45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde`와 19사례 검사가 통과했다.
- 기존 구현 증거도 직접 대조했다. 이전 이미지 `c51bf771…282e8c4`의 7파일 SHA가 독립 편집 전과 전부 일치했고 Python/Airflow 버전도 일치했다. `/tmp/mat268-dag-runtime-validation.log`는 **12 tests / 21 DAG runs = 의도한 성공7 + 실패14**, 마지막 OK와 실제 시나리오 assertion에 부합한다. 이 12개는 이번에 재실행한 55개에 합산하지 않는다. production/기존 fixture DAG/정적 graph 검사는 변경하지 않았으며 기존 시나리오를 바꾸는 분기는 추가하지 않았다.
- C3 로그118행에 completion task `new_state=up_for_reschedule`, 이어 같은 try_number=1로 성공이 기록됐다. 새 검사는 readiness revision7, pending 응답 revision8, terminal revision9에서도 completion body revision7 두 번, 추가 GET0/재수집0, 10필드 PARTIAL XCom, WARNING 이벤트1개를 확인했다.

| Matrix | 결과 / 실제 근거 |
| --- | --- |
| T1 | PASS — client19: 네 상태 쌍·legacy absent/null·BLOCKED accepted strict type·PARTIAL 숫자 타입·GET/POST 귀속/합계/위장 거절. 안전한 계약 오류와 응답 close 검증. |
| T2 | PASS — pair/item/token 단위 독립, add/update0 partial, 관계0 full, deferred=total 및 nonzero 최종 집계를 결과와 경고에 그대로 보존. |
| T3 | PASS — PARTIALLY_COMMITTED 접수에서도 FAILED/unknown·다른 run/page/key·잘못된 ID/duplicate를 거절. 기존 body/retry 보존 검사 포함. |
| T4 | PASS — policy의 여러 pending→partial, 응답 유실/replay/409 no-rebase, 실제 reschedule→partial 1 run. |
| T5 | PASS — BLOCKED와 계약 오류 구분, receipt 불일치, timeout/connection/408/429/503의 마지막 시도에도 예외 유지·ERROR/willRetry=false·terminal 이벤트0. |
| T6 | PASS — exact10필드, FULL INFO/PARTIAL WARNING, 업무 이벤트1/보류 숫자1. 합성 private 표식이 결과·예외·실제 formatter 출력에 없음. |
| T7 | PASS — 정적6개 + 기존 runtime10개 및 위 DAG 증거. graph10/19·단일 leaf·reschedule/retry/timeout·실제 identity·import HTTP/env 접근 금지 유지. |
| T8 | **일부 PASS / PENDING 실제 wire** — 구 fixture hash/19사례는 PASS. MAT-267 실제 serializer export·SHA·검증 provenance는 미수령이므로 연동 PASS 또는 전체 test 완료로 선언하지 않는다. |

**Production findings: 0.** 추가 반례 실패0으로 production을 수정하지 않았다. 테스트 결함 수정이나 계약 변경도 없었다. Docker socket 접근의 첫 sandbox 시도는 권한 오류였고, 승인된 격리 검증을 도구의 escalation 경로로 실행해 해결했다. 이를 제품 테스트 실패로 계산하지 않는다. 새 무거운 full QC·Backend Gradle/DB·운영 실행·외부 상태 변경·다른 대화 생성/전송·commit/push/PR은 수행하지 않았다. Linear In Progress는 유지한다.

재현 명령은 다음과 같다. 두 명령 모두 같은 immutable 이미지에서 공식 격리 옵션(`--rm --pull never --platform linux/amd64 --network none --read-only --tmpfs /tmp:rw,nosuid,size=1g --cap-drop ALL --security-opt no-new-privileges`)과 합성 환경(`AIRFLOW_HOME=/tmp/airflow`, SQLite `/tmp/airflow/airflow.db`, `MATE_RUNTIME_IMAGE_QC=1`, `MATE_BACKEND_BASE_URL=http://backend.test`, 합성 token), `/bin/bash -euc`로 실행했다.

```bash
python -c 'import airflow; import unittest; unittest.main(module=None)' tests.test_backend_industry_master_client tests.test_industry_master_sync_runtime tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests tests.test_remote_errors_and_logging tests.test_nara_industry_master_dag -v

# 별도 신규 임시 metadata DB 컨테이너에서
airflow db migrate
python -c 'import airflow; import unittest; unittest.main(module=None)' tests.test_industry_master_completion_runtime.IndustryCompletionDagRuntimeTests.test_pending_completion_reschedules_to_partial_with_fixed_revision -v
```

로그와 SHA256:

- `/tmp/mat268-independent-focused.log`: `6d777a6d736c7a1f7f210a58a651a25f87bc84727de595f0917827d7bc481830`
- `/tmp/mat268-independent-dag.log`: `895f9d9f3b523b9d8e70cfbd318f9186ef1b9bb02b78d03a2362f364fd593f63`
- 기존 `/tmp/mat268-dag-runtime-validation.log`: `f62f07b646cc72080ba14a08edaf0ada52800dc5b1c2d192e2ff77f652e42a3b`
- 현행 client test: `f80e15b654c1c8e196a0592fbe9fc61988c10a12fdf63e01f303b613603aa4d9`; completion test: `bab8197fd65115191873852e2d67685959792cc1627e0201d9016fd12046a3d0`. 나머지 검증 파일 해시는 focused log 첫8행에 있다.

남은 T8은 총괄이 `mat267-wire-contract.json`의 경로/원본 SHA/serializer 검증 test·결과/source revision 또는 base+검증 파일 hash를 제공하면 이어서 수행한다. 원본 전체 bytes를 기존 client test의 JSON literal로 담고 복원 hash·synthetic/provenance·사례 coverage를 확인한 뒤 client로 소비한다. fixture 사례의 Backend DB 동작까지 Pipelines 검증으로 주장하지 않는다. 파일 추가나 CI 포장 확대는 필요하지 않다.

독립 review 연결은 총괄 소유이며 T8 pending을 함께 전달한다. inspect 명령은 §10의 `bash ops/ci/verify_image.sh`, 공식 Python/PyYAML 환경의 `python -m unittest discover -s ops/tests -p 'test_*.py' -v`다. 이 test 대화는 문서 영향 최종 판정을 하지 않는다.

## 15. T8 실제 producer fixture 소비 재개

아래 PENDING은 수령 당시의 이력이다. 현재 test의 최종 판정과 producer 검증 시점은 §17에 기록한다.

총괄이 MAT-267 실제 HTTP 검증31개 성공과 fixture 전달을 알려 T8을 재개했다. test launcher / refresh-rules / check를 다시 수행하고, 같은 인간 일괄 승인 아래 matrix label `mat268-producer-wire-t8` approve / guard를 기록했다. 기존 필수 skills를 계속 적용한다. 변경은 기존 client test, completion runtime test, 이 계획으로 한정하며 production/fixture JSON/CI 포장은 수정하지 않는다.

수령 원본: `/Users/sanghoon/Desktop/shoon/project/mate/.worktrees/mate-backend-mat267/mate-api/src/test/resources/industry-sync/mat267-wire-contract.json`, UTF-8 **54,038 bytes**, SHA256 `e6b0318b9c47fce24c1816b0d002546c6710977874d38bfc7bde780f1aa0e834`. 같은 worktree의 `mate-api/build/generated-fixtures/mat267-wire-contract.json`과 실제 cmp/hash가 일치한다. 원본 전체를 손편집/부분 추출 없이 기존 client test의 인접 JSON 문자열 literal로 기계적으로 포함한다. Python 문자열을 UTF-8로 복원한 bytes의 길이와 SHA를 검증한다.

독립 provenance 조사: `IndustryMasterSyncWireContractTest.actualPartialHttpSerializationMatchesMat267Fixture`의 MockMvc exchange, 실제 상태 전이, export 생성과 UTF-8 전체 문자열 대조를 읽었다. XML에 해당 테스트를 포함한 wire tests2 / failures0 / errors0 / skipped0을 확인했다(timestamp `2026-10-12T10:56:13.640Z`). 읽은 테스트 source SHA는 `0c7aae207aa77e8bc2e66d7f166991b855bde7f5b3dbad39216b622357d63bf6`, fixture base는 `3362b72962a2d8757fafd7565aad48bc3cfcfee6`이다. Backend 전체31개를 여기서 실행한 것은 아니며, 최종 source diff identity는 총괄 전달 전 **PENDING provenance closure**다.

이 export는 실제 MockMvc 응답을 JSON 객체로 모아 직렬화한 artifact다. 보존 SHA는 artifact 전체 bytes이며 개별 HTTP response의 공백/필드순서까지 raw transport bytes로 보존한 증거라고 주장하지 않는다. 소비자 transport test는 저장된 envelope 객체를 합성 HTTP 응답으로 소비한다.

| T8 세부 항목 | 전략·완료 기준 | focused 검사 |
| --- | --- | --- |
| T8a | 원본 전체 복원54,038bytes/SHA/base/producer test/synthetic flag와 actual40·파생6/14를 구분. 원본 MAT-262 19사례/SHA 보존 | 기존 client module |
| T8b | actual40 중 등록11·조회4·완료11·접수2 = 28개를 해당 공개 client 함수로 소비. URI/request body/auth/timeout/stream/close와 결과 DTO 검산. run ID는 요청 경로, producer key는 등록 요청을 기준으로 대조 | Mat267BackendWireFixtureTests |
| T8c | 실패 목록 조회12개는 Backend 관측 endpoint로 명시적 N/A 집합. 파생 호환6개 absent/null 보존 및 파생 잘못된14개 거절. 실제 HTTP 검증 수로 합산하지 않음 | Mat267BackendWireFixtureTests |
| T8d | actual completion11개를 runtime에서 FULL3/PARTIAL4/pending1/BLOCKED3으로 구분. 10필드·경고/INFO·보류수·원래 상태·revision0 replay·추가 GET0 보존 | IndustryCompletionPolicyTests |

공식 verification image를 새 소스로 재포장하고 7개 production/test 해시 및 원본 fixture 복원 해시를 확인한다. focused 명령은 공식 Airflow3.2.1/Python3.13 컨테이너 내부에서 `python -c 'import airflow; import unittest; unittest.main(module=None)' tests.test_backend_industry_master_client tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests -v`다. T1–T7 production/graph는 변경하지 않아 실제 DAG 전체를 반복하지 않는다. 최종 provenance 전에는 전체 연동 closure를 선언하지 않는다.

### T8 소비 검증 결과

**T8a–T8d 소비 검사 PASS / 최종 producer provenance closure PENDING.** 이번 직접 실행은 client24 + completion policy12 = **36 tests PASS**, 0.136초, 실패0/skip0/exit0이다. 새 test method는 client5 + runtime1 = 6개이며, 이전 test 실행과 겹치는 검사를 누적해 고유 test 수로 보고하지 않는다. 실제 HTTP 사례 수40, 소비 사례28, 파생 사례20도 unittest method 수와 별도로 센다.

- T8a PASS: 원본54,038bytes의 Python literal 복원 SHA가 `e6b0318b9c47fce24c1816b0d002546c6710977874d38bfc7bde780f1aa0e834`와 일치한다. base/test명/synthetic/provenance를 확인했고 기존 MAT-262 hash와 19사례 검사도 통과했다.
- T8b PASS: 실제 응답28개를 등록11·GET4·completion11·ingest2의 공개 client 함수로 검산했다. 고정 요청 body/URI/auth/timeout/stream과 response close, 입력 비변경/전체 DTO 보존을 확인했다. partial GET/replay 결과 일치, revision0 replay, add/update0 partial, 관계0 full, 전 worker PROCESSED인 partial, 다음 run의 partial baseline을 대조했다.
- T8c PASS/N/A: 파생 legacy6개는 absent/null 의미를 보존하고 파생 invalid14개는 모두 거절했다. 실제 HTTP40개 중 실패 조회12개는 명시적 N/A이며 해당 API 지원을 구현하거나 transport 일반 호출로 소비 검증을 가장하지 않았다.
- T8d PASS: 실제 completion11개는 FULL3/PARTIAL4/pending1/BLOCKED3으로 판정됐다. terminal7개는 원래 wire 상태·최종6집계를 보존한 exact10필드와 이벤트1개/올바른 level·보류수, 나머지4개는 terminal 이벤트0을 확인했다. 모든 요청은 원래 expectedRunRevision을 유지했고 GET은 추가되지 않았다.
- Production findings 0, consumer/producer 계약 불일치 0. production과 DAG graph/정책은 수정하지 않았다. 이 결과로 Backend DB 내부 불변성이나 운영 연동까지 증명했다고 주장하지 않는다.

검증 이미지: `sha256:6cc6bc267cb76f6eb3724db04c896721d70568bf4429b6f8adb15c360723d76e`, Airflow3.2.1/Python3.13.13. §14의 공식 격리 옵션·합성 환경으로 실행했으며 host Python이나 Backend build/test/DB는 실행하지 않았다. 현행 production4/test3의 SHA가 이미지와 일치한다. client test SHA `4ccb003df96d3d72c5d60f56fe715ba3e86ddf54bd6055ba653c96a08ba08146`, completion test SHA `b54d56aae2ab6177fea710ca3137d7b4d39ded8fcb5e3c6304483657d71ffade`; 나머지 production4/logging test는 §14 검산값과 동일하다. 로그 `/tmp/mat268-wire-focused.log` SHA는 `158615bf3504bde20f47aab54f74173e5c32d1d8fad37e477fff5dbf10bb0c4a`다.

남은 항목은 총괄이 전달할 Backend 최종 source diff identity·최종 검증 provenance와 이 fixture hash의 연결이다. 새 fixture가 달라지면 bytes를 다시 대조하고 해당 focused 검사를 갱신한다. 그 전에는 최종 T8 closure/전체 test 완료를 선언하지 않는다. 독립 review가 아래에 앞선 검토 기록을 추가했으므로 내용은 보존하고 중복 절번호만 §16으로 정리했다. 새 wire diff와 결과의 최종 review는 총괄이 연결한다. Inspect 명령은 §10 그대로이며 운영/commit/push/PR/Linear 변경은 없다.

## 16. 독립 review — 현재 소비자 범위 통과 / 최종 wire gate PENDING

이 절은 fixture 수령 전 review의 시점 기록이다. 실제 wire를 반영한 최종 review 판정은 §18에 있다.

2026-10-12 KST, review 대화 `01a12fa2-b24d-75b2-86a7-f18a91ea3ece`에서 `.agents/bin/workflow review`, refresh-rules, check 및 필수 pipeline-conventions-check / pipeline-test-planner / diagnose를 직접 읽고 적용했다. 실제 Linear MAT-268을 재조회해 In Progress, 정확한 8개 allowed_files, done_when/non_goals/risk_checks 및 “합의 범위 안은 일괄 진행” 승인을 확인했다. HEAD/base는 `40595fd4e6caa73a62c5c10d8e893e8a74cad011`, branch는 `codex/MAT-268-industry-partial-outcome`이다.

구현·test의 결론을 정답으로 삼지 않고 base 대비 actual diff, 변경 production 4개 모듈 전체, 관련 transport/executor, 새·기존 검사와 실제 로그를 읽었다. Backend는 MAT-267 approved/ready 계획의 확정 계약을 read-only 대조했다. 장기 맥락은 recovery-and-readiness 한 문서를 참고했으며 문서 갱신 여부는 판정하지 않는다.

### Finding 처리표와 승인 기록

| 항목 | severity / 위치 | 영향·근거 | 처리 |
| --- | --- | --- | --- |
| 현재 diff의 수정 필요 결함 | P0/P1/P2/P3 모두 0건 / 아래 관점별 위치 | 네 상태·집계·실패 전파·identity·로그 및 현재 합성 검증에서 재현 가능한 결함을 찾지 못함 | 제품/테스트 수정 없음. 채택·거절할 제품 finding 없음 |
| T8 실제 producer 검증 공백 | 제품 severity N/A; 품질 gate T8/P0 / `tests/test_backend_industry_master_client.py:120`, 이 계획 §8·§14 | `partially_applied`는 합성 예시임을 명시하며 실제 MAT-267 serializer bytes/SHA/provenance가 아직 전달되지 않음. 새 producer 호환성은 이 증거로 확정할 수 없음 | **PENDING 유지**. 외부 증거 대기를 제품 결함으로 바꾸거나 전체 review 완료로 처리하지 않음 |

사용자의 기존 일괄 승인은 합의 범위 내 리뷰 결함 수정과 검증에 유효하다. 실제 결함 수정은 0건이므로 수정·재검증을 수행했다고 기록하지 않는다. 이 review 결정 기록만 기존 `implementation_plan.md`에 저장하기 위해 `approve review-fixes mat268-review-record`와 `guard edit mat268-review-record`를 실행했다. 이 label은 workflow가 문서 편집에도 요구하는 guard를 충족하며, 새 제품 finding이나 범위 확장 승인을 뜻하지 않는다. 편집은 apply_patch만 사용했다.

### 네 관점과 계약 대조

아래 production 경로 prefix는 `components/mate_pipelines/`다. PASS는 현재 소비자 코드·확정 계약·확인한 검증 범위에 한정한다.

| 관점 / 계약 | 판정 | 독립 근거 |
| --- | --- | --- |
| Python·Airflow / 책임·주석 | PASS | `backend/industry_master_client.py:106,136`은 wire 검산, `industry_master/sync_runtime.py:180,209`는 완료 정책, `industry_master/sync_flow.py:11,64`는 graph/sensor, `pipeline_logging.py:22,48,87`은 로그 schema를 소유한다. production 4개 모듈 전체에서 parsing/DB 쓰기 책임 추가 없음. 신규·의미 변경 함수 7곳의 한국어 역할 주석/단위 이유 주석 확인. import에 실행 HTTP/DB/환경 읽기 추가 없음 |
| Orchestration·자원 / 실패·복구 | PASS | `sync_flow.py:7,53,58,64,70`의 10 tasks/19 edges/단일 completion leaf, join none_failed_min_one_success, 두 sensor all_success·bounded reschedule·timeout·retry·Pool 정책 유지. `sync_runtime.py:191,209`는 readiness revision을 고정하고 pending만 대기, partial 즉시 terminal, 409 rebase/추가 GET/재수집 없음. transport 오류는 기존 executor에서 재시도 또는 실패로 전파 |
| 데이터 / 상태·단위·호환성 | PASS | `industry_master_client.py:98,106,136,170`의 네 정확한 상태 쌍, 엄격한 int, legacy accepted absent/null 보존, 부분 accepted>0/deferred>0/deactivated=0/unresolved=0, delivery 합계와 receipt 일치 검산. added+updated만 accepted와 같은 pair 단위로 비교. pair>item, 변경0 partial, 관계0 full, worker 과거 partial과 run terminal을 구분. 요청 body·키 불변, duplicate partial 및 previousAppliedRunId 수용 |
| 데이터·보안 / 관측 결과 | PASS | `sync_runtime.py:180,222,229`에서 정상 terminal만 정확한 10필드와 FULL/PARTIAL 결과로 반환. full INFO/partial WARNING, terminal 업무 이벤트1개 및 보류 숫자1개. BLOCKED 사유 고정, 잘못된 집계는 일반 계약 오류. 응답 extra/free text/raw/auth를 복제하지 않음. `pipeline_logging.py:133,163`의 allowlist 렌더링과 원문 수집 반환값 로그 억제 유지 |
| 검증 무결성 / oracle·mock | PASS — T8 제외 | client의 상태 Cartesian 반례·타입/누락/합계·단위 경계, runtime의 exact10필드·고정 revision·실패 이벤트0, formatter 실제 출력 검사를 확인. mock은 HTTP/원천 경계에 있고 production 검산을 우회하지 않음. DAG fixture는 실제 build_sync_flow를 사용하며 대기시간/재시도 조정은 테스트 한정; 불변 production 정책은 별도 정적 assertion으로 확인. 실패 run은 task/DB XCom과 완료 이벤트 부재까지 검사 |
| done_when | 현재 범위 PASS / 최종 PENDING | 부분을 FULL로 치환하지 않으며 기술·페이지·차단·계약 오류를 성공으로 삼키지 않는다. 실행 identity/원문 귀속/고정 revision/최소 XCom·경고와 기존 full/failure 회귀를 확인했다. 실제 MAT-267 wire 대조와 그 후 최종 독립 test/review는 아직 닫지 않음 |
| non_goals | PASS | exact 8개 diff와 빈 index 확인. 운영 실행·배포·DB·권한 변경, Backend 제품 수정, 원문 재해석, 다른 대화 생성/전송, commit/push/PR, Linear 변경 없음 |
| risk_checks | 현재 범위 PASS / wire PENDING | unknown/혼합 enum, 잘못된 타입·집계, PARTIAL 위장, 무한 대기/재수집, 구 producer, 누출, import 외부 I/O를 위 코드·반례·graph로 연결. 구 consumer+신 partial 비호환 및 신 consumer+신 producer 실제 wire 의존은 §7/T8 그대로 유지 |

### 검증 증거의 직접 대조와 한계

- 현행 production4/test3의 SHA256을 호스트에서 구한 뒤 공식 immutable verification image `sha256:96f4e02efcff0404887a3c46902a201fdd141a9cdc49f784bc505919ddd00830` 내부에서 직접 대조했다. **7파일 전부 일치**, Airflow **3.2.1**, Python **3.13.13**이다. 기존 mat262 JSON, 실제 DAG fixture, 정적 DAG test, 기존 sync runtime test의 SHA도 일치했다.
- §14의 focused/DAG/기존 DAG 로그 세 파일 SHA를 직접 계산해 기록된 값과 일치함을 확인했다. 독립 test 결과는 **54 tests + 1 test = 55 PASS, skip0**이고 새 DAG 로그는 completion `up_for_reschedule` 후 같은 try_number=1의 성공을 보여 준다. 이 review가 테스트 55개를 새로 실행한 것은 아니다.
- 기존 `/tmp/mat268-dag-runtime-validation.log`의 `DagRun Finished`를 직접 세어 **21 runs = 성공7 + 의도한 실패14**, 마지막 **12 tests / OK**를 확인했다. 해당 이미지 `sha256:c51bf771edaa42909ebed4e4b8a21a13b26353f0d20007f54e1051fd0282e8c4`에서 production4와 DAG fixture/정적 DAG test SHA를 직접 읽어 현행과 일치함을 확인했다. 과거 12개 검사를 현재 55개에 합산하지 않는다.
- 새 결함·수정·재현 필요가 없으므로 diagnose의 가설/계측 단계나 focused 재실행을 만들지 않았다. 이번 review의 실행 검증은 source/image/log 해시 대조, workflow check, diff --check와 범위 확인이다. Docker는 두 공식 이미지에서 버전·해시 읽기만 수행했고 network none/read-only/tmpfs/cap-drop/no-new-privileges/자동 정리를 사용했다. full QC나 Backend Gradle과 겹치는 테스트는 실행하지 않았다.
- 합성 HTTP 검사는 Backend의 DB 관계 보존·게시 동결·다음 full 정리·sibling 원자성을 증명하지 않는다. 이것들은 MAT-267 소유 N/A이며 실제 producer 검증 근거와 별도로 연결해야 한다. 운영에서 경고를 누가 확인하는지, 외부 알림, 전역 exactly-once 로그까지 보장하지 않는다.

### 총괄·Inspect 인계

현재 **미해결 제품 P0/P1 0건**, 제품/테스트 수정0, **T8 PENDING으로 최종 review 미완료**다. 총괄이 실제 serializer export의 원본 경로·SHA·synthetic 표시·producer 검증 test/result·source revision 또는 base+검증 파일 hash를 전달하면, 별도 test에서 기존 client test에 byte 보존 literal을 연결하고 consumer 검증을 마친 뒤 이 review도 그 diff와 결과를 재검토한다. 확인 전 전체 연동 PASS·release 승인·최종 review 완료를 선언하지 않는다.

그 후 Inspect가 §10의 공식 full unittest/DAG QC와 ops 계약 검사를 실행하고 장기 문서 갱신 여부를 최종 판단한다. Linear는 In Progress를 유지하며 commit/push/PR 및 운영 실행은 별도 승인 경계다.

## 17. T8 최종 provenance 대조 — PASS

2026-10-12, 총괄이 전달한 MAT-267 구현 확정 시점의 증거를 독립적으로 재확인했다. test launcher / refresh-rules / check를 재실행하고 기존 인간 일괄 승인으로 `mat268-producer-provenance-close` matrix approve / guard를 기록했다. 이번 편집은 이 계획의 결과 기록뿐이다. 앞선 §14–16의 대기 표시는 당시의 이력이며, **현재 독립 test의 T8 판정은 PASS**다. §16 review의 최종 판정은 담당 review 대화가 새 wire diff·증거를 읽고 갱신한다.

### 실제 파일과 실행 증거 대조

| 항목 | 직접 확인한 결과 |
| --- | --- |
| Backend base/HEAD | `3362b72962a2d8757fafd7565aad48bc3cfcfee6` |
| 구현 확정 source bundle | Backend plan §15의 재현식과 동일하게 HEAD + LF + 정렬된 변경/신규 `mate-api/src/` 각 상대경로 + NUL + 원본 파일 SHA256 + LF를 합쳐 재계산. **43개 = main30/test13**, SHA256 **`95f67f89d11f015fac5c3edef3264bea67f72c1ff3dd9d3b07a1b70241cdc243`**. 전달값과 일치. plan/.gitattributes 제외도 재현식과 동일 |
| fixture 원본/생성본 | 둘 모두54,038bytes, `cmp` 동일, SHA256 **`e6b0318b9c47fce24c1816b0d002546c6710977874d38bfc7bde780f1aa0e834`**. Pipelines literal이 소비 검증한 exact artifact와 동일 |
| producer test source | `IndustryMasterSyncWireContractTest.kt` SHA256 `0c7aae207aa77e8bc2e66d7f166991b855bde7f5b3dbad39216b622357d63bf6`. §15에서 읽은 MockMvc exchange·artifact UTF-8 대조 구현과 동일 |
| producer wire XML | 실제 testcase `actualPartialHttpSerializationMatchesMat267Fixture(CapturedOutput)` 및 구 fixture 검사 포함2개, 실패/오류/skip0. XML timestamp `2026-10-12T10:59:20.128Z`; SHA256 `0bdcd6d273c23a0dee6549b5652b2287df246dad59016c0d84c212af725c4c7e` |
| 최종 focused XML 전체 | `mate-api/build/test-results/test/TEST-*.xml` 20파일을 직접 파싱해 **153 tests, failures0/errors0/skipped0** 확인. source 선언만으로 통과를 추정하지 않음 |
| 별도 migration XML | `mate-api/build/test-results/migrationTest/TEST-*.xml` 3파일을 직접 파싱해 **22 tests = 7+3+12, failures0/errors0/skipped0** 확인. focused153에 섞지 않음 |
| consumer 현행성 | §15의 official image `6cc6bc26…23d76e`와 대조한 production4/test3의 현재 호스트 SHA가 `/tmp/mat268-wire-focused.log` 첫7개 hash와 모두 일치. 로그 SHA도 `158615bf3504bde20f47aab54f74173e5c32d1d8fad37e477fff5dbf10bb0c4a` 그대로 |

후속 실행이 XML을 덮어쓸 경우를 구분할 수 있도록 현재 보고서 묶음의 hash도 기록한다. 상대 XML 경로를 정렬해 `path + NUL + SHA256(bytes) + LF`로 만든 manifest 기준, focused20파일 `663d7ae2cf45f14ebe9941ebaaecc9d0e507e7b11b1c112b690aa755f3a9098a`, migration3파일 `547ff614943469fe2fa615b79f95ef62a13d95de68678848a47789df40eea38a`다. 원본 source manifest는 `/tmp/mat268-producer-source-manifest`에 보존했으며 hash가 source bundle 값과 같다.

### 최종 test 결론과 재검증 조건

- **T1–T7 PASS 유지, T8a–T8d 및 producer provenance PASS. 미해결 test finding0 / production finding0 / 계약 불일치0.** 현재 전달된 MAT-267 구현 검증 시점을 기준으로 MAT-268 독립 test의 실제 wire 공백을 닫는다.
- 소비 범위는 실제 HTTP40개 중 공개 client가 쓰는28개(등록11/조회4/완료11/접수2), 관측용 실패 조회12개 N/A다. 파생 legacy6·invalid14는 실제 HTTP 응답 수에 합산하지 않는다. 실제 completion11개의 FULL3/PARTIAL4/pending1/BLOCKED3 판정도 §15의36 tests PASS에 포함된다.
- 실제 Pipelines 실행 수는 §14의54 단위·정적 + 실제 DAG1, 이후 §15의36 client/policy다. 중복 포함 총91번의 unittest method 실행이며 고유 method는61개다. 구현 단계의 기존12 tests/21 DAG runs는 로그·image/source hash를 대조한 참고 증거이고 이 실행 수에 합산하지 않는다. 이번 provenance 종료 단계에서는 코드·fixture·검증 소스가 바뀌지 않아 테스트를 재실행하지 않았다.
- Backend153+22는 **이미 수행된 실행의 XML을 읽어 대조한 결과**다. 이 대화에서 Backend Gradle/DB/test를 실행한 것이 아니며, Backend formal test/review 또는 inspect full QC의 완료를 뜻하지 않는다. producer self-audit11영역 PASS도 구현자 기록으로 구분한다.
- 앞으로 Backend 제품/DTO/serializer/fixture 변경이 생기면 영향받는 계약과 실제 producer fixture를 다시 생성·검증한 뒤 T8 소비 검증을 재개한다. 테스트 파일만 추가돼 전체 source bundle hash가 바뀌는 경우에는 위 구현 확정 시점의43파일/fixture/XML 증거를 보존하고, 후속 시점의 파일별 차이·새 검증 근거를 별도로 연결한다. 더 최근 hash라는 이유만으로 이번 producer 실행의 소스였다고 소급 표시하지 않는다.
- 독립 MAT-268 최종 review와 inspect는 총괄이 연결한다. inspect 명령은 `bash ops/ci/verify_image.sh` 및 공식 Python/PyYAML 환경의 `python -m unittest discover -s ops/tests -p 'test_*.py' -v`다. 장기 문서 여부는 inspect 소유이며 Linear는 In Progress를 유지한다. 운영·commit/push/PR·외부 상태 변경 없음.

## 18. 최종 독립 review — MAT-268 PASS / Inspect 인계

이 절은 당시40개 producer fixture 기준 최종 판정이다. 후속 BLOCKED 오류 수 보정의 소비자 영향과 새 producer 증거 대기는 §19에 기록한다.

2026-10-12 KST, 같은 review 대화에서 launcher / refresh-rules / check를 재실행했다. 실제 Linear는 In Progress이며 사용자 일괄 승인과 8개 허용 경로가 유지됨을 재조회했다. 앞선 §16의 T8 PENDING은 당시 이력으로 보존한다. **현재 MAT-268 소비자 diff와 전달된 producer wire에 대한 최종 독립 review는 PASS**다. Backend formal test/review, Inspect full QC, 운영 연동·배포 승인을 뜻하지 않는다.

### 최종 finding 처리표

| 항목 | severity / 위치 | 영향·근거 | 처리·판정 |
| --- | --- | --- | --- |
| 제품·테스트 수정 필요 결함 | P0/P1/P2/P3 모두 0건 | production4의 현행 SHA가 §16과 동일하고 새 fixture 소비·runtime 검사가 기존 성공/실패 계약을 낮추지 않음 | 수정0, 채택/거절할 제품 finding 없음 |
| T8 원본·packing·출처 | 제품 severity N/A / `tests/test_backend_industry_master_client.py:15,1764,1773` | 공식 이미지에서 AST literal을 복원해 Backend 원본·생성본과 직접 bytes 동등 비교. 54,038bytes/SHA/base/test명/synthetic/evidence 구분을 검산. 실제 MockMvc 결과를 artifact로 직렬화하고 원본 전체 UTF-8과 비교하는 producer test source도 직접 읽음 | **PASS — 기존 T8 공백 닫음** |
| T8 공개 client 소비·oracle | 제품 severity N/A / 같은 파일 `:1798,1816,1842,1864,1881` | 실제40개 중 등록11/GET4/completion11/ingest2를 공개 client 함수로 호출. URI의 ID·등록 key를 요청 귀속의 기준으로 사용하고 요청 body/auth/stream/timeout/response close/DTO 비변경을 assertion. 실패 조회12는 명시적 N/A. 파생 legacy6/invalid14를 실제 HTTP로 세지 않음 | PASS |
| T8 완료 결과·경고 | 제품 severity N/A / `tests/test_industry_master_completion_runtime.py:39` | 실제 completion11개의 기대 분기를 명시적으로 FULL3/PARTIAL4/pending1/BLOCKED3으로 지정. 결과10필드·wire 상태·최종 counts·경고/INFO·보류수·업무 이벤트1/0·원래 revision·추가 GET0 검산. receipt를 응답에서 만든 이 검사는 결과 변환 검증이며, receipt 불일치 반례는 기존 독립 검사로 별도 유지 | PASS |
| 과거 fixture·검증 범위 보존 | 제품 severity N/A / `tests/test_backend_industry_master_client.py:1903` | MAT-262 원본 SHA `45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde` 불변. 기존19사례 검사와 합성 반례가 유지되며 §15의36 tests에 포함. 실제 transport raw bytes와 serializer-export artifact bytes의 의미도 §15대로 구분 | PASS |

리뷰의 새 결함 수정은 없으므로 diagnose 재현/가설/계측을 임의로 만들지 않았다. 사용자 “합의 범위 안은 일괄 진행”을 근거로 **결정 문서 편집만** `approve review-fixes mat268-final-review-record` / `guard edit mat268-final-review-record`에 기록했다. 변경은 apply_patch로 이 계획뿐이며 이 label을 새 제품 수정 승인으로 확대하지 않는다.

### 이번 리뷰의 직접 검증

- 공식 immutable verification image `sha256:6cc6bc267cb76f6eb3724db04c896721d70568bf4429b6f8adb15c360723d76e`에서 **Airflow3.2.1/Python3.13.13** 확인. production4/test3의 이미지 SHA를 현행 호스트 및 §15 로그와 대조해 전부 일치했다. production은 앞선 review 이후 변경0이다.
- Backend의 원본과 생성본 두 파일만 read-only mount하여 이미지 내 Python AST로 `MAT267_WIRE_JSON` literal을 복원했다. 세 bytes가 완전히 같고 길이54,038/SHA **`e6b0318b9c47fce24c1816b0d002546c6710977874d38bfc7bde780f1aa0e834`**임을 직접 assertion했다. JSON을 다시 저장한 결과의 hash로 대체하지 않았다.
- 새로운 client class5 + 실제 wire runtime method1을 직접 실행해 **6 tests PASS, failures0/errors0/skips0, 0.038초, exit0**. 이 6개는 §15의36개 중 추가된 검사이며 새 고유 검사6개로 누적 계산하지 않는다. 명령 대상은 `tests.test_backend_industry_master_client.Mat267BackendWireFixtureTests`와 `tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests.test_actual_producer_completion_envelopes_map_to_full_partial_pending_or_failure`다.
- 격리는 `--rm --pull never --platform linux/amd64 --network none --read-only --tmpfs /tmp:rw,nosuid,size=256m --cap-drop ALL --security-opt no-new-privileges`, 임시 AIRFLOW_HOME/SQLite 경로와 합성 Backend URL/token을 사용했다. 새 DB migration·실제 DAG 실행·full QC·Backend Gradle은 실행하지 않았다. 테스트는 HTTP mock에서 실제 client/runtime 검산을 거쳤다.
- 직접 실행 로그 `/tmp/mat268-final-review-wire.log`, SHA **`056fa172adbd0ea3ad9fa22b44c3826492ef92c0ce5041fbdbefa176570540bf`**. §15의36 tests 로그 SHA **`158615bf3504bde20f47aab54f74173e5c32d1d8fad37e477fff5dbf10bb0c4a`**도 재계산해 일치와 마지막 OK를 확인했다. §16의55개/기존21 DAG runs는 앞선 직접 증거 대조이며 이번 실행 수로 보고하지 않는다.

### Producer 증거의 시점과 후속 변경 경계

저장된 `/tmp/mat268-producer-source-manifest`의 SHA **`95f67f89d11f015fac5c3edef3264bea67f72c1ff3dd9d3b07a1b70241cdc243`**, base **`3362b72962a2d8757fafd7565aad48bc3cfcfee6`**를 확인하고 43개 경로를 현재 파일 hash와 직접 대조했다. 목록의 추가/삭제0, production30개 모두 동일, test13개 중 `IndustryInclusionRelationSetPolicyTest.kt` **1개만 후속 변경**이다. serializer test는 **`0c7aae207aa77e8bc2e66d7f166991b855bde7f5b3dbad39216b622357d63bf6`**로 그대로이고 원본/생성 fixture도 같다. 따라서 지금의 후속 test 파일을 과거43개 bundle 실행의 소스라고 소급하지 않는다.

후속 Backend formal test가 진행되면서 `build/test-results/test`의 기존20 XML/153 tests는 이번 읽기 시점에 **4 XML/63 tests, failures0/errors0/skipped0**으로 교체되어 있었다(보고서 manifest `112ce3946e4902a9d6ab1e7d3c52cc9eed32f56bbae4d6c3e65e7d30a314e249`). 과거153 및 wire XML은 §17 독립 test가 당시 직접 확인한 증거로만 인용하며 이번 review가 같은 XML을 다시 읽었다고 주장하지 않는다. migration XML3개/22 tests는 실패·오류·skip0, manifest **`547ff614943469fe2fa615b79f95ef62a13d95de68678848a47789df40eea38a`**로 기존과 같음을 직접 재확인했다. 이 읽기 결과는 Backend formal test 완료 판정이 아니다.

### 최종 계약 결론과 남은 Inspect QC

- **done_when / risk_checks: PASS.** §16의 네 관점·전체 변경 모듈 검토를 유지하고 실제 wire T8을 추가로 닫았다. 상태·strict int/legacy null·집계 단위·no-deactivation count·fixed revision/replay·duplicate·10필드/경고·실패 전파·graph10/19·안전한 로그에 미해결 finding이 없다. **미해결 P0/P1 0건, 계약 불일치0, 제품·테스트 수정0**이다.
- **non_goals: PASS.** 8개 allowed_files 및 빈 index를 유지한다. Backend 파일은 read-only, 운영/commit/push/PR/외부 메시지·상태 변경은 수행하지 않았다. Linear는 In Progress다.
- **잔여 작업:** Inspect가 `bash ops/ci/verify_image.sh`와 공식 Python/PyYAML 환경의 `python -m unittest discover -s ops/tests -p 'test_*.py' -v`를 실행하고 최종 diff·포장·장기 문서 갱신 여부를 판정한다. 이 review가 full repository QC를 대체하지 않는다.
- **잔여 경계:** Backend DB 불변성·원자성 및 formal test/review의 최종 판정은 MAT-267 소유다. Backend 제품/DTO/serializer/fixture가 이후 변경되면 현재 PASS의 입력이 달라지므로 영향받는 T8 검사와 review를 재개한다. 동일 artifact에 대한 test-only 추가는 시점별 source/XML 근거를 별도로 연결한다. 운영 전환은 소비자 선행 및 별도 승인 경계를 유지한다.

## 19. BLOCKED 실제 오류 수 보존 — 좁은 review 재개

이 절의 producer 증거 PENDING은 보정 진행 당시의 기록이다. 최종 producer 소스·실행 근거를 연결해 종료한 판정은 §20에 있다.

총괄이 전달한 Backend 결함은 과거 v2 BLOCKED 이력의 V129 제약 적용과 현재 v3 totalCount1/실제 item2/보류2 차단 저장이 실패하는 경우다. 실제 Linear MAT-268의 「리뷰 결함 보정: 원천 총수 불일치의 차단 이력」 및 사용자 기존 일괄 승인을 재조회했다. review launcher / refresh-rules / check를 실행하고, `approve review-fixes mat268-blocked-count-regression` / `guard edit mat268-blocked-count-regression`을 기록했다.

| 관점 / 처리 대상 | severity·위치 | 독립 판단·처리 |
| --- | --- | --- |
| 소비자도 BLOCKED에 상한을 적용하는지 | 제품 finding N/A / `components/mate_pipelines/backend/industry_master_client.py:114,125` | BLOCKED의 변경3counts null을 확인한 뒤 즉시 return한다. deferred≤total은 APPLIED/PARTIALLY_APPLIED 분기만 도달한다. **소비자 제품 결함 없음, production 수정0** |
| 차단 응답의 성공 오인 | 제품 finding N/A / `components/mate_pipelines/industry_master/sync_runtime.py:180,220` | 올바른 BLOCKED도 고정 사유의 영구 실패다. 숫자를 줄이거나 부분/전체 완료로 변경하지 않는다 |
| 명시적 회귀 coverage | 추가 검증 / 기존 client·completion test | 합성 total/deferred=(0,1),(1,2), accepted absent/null/0를 GET/completion으로 소비해 실제 수 보존 및 runtime ERROR/영구 실패/terminal 업무 이벤트0 확인. 타입·음수·상태 쌍·페이지 합계·BLOCKED 변경값 null·FULL/PARTIAL 상한 거절도 검사 |

편집은 기존 test2파일과 이 계획뿐이다. 기존40개 producer artifact와 그 SHA를 수정하지 않았고 새 반례를 실제 serializer 증거로 표시하지 않는다. 제품 수정 필요성을 재현하는 finding은 없으므로 diagnose의 가설·임시 계측·제품 fix를 만들지 않는다. 새 3개 test method와 관련 client/policy 전체를 공식 verification image/합성 HTTP에서 실행한 뒤 아래에 결과를 기록한다.

이 단계의 실제 새 producer 반례 응답·소스·검증 hash는 **PENDING 후속 전달**이다. §18의 PASS는 그때의40개 fixture 기준 이력이며, Backend 보정 후 최종 provenance 연결과 영향 검토를 아직 마쳤다고 선언하지 않는다. 운영·Backend 편집/Gradle·commit/push/PR·외부 메시지·상태 변경은 수행하지 않는다.

### BLOCKED 보류 수 집중 검증 결과

- **39 tests PASS, failures0/errors0/skips0, 0.132초, exit0.** client26 + completion policy13이며 새 test method는 client2 + runtime1 = 3개다. 기존36개를 포함한 실행 수로, 이전 실행과 누적해 고유 검사 수로 부풀리지 않는다.
- 새 client 검사 위치는 `tests/test_backend_industry_master_client.py:2117,2142`, runtime 검사는 `tests/test_industry_master_completion_runtime.py:232`다. total/deferred=(0,1),(1,2)와 accepted absent/null/0의 GET/POST 12조합에서 값과 optional 필드를 그대로 보존했다. 같은 12조합의 runtime은 `Industry sync run is blocked`로 실패하고 `REMOTE_REQUEST_FAILED` ERROR 1개/retryable=false/willRetry=false이며 완료 업무 이벤트는 없다.
- deferred 음수/bool/string/float, 페이지 합계 모순, 잘못된 BLOCKED 상태 쌍과 변경count0은 계속 거절했다. APPLIED와 PARTIALLY_APPLIED의 deferred2>total1도 계속 거절했다. 기존 full/partial terminal·replay·실패·실제40/파생20 fixture 검사가 같은 focused 실행에서 통과했다.
- 공식 Dockerfile verification target을 `--platform linux/amd64 --network=none`으로 포장한 immutable image **`sha256:c013a81c608e9db42437a0c2e3e1b2c07c70c83cbae8919463487def4780cf7c`**를 사용했다. Airflow **3.2.1**, Python **3.13.13**이고 production4/test3의 호스트·이미지 SHA를 모두 대조했다. runtime은 network none/read-only/tmpfs256m/cap-drop ALL/no-new-privileges와 합성 URL/token, 임시 AIRFLOW_HOME/SQLite 경로다. DB migration/실제 DAG 실행/full QC는 추가하지 않았다.
- 재현 대상은 공식 환경에서 `python -c 'import airflow; import unittest; unittest.main(module=None)' tests.test_backend_industry_master_client tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests -v`다. 실제 실행은 같은 두 대상을 unittest loader로 불러 버전/파일hash/기존 artifacthash와 testsRun39/skip0도 assertion했다.
- 로그 `/tmp/mat268-blocked-count-focused.log` SHA **`75feb76326021237d779e42669bbee4f22538daf4146e102da0deffd44350a09`**, build log `/tmp/mat268-blocked-review-build.log` SHA **`6df88ccfc2f1056acf37cb6a855b39ae0c56e2386c45ee2994587bcfe3d9da42`**. 현행 client test SHA **`698e35167e242e6551615c5d57b2a88cf535dfc2702077132b6a2d7f7eecb054`**, completion test SHA **`31d96959bd9d3e7502deae772daa7d7e43a7aaccb121df45e3620b3a44236d5f`**다.
- production4의 SHA는 §18과 같고, 기존 MAT-267 inline artifact는 **54,038bytes / `e6b0318b9c47fce24c1816b0d002546c6710977874d38bfc7bde780f1aa0e834`**, MAT-262 원본은 **`45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde`**로 유지했다. 이번 추가 반례는 합성 계약 검사이며 Backend 보정의 실제 serializer 증거가 아니다.

**현재 결론:** MAT-268의 이 반례에 대한 제품 finding0/P0·P1 0, production 수정0, 회귀 검사 추가3개 및 계획 동기화 완료. 소비자 영향 검증은 PASS다. Backend 보정 후 실제 old/new BLOCKED 응답과 source/serializer 검증 근거가 전달되면 T8의 영향 부분을 다시 대조한다. 그 provenance 연결은 PENDING이며 Inspect full QC도 남아 있다. 사용자 승인 밖의 범위 확장이나 운영/외부 상태 변경은 없다.

## 20. 최종 producer 연결 — T8·MAT-268 독립 review PASS

2026-10-12 KST, 총괄의 최종 Backend 보정 인계를 받아 review launcher / refresh-rules / check를 다시 실행했다. Backend plan §17의 수정·검증 기록, 실제 V129, 관련 migration/completion 검사, 보관된 최종 결과와 현재 XML을 read-only로 직접 대조했다. Linear MAT-268은 In Progress이며 BLOCKED 보정 계약과 인간 일괄 승인이 유지된다. **§19의 producer provenance PENDING을 해소했으며 T8와 MAT-268 최종 독립 review는 PASS**다. 앞선 §14–19의 숫자·hash·PENDING은 각 시점의 근거로 보존한다.

### 최종 producer identity와 fixture

Backend가 정의한 `base + LF + 정렬된 (상대경로 + NUL + 원본 파일 SHA256 + LF)` 규칙을 현재 working-tree bytes로 직접 재현했다. base는 `3362b72962a2d8757fafd7565aad48bc3cfcfee6`이다.

| 직접 대조 항목 | 결과 |
| --- | --- |
| source43 (main30/test13) | **PASS**, `049e88059b0db70697a10bf67dc13f440e29c4be3f65fec1873cafc9613bd36e` |
| production30 | **PASS**, `e065116d3bac5bed16894b72f74acfab690e992e82539f833b0fd56640b96992` |
| 앞선 producer와 제품 차이 | 초기43파일 manifest의 production30을 현재 hash와 대조해 **V129 한 파일만 변경** 확인. 현재 SQL은 BLOCKED만 deferred≤total에서 제외하며 FULL/PARTIAL 및 다른 타입·집계 조건을 유지. Kotlin/HTTP production 파일은 동일 |
| MAT267 원본·최종 생성본·Pipelines literal | **세 bytes 직접 동등**, 54,038bytes, SHA `e6b0318b9c47fce24c1816b0d002546c6710977874d38bfc7bde780f1aa0e834`. 기존 actual40/파생호환6/파생거절14 유지 |
| MAT262 producer/consumer 원본 | 모두 `45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde`, 기존19사례 보존 |
| 소비자 현행성 | production4/test3와 MAT262 파일 hash가 §19의39개 검사 로그에 기록한 값과 **전부 일치**. 소스·fixture 변경 없이 같은 검증 근거를 유지하므로 반복 실행하지 않음 |

### 실제 producer 최종 실행 증거

`/private/tmp/mat267-review-evidence/final-results.json`과 `final/{test,migrationTest}/TEST-*.xml`을 현재 Backend `mate-api/build/test-results/{test,migrationTest}/TEST-*.xml`에 클래스명으로 연결했다. 각 XML은 보관본과 **bytes 동일**하며 JSON의 class/count/timestamp, XML testcase 수와 실패·오류·skip0을 직접 확인했다.

| 최종 검증 | 직접 읽은 결과 / XML SHA256 |
| --- | --- |
| migration | **8 PASS**, `60d7015c66ddbdf4a37bfd613f52f162acdd721be394fcbca36e4a0b55c86c7d` |
| 현재 v3 과다 항목 completion | **1 PASS**, `a96d2db01b68382e921691044b913f279930e90585ebc391081b60582376a7be` |
| 실제 HTTP wire | **2 PASS**, `c60a82ccf0e799e0411188a334cf40d29559852b2a5d126f42d1c78549a55c4f` |
| Architecture | **19 PASS**, `3bd734b77947209c134f8fa5a2d58229f66b16af42847cc426750957c9a11814` |

따라서 최종 SQL 기준 Backend 증거는 **8 + (1+2+19) = 30 PASS**, failures/errors/skips0이다. `final-results.json` SHA는 `cdc3ea27f990acaec8fc15eca675b965e754af6df2d44d44599f28c02b9969da`다. 과거153·이전 migration22·중간 수정 검사는 최종30개에 합산하거나 최종 SQL 실행으로 소급하지 않는다. Backend §17도 RED/중간/최종을 분리하고 있으며 이 소비자 대화에서는 Backend 문서를 편집하거나 Gradle/DB/test를 실행하지 않았다.

과거 v2 반례는 V128에서 total1/actual item2/보류2와 worker 실패2를 만든 뒤 V129 migration이 기존 run/raw/job/link/failure의 모든 값을 보존하는 실제 DB 검사다. 현재 v3 반례 `overfullPageWithRelationErrorsKeepsHonestBlockedEvidenceWithoutPublication`은 실제 service→DB에서 BLOCKED/BLOCKED, total1/unresolved2/deferred2, accepted null/게시 변경3counts null, 실패 itemIndex0·1, 조회·replay 일치, worker 이력·기존 live 관계·published pointer 불변을 검증한다. 두 검사 source와 assertion을 직접 읽었다.

**범위 구분:** 과다 항목 반례는 service→DB 검증이며 기존 HTTP fixture40에 새 실제 HTTP 사례를 추가한 것이 아니다. 최종 SQL에서 기존 wire2와 원본 artifact 동일성이 재검증됐고, 소비자 쪽은 §19의 명시적 합성 반례로 초과 보류 수 보존·영구 실패 및 FULL/PARTIAL 거절을 검증했다. 이 서로 다른 근거를 연결해 영향을 판단하며, 과다 항목의 실제 HTTP bytes를 별도로 소비했다고 주장하지 않는다.

### 최종 처리표와 Inspect 인계

| 대상 | 최종 판정·처리 |
| --- | --- |
| MAT-268 제품/검증 finding | **미해결 P0/P1/P2/P3 0건**, production 수정0. BLOCKED 상한 예외는 현행 코드가 이미 수용하고 runtime은 영구 실패 유지. §19의 회귀3개·전체39 PASS 근거가 현행 소스와 동일 |
| T8 / producer 보정 provenance | **PASS, PENDING 해소**. 최종 source43/production30·동일 fixture·최종30개 XML·소비자39개를 위 범위로 연결 |
| 이 재개 단계의 변경·승인 | 기존 일괄 승인에 따른 문서 기록만 `approve review-fixes mat268-final-producer-close` / `guard edit mat268-final-producer-close`. apply_patch로 이 계획만 수정. 새 테스트/제품 수정 및 테스트 재실행0 |
| 남은 작업 | **Inspect 전체 QC·최종 diff 및 장기 문서 판정**. Pipelines는 §10의 `bash ops/ci/verify_image.sh`와 공식 Python/PyYAML 환경의 `python -m unittest discover -s ops/tests -p 'test_*.py' -v`; Backend의 전체 build/coverage QC는 해당 저장소 inspect 소유 |

최종 소비자 review는 종료하고 Inspect로 인계 가능하다. 승인된 소비자 선행 전환과 별도 commit/push/PR·운영 승인 경계는 유지한다. 운영 적용·재수집·배포·외부 상태 변경은 수행하지 않았으며 Linear는 In Progress다. 이후 제품/DTO/serializer/fixture가 바뀌면 이 최종 identity를 기준으로 영향 검증을 다시 연다.
