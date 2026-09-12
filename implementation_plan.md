---
status: approved
readiness: ready
active_track: MAT-85-range-backfill
linear_issue: MAT-85
repository: mate-pipelines
parent_issue: MAT-224
---

### 최종 리뷰 P2 결과 오류 metadata — mat85-p2-result-metadata

Root 명시 승인 7파일: bound_execution.py/bound_result_pages.py/bound_result_stage.py, 각각의 기존 focused test와 이 승인절. 마지막 NaraApiError의 RemoteErrorType enum과 retryable bool만 소진 예외와 페이지 실패에 보존해 기존 Result target failure writer로 전달한다. 외부 메시지·원문·URL·HTTP body는 복사하지 않는다. 기존 최대3회 및 재시도 조건/대기/페이지 키/owner는 불변이다. 429·timeout 소진과 비재시도 인증 오류의 실제 retry→page→stage 연결을 network-none focused unittest로 검증하고 리뷰어가 변경 diff를 재확인한다. 공유 inspect gate는 건드리지 않고 격리 workflow state를 사용한다. 실제 API 재호출은 없다.

### 상세 source 오류 분류 — mat85-detail-source-failure-types

전체 상세 구현 및 self-audit 교정 승인 안에서 bound_base_stage.py/bound_result_pages.py/bound_purchase_pages.py와 대응 3테스트 및 이 승인절만 보정한다. 개별 target 외부 실패는 기존 NaraApiError 또는 SourceRetriesExhausted만 인정하고 로컬 설정·프로그램 예외와 Backend 전달 불명은 단계의 검토 필요로 전파한다. 기존 원천 재시도·owner·key·page 의미는 변경하지 않는다. 전체 bound 회귀로 실제 오류 분류와 기존 단계 성공/실패를 검증한다.

### 상세 격리 검증 target route — mat85-detail-e2e-target-routes

승인된 1분 공사 상세 E2E의 기존 test-only backend_gateway.py, test_range_e2e_fixture.py와 이 승인절만 변경한다. 실제 Backend controller의 initial-targets BASE_AMOUNT/A_VALUE/BID_RESULT_SUMMARY POST, BID_RESULT detail-targets POST와 unresolved GET(limit1000/선택 cursor), 기존 BASE/RESULT target 실패 POST만 고정 목적지에 허용한다. 구매/임의 query/다른 method/일반 run 생성·완료는 열지 않는다. 원천 서버·20회 상한·키·기존 서비스는 변경하지 않는다. 정적 회귀 후 root 코드 확인 및 실행 승인 아래 task gateway만 적용한다.

### 실제 bound 상세 연결 — mat85-bound-details-wiring

기존 bound_execution.py/test_backfill_bound_execution.py, DAG/test_nara_bid_backfill_dag.py, 신규 bound_runtime_config.py/test_backfill_bound_runtime_config.py 및 이 승인절 7파일을 변경한다. 목록 readiness 성공 뒤 LIST_WITH_DETAILS일 때만 승인된 단계 실행기를 연결하고 실제 등록 전 단계 COMPLETED를 최종 성공 조건으로 사용한다. 상세 실패는 목록 VERIFIED와 failedGroups를 바꾸지 않는다. LIST_ONLY/legacy 네 task/DAG graph/pool/retry/deadline은 유지한다. 원천 URL은 task 실행 시 기존 registry와 기존 환경 이름으로만 읽고 import 시 설정·HTTP·DB를 읽지 않는다. source 단건/페이지별 재시도와 owner fence는 기존 실행기로 전달한다. 집중 bound/DAG 회귀와 import 검증을 수행한다.

### INITIAL 0건 readiness 계약 — mat85-bound-empty-initial-summary

Backend의 실제 BASE+A 빈 marker에 근거한 명시 0 summary 계약에 맞춰 기존 backend/client.py, bound_detail_client.py, bound_base_stage.py와 기존 test_backfill_bound_details.py/test_backfill_bound_base_stage.py 및 이 승인절 6파일만 보정한다. 공용 validator는 기본 false인 BASE INITIAL 전용 opt-in을 제공하며 기존 unbound 양수 대상 검산은 보존한다. bound BASE driver도 두 marker의 합산 선택 수와 summary 누락0을 요구하고 null을 정상빈 근거로 삼지 않는다. 대상 모두0에서는 source/pending도0이어야 한다. 기존 BASE 및 client 회귀를 실행한다.

### 구매 target 실행 — mat85-bound-purchase-stage

신규 bound_purchase_pages.py/bound_purchase_stage.py와 각 대응 unittest 및 이 승인절 5파일로 기존 구매 snapshot/unresolved/direct collector/page_lifecycle/target failure를 연결한다. BACKFILL·서버 target key·owner·원문·targetPageCount는 그대로다. 최초 snapshot의 선택 수와 미접수 전체 집합 및 frozen notice를 검산하고, 중복 marker에 unresolved target이 남으면 저장 페이지와 새 total을 섞지 않도록 해당 단계만 검토 필요로 종료한다. 원천 실패만 개별 실패로 기록하고 Backend 전달 불명은 분리한다. 새 target planner나 미래 공개 대기는 없으며 해당 단계 완료 뒤 다른 상세가 계속된다. page/stage focused unittest와 기존 구매 client 회귀를 실행한다.

### 결과 SUMMARY/detail 실행 — mat85-bound-result-stage

전체 상세 연결 승인 아래 신규 bound_result_stage.py와 대응 test, 기존 bound_result_pages.py/test, bound_target_client.py/test 및 이 승인절 7파일만 수정한다. 서버 초기 SUMMARY marker→기존 결과 collector→typed summary worker readiness→owner detail marker(0건도 명시)→기존 unresolved cursor/collector→typed final readiness→owner 완료 순서를 유지한다. 원천 최종 실패 page만 개별 failure에 전달하며 ingress 응답 유실은 원천 실패로 보고하지 않는다. 중복 marker의 pending/부분 페이지는 원천을 다시 조회하지 않고 해당 단계만 검토 필요로 종료한다. 기존 source registry·999 상한·:page=N·원문·targetPageCount를 보존하고 새로운 target planner나 공개 판단을 만들지 않는다. 단계·page·typed client focused unittest로 검증한다.

### 초기 BASE/A 실행 — mat85-bound-base-stage

전체 상세 연결의 승인 범위 안에서 신규 bound_base_stage.py, tests/test_backfill_bound_base_stage.py와 이 승인절만 변경한다. 초기 BASE 선택과 실제 worker terminal 후 A 선택을 순서대로 호출하며 서버 marker의 blocked는 정상 0건으로 해석하지 않는다. 동일 marker 재개는 원천 재조회 없이 서버 A 선택 검산과 최종 targetSummary를 이용하고 확인 불가는 해당 단계만 실패로 닫는다. 두 marker가 모두 명시 0건이고 source/pending도 0인 경우만 null summary를 허용한다. 원천 재시도 최종 실패는 개별 typed target 실패로 기록하며 ingress 응답 불명과 분리한다. lease/기존 readiness/owner completion을 재사용하고 미래 공개를 기다리거나 새 자동 재확인 run을 만들지 않는다. 대응 focused unittest와 기존 initial Base page/client 회귀를 실행한다.

# MAT-85 기간 전체 백필과 수집 완료 근거 연결

## 승인과 범위 원천

### 기존 typed target writer의 bound owner — mat85-bound-target-writers

전체 상세 연결 승인에 따라 기존 Base/Purchase/Result client 3개, 좁은 `backend/range_ownership.py`, `backfill/bound_target_client.py`, 두 unittest, 이 승인절의 8파일을 변경한다. 기존 typed snapshot/실패 응답 검산을 재사용하고 optional nested owner3필드만 추가하며 unbound 본문 생략·기존 자동 예약 검산은 유지한다. INITIAL Base failure의 null nextCheckAt은 검산된 owner와 함께일 때만 허용한다. owner helper는 wire 형식만 확인하고 실행권을 발급하거나 새로운 fence를 만들지 않는다. 외부 최종 원천 실패와 Backend 접수 불명은 분리하여 후자는 원천 실패로 보고하지 않는다. 실제 원천 호출 없이 신규 및 기존 typed client focused 회귀로 검증한다.

### 초기 단건과 결과 페이지 재사용 — mat85-bound-initial-source-pages

초기 DTO 후속 연결 승인에 따라 신규 `bound_initial_base_page.py`, `bound_result_pages.py`, 두 unittest, 기존 `base_amount_payloads.py`의 next_check_at 타입/계약주석, 이 승인절의 6파일만 변경한다. Base/A는 기존 collector에 명시 INITIAL null을 전달하고 원문을 바꾸지 않으며 total/행 수/단건 완전성을 접수 전에 검산한다. 같은 target 키로 추가 페이지를 만들지 않는다. Result는 기존 source registry·NOTICE/RESULT binding·raw builder·:page=N 키·targetPageCount를 재사용한다. 공식 Result 최대999 안에서만 상세 page size를 정하고 목록 plan 값은 그대로 보존한다. frozen target 이외의 자동 계획/시각 합성/원천 호출 확대는 없다. network-none focused 검증을 수행한다.

### 초기 상세 snapshot client — mat85-bound-initial-target-client

저장된 Backend initial target wire 계약에 따라 신규 `bound_initial_target_client.py`, 해당 unittest, 이 승인절의 3파일을 연결한다. HTTP200 CommonResponse, flat owner5, 고정 3phase, INITIAL와 null nextCheckAt, 서버 selectedAt 원값, 실제 frozen notices membership, source enum, 선택/blocked/중복을 검산한다. 요청에서 공고·선택 시각·원천키를 만들지 않는다. blocked와 정상 0개 marker는 구별하며 Base/A는 키당 원문1개 계약으로 임의 page키를 파생하지 않는다. Result는 기존 targetId/targetPageCount를 후속 collector에 연결한다. 실제 API 없이 network-none focused unittest를 수행한다.

### 상세 E2E의 고정 Backend 경로 — mat85-detail-gateway-routes

전체 상세 연결 승인 안에서 test-only gateway, fixture unittest, 이 승인절의 3파일을 보강한다. 확정 notices GET은 requestId/targetId/limit=1000과 선택 cursor만 허용한다. 공사 프로필의 5개 단계 owner completions/failures와 기존 readiness, 기존 4개 상세 raw ingress만 고정 Backend18180으로 전달한다. 일반 unbound complete·미확정 target API·다른 operation·임의 query는 열지 않는다. auth 전달/10초/8MiB/redirect 및 비밀 로그 금지는 유지한다. 순수 fixture 회귀 후 실제 gateway 반영은 전체 READY 준비 시점으로 미룬다.

### 결과 공식 URL 검산을 보존하는 E2E 전송 — mat85-result-test-transport

Root가 신규 test-only startup `tests/fixtures/range_e2e/sitecustomize.py`를 승인했다. 해당 파일·격리 compose·fixture unittest·이 승인절의 4파일만 변경한다. 운영 BID_RESULT validator는 공식 HTTPS URL을 계속 검산하고, 명시 격리 환경에서만 정확한 공식 결과 6개 GET의 transport를 기존 bounded source relay로 연결한다. 다른 URL/method는 중계하지 않고 source의 20회·허용 공고·원문 불변·비밀 로그 금지 경계를 유지한다. 이 설정은 테스트 연결이며 제품 보안 구조나 운영 배포에 포함하지 않는다. 실제 응답을 만들거나 mock 성공으로 대체하지 않는다. 순수 route 회귀와 source fixture 회귀를 실행하며 실제 런타임 반영은 전체 READY 준비 때만 한다.

### 고정 상세 단계 순서 조정 — mat85-bound-detail-sequence

전체 구현 진행 승인으로 신규 `bound_detail_execution.py`, 해당 unittest, 이 승인절의 3파일을 변경한다. 호출자는 목록 readiness 성공을 먼저 증명한다. 모듈은 owner LIST completion 후 frozen notices를 읽고 expectedOperations 고정 순서를 실행하며 이미 종료된 실패도 보존한 채 다른 독립 상세를 계속한다. 대상형 단계는 정확 typed target 계약을 소유한 driver에 주입하고 조정자에 새로운 planner나 HTTP schema를 만들지 않는다. 로컬 callback 반환이 아닌 최종 실제 operationStates 전부 COMPLETED일 때만 전체 성공을 반환한다. 전체 driver 준비 전 main executor/DAG에 미완성 경로를 연결하지 않는다. network-none focused 회귀로 순서·부분 실패·완료 미기록·중복 cursor 대상을 검증한다.

### 실제 상세 E2E 원천 경계 — mat85-detail-source-bounds

Root 승인으로 test-only `source_server.py`, 격리 compose, fixture unittest, 이 승인절을 변경한다. 공사 REGISTERED [2026-09-01 10:00,10:01) KST·pageSize100·새 FORCE+DETAILS이며 실제 기존 DB에서 확인한 해당 분 전체 공고키만 서버 환경으로 허용한다. 기존 공식 registry의 11 endpoint를 고정하고 공통 총 20 network attempts, 10초, 8MiB, redirect 금지, 원문 불변, credential reflection 거절을 유지한다. 목록 반환이 허용키 밖이면 제거·동적 확장 없이 전체 중단한다. 상세 URL은 test source만 사용하고 실제 운영 서비스/키 경로는 바꾸지 않는다. 값·URL query·원문 로그는 없으며 호출 operation/page/count만 기록한다. 실제 재기동과 UI 접수는 Backend 전체 연결 및 세측 READY 확인 뒤 root 신호로 한 번 수행한다.

### 면허·지역 owner 단계 종료 — mat85-bound-restriction-stage

전체 연결 승인 및 root의 접수 집합 미확인 최소안 승인에 따라 `bound_detail_client.py`, 신규 `bound_restriction_stage.py`와 해당 unittest, 기존 detail-client unittest, 이 승인절의 5파일을 변경한다. 완료 단계는 추가 원천·완료 요청 없이 보존한다. sourceCount만 양수이고 정확 페이지 집합을 복원하지 못하는 단계는 고정 미확인 실패로 닫고 다른 상세는 계속할 수 있다. 미접수 단계는 기존 bounded retry와 owner fence로 수집하고 실제 페이지 전체 전달 후 readiness→owner completion한다. 완료 응답 유실은 progress로 먼저 확인한다. 전역 first-try 제한이나 새 ledger를 만들지 않는다. lease 종료 후 추가 쓰기를 금지하고 원문·예외를 실패 문자열로 보내지 않는다. network-none focused 회귀를 실행한다.

### 동결 목록의 면허·지역 접수 — mat85-bound-restriction-execution

전체 연결 승인 안에서 신규 `bound_restriction_execution.py`, 해당 unittest, 이 승인절을 변경한다. License는 실제 run notices 단건 집합, Region은 전체 조회 종류가 REGISTERED인 경우 기존 업무 통합 endpoint의 frozen window 1묶음만 실행한다. CHANGED는 `REGION_CHANGED_SCOPE_UNSUPPORTED`이며 단건 미지원 API를 만들지 않는다. 기존 page adapter와 retry/lease를 재사용하고 첫 페이지 total 기반 유한 페이지·total drift·총 페이지/행 상한을 검산한다. 접수 count는 정규화/게시 성공이 아니며 readiness·owner 단계 완료를 대체하지 않는다. 실제 원천 호출 없이 격리 focused unittest로 검증한다.

### bound 조회 종류의 멱등 키 분리 — mat85-bound-query-key

독립 리뷰 P2와 root 명시 승인에 따라 `bound_detail_pages.py`, 해당 unittest, 이 승인절만 보강한다. 같은 원문 collector 키라도 requestScope/inqryDiv가 다른 명시 계획은 bound namespace에서 분리하며 동일 계획 재시도는 안정된 키를 유지한다. 기존 unbound 키와 collector, 원문은 바꾸지 않는다. network-none 상세 페이지 회귀를 실행한다.

### 상세 단계 현황과 종료 — mat85-bound-operation-states

전체 진행 승인 안에서 `bound_contract.py`, `bound_terminal.py`, 기존 bootstrap/terminal unittest, 신규 `tests/test_backfill_bound_operation_states.py`, 이 승인절의 6파일을 연결한다. Backend progress의 operationStates는 run 생성 전 null, 이후 프로필 순서 전체 단계이며 상세 프로필에는 필수다. 기존 LIST_ONLY의 누락 응답 호환을 유지한다. 상세 실패는 목록 전부 VERIFIED와 failedGroups 빈 배열을 보존한 채 NEEDS_REVIEW로 끝낼 수 있으며 LIST_ONLY의 기존 실패 검산은 완화하지 않는다. 원천 접수 건수만으로 성공·재수집을 허가하지 않는다. network-none focused unittest에서 기존 목록과 새 상세 상태 계약을 함께 검증한다.

### 상세 대상 동결 목록 조회 — mat85-bound-notice-cursor

사용자의 전체 상세 연결 진행 승인과 root 위임에 따라 신규 `components/mate_pipelines/backfill/bound_notice_client.py`, `tests/test_backfill_bound_notice_client.py`, 이 승인절만 변경한다. Backend가 확정한 notices GET의 request/target/attempt 연결과 run, 업무, 정렬된 공고 ID, cursor를 검산한다. 최대 1000행·10초·8MiB이며 원천 호출이나 대상 생성은 하지 않는다. LIST_ONLY에서는 호출하지 않고 새 공고·자동 detail planner를 만들지 않는다. 격리 network-none Airflow 이미지의 해당 unittest와 기존 bound detail/client 회귀로 확인한다. 단계별 실행은 확정된 readiness/terminal 계약 후 별도 연결한다.

범위 원천은 실제 Linear MAT-85의 goal/done_when/non_goals/allowed_files/risk_checks/validation_commands와 MAT-224 승인 설계다. 2026-09-10 사용자가 root에게 서브에이전트 피드백 하에 전체 진행을 위임했다. Root가 단계별 전략과 검증을 확인하며 범위/정책 변경만 재승인한다. 구현·test·review는 서브에이전트, inspect는 root다. 배포/실제 외부 수집/commit/push/PR은 제외한다.

origin/main 36f55ce에서 codex/MAT-85-range-backfill 및 mate-pipelines-mat85 경로를 생성했다. Backend MAT-225와 병렬 준비하지만 확정되지 않은 HTTP 계약을 가정하여 운영 연결하지 않는다. Backend의 기능 비활성/구버전 응답은 명시적으로 미지원으로 처리하며 mock으로 성공시키지 않는다.

## 기존 구조와 책임

기존 nara_bid_backfill_sync는 첫 날짜 첫 page 및 공사 등록일만 수집한다. live enrichment는 공사/물품/용역 × 등록/변경, 면허/지역/구매품목 후속 작업 및 MAT-203/MAT-222 실패 증거 구조를 가진다. components/mate_pipelines/bid_notice_enrichment, base_amount, bid_result, purchase_item의 task logic을 재사용한다. plugins에 넣지 않는다.

DAG는 선언/의존/동시성/재시도만 소유한다. backfill component는 입력 계획과 orchestration adapter, source/client는 원문 수집/Backend 전달을 소유한다. Backend는 조회 증거 검증·정규화·DB·현재값·재시도 누적/claim을 소유한다. Airflow가 직접 domain DB를 쓰지 않는다.

## 기간·조회 계약

관리자 날짜는 KST inclusive calendar dates, 내부 계획은 minute-aligned [start,endExclusive)다. source API에는 시작분과 endExclusive 직전분, 기존 run에는 inclusive 마지막 초로 변환한다. 잘못된 날짜/역전/빈 범위/비정렬/미지원 업무·조회 기준/중복 그룹/설정된 상한 초과를 거절한다. 순수 planner는 시계/환경/네트워크를 읽지 않고 cutoff/limits를 주입받는다.

일 경계에서 나눈 모든 window를 결정적 순서로 다루고 첫 날짜만 버리지 않는다. 요청 범위 일부를 조용히 잘라서 성공으로 반환하지 않는다. 부분일은 실제 범위 그대로이며 미래/유예 기간은 Backend가 승인한 target에 포함되지 않아야 한다. 전체 날짜/페이지를 무제한 dynamic mapping으로 펼치지 않는다. batch/window/page 제한을 runtime에서 강제한다.

각 window의 sourceOperation/queryType/pageSize는 run 시작 전에 고정하고 6개 지원 그룹의 승인된 부분집합을 그대로 실행한다. 첫 page totalCount로 다음 page를 계획하되 Backend가 후속 응답의 drift/불일치/중복/0건/정규화 완료를 검증한다. coverage V1 version/windowStart/windowEndExclusive/pageSize/expectedGroups를 전송한다. 실제 응답 DTO는 MAT-225 구현 결과와 대조한 뒤 연결한다.

request/run/page key는 부모 request/attempt ID, window, 그룹, page로 결정되며 같은 task 재시도에서 바뀌지 않는다. 새 복구 attempt는 Backend가 발급한 세대를 사용하고 임의로 새 key를 만들어 재시도 상한을 회피하지 않는다.

## 상태·실패·운영

page raw는 수집 task에서 Backend로 직접 전달하고 XCom에는 ID/count/window/작은 결과만 둔다. secret은 runtime secret 경로에서만 읽는다. exception에 URL/key/raw 응답을 노출하지 않는다.

Backend coverage의 PENDING은 bounded readiness 대기, INVALID는 영구 실패로 종료하고 Backend 복구 정책에 맡긴다. VERIFIED라 해도 query proof와 정상 저장 상태를 함께 확인한다. LEGACY_UNVERIFIED를 새로운 완료 근거로 채택하지 않는다. 성공 0건은 실제 응답과 Backend 증거가 필요하다.

Backend claim/lease/generation과 요청/시도 결과를 연결한다. dispatch 응답 유실·재실행은 같은 실행을 조회/조정한다. 한 window 실패를 전체 기간 완료로 처리하지 않고 성공 window는 유지한다. finalizer HTTP 성공과 수집 성공은 별개이며 MAT-222 실제 branch 증거 및 failure leaf 의미를 유지한다.

기초금액/A·개찰/낙찰·상세만 부족한 요청은 기존 전용 흐름을 활용한다. 목록을 불필요하게 재수집하지 않는다. 업종/지역의 큰 window 최신성 및 NO_ROWS 증거 보호가 Backend에서 완료되기 전 연결 테스트에서 성공을 가정하지 않는다.

기존 live schedule/pool/실행을 임의 중지하지 않는다. 새 request-driven 실행·coverage opt-in은 runtime feature flag 기본 비활성이다. 신규 코드가 미배포인 Backend와 혼합되어도 기존 live를 유지한다. MAT-218 전면 예산 시스템을 만들지 않는다.

## Coding steps

1. 순수 bounded window/group/key planner + focused 단위검증. 신규 components/mate_pipelines/backfill/__init__.py, planning.py 및 tests/test_backfill_planning.py로 제한한다. 기존 동작은 건드리지 않는다. 주입된 maxWindows/batchSize/cutoff와 minute/date 경계를 검증한다.
2. 확정 Backend coverage DTO/client/readiness와 기존 list page 수집 연결. origin/Backend 실제 계약을 읽고 fields/terminal reason을 root에 제출한 뒤 승인받는다.
3. 실제 전체 기간 DAG 실행과 bounded window fan-out, request/attempt claim·report·재개 연결. 신뢰할 Backend 완료 근거 이후만 성공 집계한다. 기존 상세 흐름 연결을 포함하며 기본 비활성으로 둔다.
4. legacy live opt-in 호환, 실패 finalizer/branch 및 상세 재수집 정합성 회귀. 실제 DAG import와 격리 integration, self-audit로 인계한다.

각 step 전략/파일/위험/focused validation을 root에게 보고하고 승인 label을 받은 뒤 편집한다. 사용자는 root에 피드백 진행을 위임했으며 무관한 기능 수정 권한은 아니다. 첫 step은 승인 설계에 따른 독립 순수 함수 작업으로 root 승인한다.

### Step3b 준비 문맥 분리 — mat85-step3b-prepare-context

Root의 사용자 위임 승인으로 실행 준비 분리만 구현한다. 변경은 이 계획과 `components/mate_pipelines/backfill/window_execution.py`, `tests/test_backfill_window_execution.py`로 제한한다.

`prepare_window`는 입력·상한 검증과 기존 strict Run 생성/저장 계획 echo 확인 뒤 원문·비밀값 없는 작은 불변 준비 문맥을 반환한다. `collect_prepared_window`는 원래 계획·window·그룹·페이지 크기·상한과 문맥을 대조하고 같은 Run에 페이지를 전달하며 Run을 생성하지 않는다. 기존 `collect_window`는 두 함수를 호출하는 호환 wrapper로 유지한다. 호출자가 준비 결과를 보유하면 중간 source 실패에도 Run ID가 남는 것을 검증한다.

이 문맥은 로컬 실행 준비 결과이며 durable Backend attempt binding, 임의 문맥 위조 방지, 실제 DAG/XCom 복구나 generation fencing의 증명이 아니다. request DTO/URI·DAG·accepted-page 재개·claim은 이번 단계에서 구현하지 않는다. 원문 호출은 HTTP fixture로 대체하며 기존 network-none/read-only Airflow 이미지에서 backfill planning/coverage/window execution, page lifecycle, Backend client의 5개 focused 모듈과 diff 검사를 실행한다.

## 검증과 반환

### 격리된 실제 목록 E2E — mat85-isolated-list-e2e-fixtures

상세 page adapter step2 승인 mat85-bound-detail-pages: 신규 bound_detail_pages.py, bound_target_pages.py, test_backfill_bound_detail_pages.py, test_backfill_bound_target_pages.py 및 이 승인절 5파일. 면허·지역은 기존 raw collector와 명시 scope를 재사용하며 지역 단건 API를 추정하지 않는다. 구매품목·기초금액/A·결과는 기존 typed target collector의 envelope를 그대로 전달하고 snapshot/nextCheckAt/marker를 새로 만들지 않는다. 각 기존 ingestion client 검산을 유지하며 collectionRunId와 rangeOwnership의 attemptId/claimKey/generation을 분리한다. 원문 접수 후에만 기존 page_lifecycle에서 count를 읽고 작은 결과만 반환한다. 실제 target API 연결과 원천 실행은 후속 확정 계약에서 수행한다.

상세 연결 step1 승인 mat85-bound-details-contract: bound_contract.py, bound_bootstrap.py, 신규 bound_detail_client.py, test_backfill_bound_bootstrap.py, test_backfill_bound_client.py, 신규 test_backfill_bound_details.py 및 이 승인절 7파일. LIST_ONLY 호환은 유지하고 신규 collectionProfile/expectedOperations는 최초 응답에 고정한다. 두 필드 모두 없는 구서버만 LIST_ONLY로 해석한다. 상세+FORCE 제한은 Backend 요청 계약에서 검증하며 공사 전용은 구매품목 단계를 제외한다. 단계 완료·실패는 flat requestId/targetId/runId/claimKey/generation owner와 기존 typed response를 사용하고 ordinary unbound 완료로 우회하지 않는다. 실제 상세 원천 호출·배포·로그인·보안 구조 변경은 포함하지 않는다.

후속 승인 mat85-page-size-ten: 실제 다중페이지 검증은 source_server.py·test_range_e2e_fixture.py·이 승인절 3파일만 변경한다. 동일 공사 REGISTERED_AT 30분 구간에서 pageSize10을 강제하고 이전100은 거절한다. 기존 verified 구간을 재수집하므로 새 preview/requestKey와 FORCE·forceConfirmed=true를 사용한다. 이전 완료/실패 근거를 보존하고 source를 명시 재생성해 이번 검증의 20회 예산을 시작한다. 실제 totalCount에 따라 전 페이지·distinct 저장건수·coverage를 대조하며 외부 총28건이 유지될 때에만 3페이지10/10/8을 기대한다. 실제 업무 접수는 READY 이후 새 요청 1회이고 상세 연계 제품 변경은 별도 승인 전까지 하지 않는다.

최신 사용자 승인으로 합성 업무 수집 대신 실제 나라장터 공사 REGISTERED_AT의 동일 30분 구간을 1회 수집한다. 기존 5파일 범위에서 source_server만 고정 공식 HTTPS endpoint 중계로 전환하고 source에 egress를 추가한다. pageSize100, 총 실제 연결 시도20회 원자 상한, 중계 재시도0회, 10초/8MiB/redirect 거절을 적용한다. 키1번은 기존 mate-pipelines/.env의 NARA_SERVICE_KEY만 선별해 source 환경에 주입하며 값과 전체 환경은 출력하지 않는다. Airflow에는 dummy credential만 유지한다. health/calls는 실제 원천을 호출하지 않는다. 아래 합성 2행 계획은 이전 승인 이력이며 실제 결과를 대체하지 않는다.

사용자 환경 교정 승인: Docker internal network의 호스트 게시 제한을 해결하기 위해 gateway만 loopback 18181→고정 Airflow API, 18182→source health/calls를 중계한다. Airflow와 source는 internal 전용 연결을 유지한다. 호스트 Airflow 경로는 지정 DAG의 dispatch POST, mate_range_attempt_ID GET, 해당 DAG GET 및 monitor health GET만 허용한다. PATCH·다른 DAG·원천 업무 호출은 호스트에 열지 않는다. 교정 후 정적 검사와 root diff 검토를 거쳐 해당 신규 runtime만 재생성한다.

Root 승인 5파일은 tests/fixtures/range_e2e/docker-compose.yaml, source_server.py, backend_gateway.py, tests/test_range_e2e_fixture.py 및 이 승인절이다. 제품 DAG/collector는 변경하지 않는다. 새 project mate-mat224-e2e-20260911에 Airflow3.2.1/LocalExecutor·별도 PostgreSQL16·합성 원천을 구성한다. 모든 원천 URL은 internal network fixture만 가리키고 가짜 서비스키만 사용한다. gateway는 host.docker.internal:18180의 bound 목록 경로만 전달하며 timeout/8MiB/redirect 거절을 유지하고 호스트 포트를 게시하지 않는다. AirflowAPI18181·source18182만 loopback에 bind하고 기존 weekly/validation/공유DB/환경값은 변경하지 않는다. --env-file /dev/null 및 명시 합성 ingestion token만 사용한다. 초기 범위는 KST2026-09-01 10:00~10:30 한 window, 공사 등록일, pageSize1,total2,실제 합성공고2건이다. Admin에서 만든 ID가 실제 DAG→Backend worker→coverage/terminal→Admin 상태로 이어지는 것을 확인하며 운영 로그인/실제 나라장터/상세 전체 완료는 주장하지 않는다. 파일 작성과 순수 fixture unittest만 우선 허용하며 compose 읽기검토 뒤 서비스 시작을 별도 승인받는다. metadata와 fixture를 시작한 뒤 airflow-init의 정상 종료를 확인하고 API·scheduler·processor를 순차 시작한다.

### 로컬 HTTP 계약 probe — mat85-bound-http-contract

Root 승인으로 신규 tests/test_backfill_bound_http_contract.py와 이 승인절만 변경한다. Backend의 별도 RANDOM_PORT/Testcontainers 테스트가 실제 preview/create/prepare를 만든 뒤 Python subprocess의 claim/renew/ingest/finish/reject 단계를 호출한다. stdin protocolVersion1·identity3·dagRunId·127.0.0.1 random port·fixture token만 받고 입력16KiB, 출력합계64KiB, HTTP10초, 상위단계90초/전체8분 상한이다. 생산 bootstrap/claim/replay/renew/ingress/readiness/terminal/replay/progress client를 직접 사용하고 실제 worker는 Java가 실행한다. auth401, 다른claimKey409 NRC011, 다른owner ingress409 NRC015와 Java DB 무변화를 검산한다. 오류본문·token·원문 출력, 원천HTTP, 전체 execute_bound_attempt, 운영Airflow, 제품코드/설정 변경·설치·새export는 제외한다. 일반 unittest discover는 순수 protocol검증만 실행한다. 기존 임시 순수requests환경과 bundledPython을 쓰며 실제Backend Gradle은 main만 gradle-safe로 실행한다. 순수검증 후 소스를 동결해 인계하고 실제HTTP 결과는 wire fixture/parser 검증과 구분한다.

### 실제 bound consumer — mat85-bound-consumer

Root 승인으로 기존 DAG/bound_client/bound_contract/page_runtime 및 신규 bound_bootstrap/bound_lease/bound_execution/bound_terminal, 기존 bound_client/window_execution/pool tests와 신규 bootstrap/lease/execution/terminal/DAG tests만 변경한다. 기존 legacy 네 task와 공통 client는 보존한다. conf는 requestId/targetId/attemptId canonical string 세 개이며 실제 dagRunId는 mate_range_attempt_<attemptId>다. execute_bound_attempt/-1이 최초 claim identity이고 try_number는 사용하지 않는다. 기본 비활성 NARA_RANGE_BACKFILL_ENABLED=false와 기존 nara_api pool, retries=0, Airflow1830초를 사용한다.

서버 frozen plan을 authenticated progress에서 검산한다. 독립 heartbeat는 min(30초, 잔여lease/3)이며 서버 asOf와 요청 시작 monotonic으로 RTT를 보수적으로 차감한다. 원래 서버hard/local시작1800초 중 작은 값의30초 전부터 신규수집을 중단한다. source/backend timeout10초, retryable NaraApiError만 source최대3회(1/2초), ingress progress조정3회, terminal동일본문3회, readiness5초/최대300회가 모두 원 deadline 안에 있다. Backend RETRY_WAIT만 새 자동 논리시도를 담당한다.

accepted snapshot을 재사용하고 접수응답유실·재시작에서 원문을 XCom에 남기지 않는다. noncurrent는 SUPERSEDED이며 현재 target성공을 이전attempt에 귀속하지 않는다. current종료는 재POST없이 소비한다. query COMPLETE+norm INVALID+실제 terminalfailure근거만 NORMALIZATION_FAILED 보고하며 기타 확인불가/한도/기한은 UNCONFIRMED다. 만료후 terminal쓰기불가나 수락확인실패는 UNCONFIRMED_UNACKNOWLEDGED이며 서버확정과 구분한다. 원천HTTP즉시취소/exactly-once를 주장하지 않는다. pool은 정규화대기동안에도 보유한다. 새ledger/endpoint/library/활성화/실수집/배포는 없다.

### Bound HTTP 계약 — mat85-bound-client

성공 CommonResponse는 isSuccess===True와 data object를 요구한다. 추가 envelope metadata는 상위 호환으로 허용하지만 내부 DTO 필드는 엄격히 유지한다. 실패 envelope를 성공으로 해석하거나 임의 error message를 노출하지 않는다.

승인 6파일은 기존 backend/client.py와 대응 test, 신규 backfill/bound_client.py·bound_contract.py·tests/test_backfill_bound_client.py 및 이 계획이다. 공통 expected_success_status는 None 기본 유지, exact int 200..299이며 max_response_bytes 없는 지정은 설정 오류다. 비2xx 기존 안전 분류, 예상 외 2xx 파싱 전 계약 오류, 모든 bounded close를 유지한다. claim·lease-renewals POST와 progress GET은 실제 MAT225 3c3 DTO/controller의 200+8MiB·문자열 Long·명시 null·3종 enum과 일치시킨다. 순수 계약은 소비자가 제공한 identity·plan·준비 시각·최초 소유 task key와 대조하고 이미 보유한 claim 원값은 고정한다. 일반 UTC Instant는 0/3/6/9 fraction을 정수 ns로 비교하며 문자열을 보존한다. 최초 lease·current lease·hard deadline 및 last-only renewal granted/current 동일성을 검산한다. PREPARED progress만 명시 null을 허용한다. 첫 claim 응답 유실 후에도 기존 준비 identity·owner key·plan으로 CLAIMED binding을 검산해 조회 복원하며, 기존 claim을 보유했다면 모든 불변 원값을 추가 대조한다. 비현재 포인터 또는 비RUNNING target은 INACTIVE여야 한다. 조회 결과는 쓰기 허가가 아니다. 비2xx body/NRC code를 추정하거나 노출하지 않고 기존 HTTP metadata만 보존한다. HTTP/DAG/source 실행 연결·sequence 증가·ledger는 없으며 최종 Backend wire 검증과 root 대조 후 인수한다.

### 순수 renewal key — mat85-renewal-key

승인 범위는 신규 `components/mate_pipelines/backfill/renewal_key.py`, `tests/test_backfill_renewal_key.py`와 이 계획이다. attempt_id/generation/renewal_sequence는 정확 int 1..Long.MAX_VALUE이며 sequence0은 최초 미갱신 상태이므로 거절한다. 서버 제공 next sequence를 입력받을 뿐 증가·추정하지 않는다. 별도 namespace `uuid5(NAMESPACE_URL,"urn:mate:backfill:renewal-key:v1")`의 `47ea78fd-b043-5b51-9bf8-250e1c3f1eff`와 `["mate-backfill-renewal",1,attempt_id,generation,renewal_sequence]` ensure_ascii=True/separators=(',',':')를 V1 불변 계약으로 고정한다. literal golden5개·Long경계·타입·별도process 재현을 검증하며 claim-key/accepted-pages/planning 회귀를 함께 실행한다. HTTP/DAG/실행상태/환경/시계 변경은 없다.

### 선택적 Backend 응답 제한 — mat85-bounded-backend-response

후속 P2 gate `mat85-bounded-json-recursion-fix`는 bounded JSON parser의 RecursionError를 retry 없는 안전한 계약 오류로 변환한다. 실제 Airflow Python3.13에서 깊이10000/20010byte JSON의 RecursionError를 직접 확인하고 같은 본문의 안전한 오류 변환·close를 검사한다. parser mock이나 재귀 설정 변경은 없으며 legacy None 경로는 변경하지 않는다.

승인 범위는 `components/mate_pipelines/backend/client.py`, `tests/test_backend_client_and_runtime_config.py`와 이 계획이다. 공통 요청의 max_response_bytes=None 기본값은 기존 호출인자·JSON·오류 처리를 유지한다. 정확 int 1..8MiB opt-in만 stream=True로 압축 해제된 iter_content 바이트를 누적해 파싱 전 제한하고 Content-Length는 믿지 않는다. opt-in 응답은 모든 경로에서 닫으며 stream 중 requests 오류도 기존 안전한 분류로 변환한다. 초과/JSON/비dict는 retry 없는 계약오류다. 내부 retry·전체 deadline·URI·progress adapter·DAG는 추가하지 않는다. patched fixture로 정확8MiB/+1·chunk·빈chunk·거짓header·파싱전거절·close·legacy호환을 검증하고 기존 Backend client 및 순수 backfill 36tests를 함께 실행한다.

### 순수 claim key — mat85-claim-key

승인 범위는 신규 `components/mate_pipelines/backfill/claim_key.py`, `tests/test_backfill_claim_key.py`와 이 계획이다. UUIDv5 namespace는 `uuid5(NAMESPACE_URL, "urn:mate:backfill:claim-key:v1")`의 고정값 `773fc5e1-6615-5fb7-bc5d-c2778f5386dc`를 사용한다. 이름은 `["mate-backfill-claim",1,dag_run_id,logical_task_id,map_index]`의 ensure_ascii=True/공백 없는 JSON 배열로 고정한다. 두 ID는 정확 str 길이1..250 및 공백만인 값 거절, 실제 trim/정규화 없음; index는 정확 int -1..2147483647이다. 실제 Airflow 실행 로그와 integration의 unmapped -1 사용을 근거로 한다. try_number/clock/env/network는 입력이나 import 부작용으로 사용하지 않으며 서버 target과 고정 map index 연결은 후속 DAG 계약이다. V1 namespace·인코딩을 바꾸지 않는다. 별도 process 재현과 고정 UUID 기준값을 검사하고 기존 accepted-pages/planning unittest를 함께 실행한다. DAG/HTTP/기존 runtime 연결은 변경하지 않는다.

### 접수 snapshot 누락 후보 — mat85-accepted-page-candidates

동일 step 후속 gate `mat85-accepted-page-candidates-timestamp-fix`: datetime 파싱 전 `YYYY-MM-DDTHH:MM:00`에 0만 있는 최대9자리 소수(optional)와 `Z`/`±HH:MM`만 허용해 나노초 절삭·offset 초/소수 수용을 차단한다. coveragePlan.expectedGroups에도 sourceOperation/queryType 정렬 계약을 적용한다.

Root 위임 승인으로 `components/mate_pipelines/backfill/accepted_pages.py`, `tests/test_backfill_accepted_pages.py`와 이 계획만 변경한다. 순수 helper는 expected_run_id와 plan/window/limits를 입력받고 저장된 coveragePlan·접수 그룹·페이지의 타입, enum, 중복, 정렬, drift, 총량을 검산한다. 실제 attempt binding 진위와 실행권은 후속 호출자 책임이다. 모든 접수 상태를 보존하고 재조회 후보에서 제외하며 실패·부분 실패는 정규화 복구 필요로 표시한다. 미접수 그룹은 total 미확인과 page1 후보를 유지하고 total0도 page1 증거를 요구한다. 그룹 total을 한 번씩 합산하고 미확인 그룹의 최소 페이지 예산을 포함한다. operationStatus와 후속 조정 필요를 보존하되 실행·완료 허가는 반환하지 않는다. 부재는 이전 HTTP 종료 증거가 아니므로 실제 재개는 후속 claim/reconcile/fence/deadline 계약에서만 연결한다. 8MiB raw-byte 제한은 후속 transport 책임이며 여기서는 decoded 그룹/행/숫자 상한을 검사한다. 기존 collect/finalize/DAG/client/HTTP는 변경하지 않는다. 기존 Python runtime의 stdlib unittest로 신규 helper와 planning을 focused 검증한다.

Step1: PYTHONPATH=components:plugins python -m unittest tests.test_backfill_planning (실제 준비된 Python runtime을 확인). 환경 설치나 container 변경은 별도로 진단하며 기존 프로세스를 종료하지 않는다.

후속 focused tests는 해당 계약에 따라 정한다. 독립 test는 matrix를 새로 판단한다. Inspect는 격리 Airflow metadata DB에서 airflow db migrate 및 PYTHONPATH=components:plugins python -m unittest discover -s tests -p 'test_*.py', git diff --check다. 실제 나라장터 API 호출은 하지 않는다. source/job fixture와 Backend 로컬 격리 계약을 사용한다.

공식 compose 설정 검증 명령은 `docker compose --env-file .env config --quiet`다. 환경값 출력 방지를 위해 quiet만 사용하며 실제 환경파일 내용을 출력하지 않는다. 이번 격리 회귀 검증에서는 이 명령을 실제 환경파일로 실행하지 않는다.

비활성화/기존 DAG 경로 유지로 rollback하고 저장 원문/성공 근거를 지우지 않는다. 장기 문서 영향 후보는 backfill 운영/coverage 계약이며 inspect에서만 갱신 여부를 판정한다. 진행은 Linear만 관리한다.
