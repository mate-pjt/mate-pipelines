# Pipelines 구현 작업표

track: nara-bid-source-backfill-incremental

원본 설계안: `implementation_plan.md`
설계 승인: `nara-bid-source-plan-backfill-incremental`
구현 조각 승인: `nara-backfill-incremental-slices`

이 문서는 `mate-pipelines` implement workflow가 관리한다. 내가 대신 구현하기 위한 목록이 아니라, 사용자가 직접 코드를 치면서 구현할 수 있도록 각 조각의 목표와 순서, 확인 지점을 정리한 작업표다.

## Slice 1. 로컬 Airflow 실행 뼈대

- 상태: 완료
- 유형: HITL
- 선행 조건: 승인된 `implementation_plan.md`
- 목표: 사용자가 로컬에서 Airflow를 실행할 수 있는 최소 실행 환경을 만든다.
- 확인 가능해지는 것:
  - 사용자가 Airflow를 실행하고 Airflow UI에 접속할 수 있다.
  - `dags/`, `logs/`, `plugins/`, `config/` 폴더가 어떤 의도로 mount되는지 명확해진다.
- 주로 건드릴 파일:
  - `docker-compose.yaml`
  - `.env.example`
  - `README.md`
- 테스트 workflow에 넘길 확인 포인트:
  - Docker Compose 설정 검증.
  - 깨끗한 로컬 환경에서 Airflow 부팅 확인.
  - Airflow 컨테이너에 폴더 mount가 잘 되었는지 확인.

## Slice 2. 기존 DAG 뼈대

- 상태: 완료
- 유형: AFK
- 선행 조건: Slice 1
- 목표: 외부 API 호출 없이 import 가능한 나라장터 DAG 뼈대를 만든다.
- 현재 결과:
  - `daily_nara_bid_sync` DAG skeleton이 Airflow UI에 보인다.
- 후속 정리:
  - 새 설계에 따라 최종 DAG는 `nara_bid_backfill_sync`, `nara_bid_incremental_sync`로 재정렬한다.
- 주로 건드린 파일:
  - `dags/daily_nara_bid_sync.py`
- 테스트 workflow에 넘길 확인 포인트:
  - DAG import test.
  - DAG shape test.
  - module import 시점에 네트워크 호출이 없다는 확인.

## Slice 3. 조회 기간과 요청 키 모듈

- 상태: 완료
- 유형: AFK
- 선행 조건: Slice 2
- 목표: KST 기준 query window와 안정적인 `requestKey`를 만드는 순수 Python 함수를 추가한다.
- 확인 가능해지는 것:
  - 전체/과거 데이터 수집용 하루 window를 만들 수 있다.
  - 서비스 운영 증분 수집용 30분 window를 만들 수 있다.
  - 같은 `operation`, `inqryDiv`, `inqryBgnDt`, `inqryEndDt`, `pageNo`, `numOfRows`는 같은 `requestKey`를 만든다.
  - 조회구분, 조회 시작/종료 시각, page, row count가 달라지면 다른 `requestKey`를 만든다.
- 주로 건드릴 파일:
  - `plugins/mate_pipelines/__init__.py`
  - `plugins/mate_pipelines/nara/__init__.py`
  - `plugins/mate_pipelines/nara/window.py`
  - `plugins/mate_pipelines/nara/keys.py`
- 구현 메모:
  - `build_daily_windows`는 backfill 날짜 범위를 하루 단위 window 목록으로 바꾼다.
  - `build_incremental_window`는 Airflow logical date 기준 직전 30분 window를 만든다.
  - `build_request_key`는 `NARA:{operation}:div={inqryDiv}:from={inqryBgnDt}:to={inqryEndDt}:page={pageNo}:rows={numOfRows}` 형식을 사용한다.
- 테스트 workflow에 넘길 확인 포인트:
  - 하루 window formatting test.
  - 30분 incremental window formatting test.
  - stable request key test.
  - div/page/from/to/rows 변경 시 key가 달라지는지 확인.

## Slice 4. 나라장터 API client

- 상태: 완료
- 유형: AFK
- 선행 조건: Slice 3
- 목표: 나라장터 공사 입찰공고 목록 API를 한 page 호출하는 작은 client를 만든다.
- 확인 가능해지는 것:
  - client가 명시적인 request parameter를 만든다.
  - client가 명시적인 timeout을 사용한다.
  - 재시도 가능한 실패가 예외로 드러난다.
  - 원본 JSON 응답이 보존된다.
  - 운영 증분 수집에서 사용할 등록일시 기준(`inqryDiv=1`)과 변경일시 기준(`inqryDiv=3`) 요청을 모두 만들 수 있다.
- 주로 건드릴 파일:
  - `plugins/mate_pipelines/nara/client.py`
  - 필요하면 공통 config 모듈
- 구현 메모:
  - `InqryDiv`는 공식 문서의 조회구분 값(`1`, `2`, `3`)을 `StrEnum`으로 표현한다.
  - `build_bid_notice_list_params`는 나라장터 요청 parameter dict를 만든다.
  - `fetch_bid_notice_list_page`는 명시적인 timeout으로 한 page를 호출하고 원본 JSON을 반환한다.
  - HTTP 오류는 `raise_for_status`로 드러내고, API 내부 실패 응답은 `NaraApiError`로 드러낸다.
- 테스트 workflow에 넘길 확인 포인트:
  - 성공 응답 mock test.
  - timeout mock test.
  - API error response mock test.
  - 빈 page 처리 확인.

## Slice 5. Backend ingestion client

- 상태: 완료
- 유형: AFK
- 선행 조건: Slice 3
- 목표: raw payload batch를 `mate-backend` internal ingestion API로 보내는 client를 만든다.
- 확인 가능해지는 것:
  - accepted 응답과 duplicate 응답을 성공으로 처리한다.
  - backend rejection과 timeout은 task failure로 드러난다.
  - `collectionMode`, `requestKey`, `requestParams`, `payloadJson`, `fetchedAt`이 backend 계약과 맞는다.
- 주로 건드릴 파일:
  - `plugins/mate_pipelines/backend/__init__.py`
  - `plugins/mate_pipelines/backend/client.py`
  - 필요하면 공통 config 모듈
- 구현 메모:
  - `build_source_payload_request`는 backend internal API에 보낼 raw source payload request body를 만든다.
  - `post_source_payload_to_backend`는 configurable endpoint URL로 `POST` 요청을 보낸다.
  - HTTP `4xx`/`5xx`는 `raise_for_status`로 실패 처리한다.
  - backend 응답의 `status`가 `RECEIVED`면 성공으로 보고, `duplicate: true`도 idempotent success로 유지한다.
  - backend 응답 `requestKey`가 요청 `requestKey`와 다르면 `BackendIngestionError`로 실패시킨다.
- 테스트 workflow에 넘길 확인 포인트:
  - accepted response test.
  - duplicate response test.
  - backend `4xx`/`5xx` 동작 확인.
  - timeout test.

## Slice 6. DAG 재정렬

- 상태: 완료
- 유형: HITL
- 선행 조건: Slice 3
- 목표: 기존 `daily_nara_bid_sync` skeleton을 새 서비스 수집 구조에 맞게 정리한다.
- 확인 가능해지는 것:
  - 전체/과거 데이터 수집용 `nara_bid_backfill_sync` DAG가 보인다.
  - 서비스 운영 증분 수집용 `nara_bid_incremental_sync` DAG가 보인다.
  - 두 DAG 모두 import 시점에 외부 API를 호출하지 않는다.
- 주로 건드릴 파일:
  - `dags/nara_bid_backfill_sync.py`
  - `dags/nara_bid_incremental_sync.py`
  - 필요하면 기존 `dags/daily_nara_bid_sync.py` 제거 또는 호환 정리
- 구현 메모:
  - backfill DAG는 manual-only로 시작한다.
  - incremental DAG는 최종적으로 30분 schedule을 사용한다.
  - 처음 연결 전에는 placeholder task로 DAG shape부터 안전하게 확인한다.
  - `daily_nara_bid_sync` 연습용 DAG는 제거하고, `nara_bid_backfill_sync`와 `nara_bid_incremental_sync`로 분리한다.
  - DAG 파일에는 Airflow 학습과 구조 파악을 돕기 위한 task 역할 주석을 남긴다.
- 테스트 workflow에 넘길 확인 포인트:
  - DAG import test.
  - backfill DAG shape test.
  - incremental DAG shape test.
  - schedule/catchup 설정 확인.

## Slice 7. 최소 end-to-end DAG 연결

- 상태: 완료
- 유형: HITL
- 선행 조건: Slice 3, Slice 4, Slice 5, Slice 6
- 목표: 조회 기간, 나라장터 client, payload wrapping, backend ingestion을 DAG에 연결한다.
- 확인 가능해지는 것:
  - 수동 backfill DAG run으로 작은 날짜 범위를 수집하고 raw payload를 backend로 넘길 수 있다.
  - 수동 incremental DAG run으로 특정 30분 window를 수집하고 raw payload를 backend로 넘길 수 있다.
  - backend 실패가 Airflow task 실패로 명확히 드러난다.
- 주로 건드릴 파일:
  - `dags/nara_bid_backfill_sync.py`
  - `dags/nara_bid_incremental_sync.py`
  - `plugins/mate_pipelines/nara/*`
  - `plugins/mate_pipelines/backend/*`
- 구현 메모:
  - backfill DAG는 첫 번째 하루 window의 page 1을 수집해 backend로 전송한다.
  - incremental DAG는 같은 30분 window에 대해 `inqryDiv=1`, `inqryDiv=3` page 1을 각각 수집해 backend로 전송한다.
  - `NARA_SERVICE_KEY`와 `MATE_BACKEND_INGESTION_TOKEN`은 task 실행 중 환경변수에서 읽고 XCom으로 넘기지 않는다.
  - source API request metadata에는 `serviceKey`를 포함하지 않는다.
- 테스트 workflow에 넘길 확인 포인트:
  - DAG task dependency test.
  - mocked end-to-end task function test.
  - backend failure propagation test.
  - backfill과 incremental이 같은 request key builder 규칙을 사용하는지 확인.

## Slice 8. 로컬 실행 runbook

- 상태: 완료
- 유형: HITL
- 선행 조건: Slice 7
- 목표: backend 실행, Airflow 실행, backfill 수동 실행, incremental 수동 실행, DB 확인 과정을 사용자가 직접 따라할 수 있게 문서화한다.
- 확인 가능해지는 것:
  - 사용자가 문서만 보고 각 명령의 의미를 이해하면서 실행할 수 있다.
  - 전체 적재와 30분 증분 수집의 용도 차이를 이해할 수 있다.
  - 자주 나는 로컬 설정 오류를 1차로 점검할 수 있다.
- 주로 건드릴 파일:
  - `README.md`
  - `docs/study-method.md` 또는 별도 runbook 문서
- 구현 메모:
  - `docs/nara-local-runbook.md`에 backend 실행 전제, `.env` 설정, Airflow 재시작, DAG 수동 실행, 오류 점검 절차를 정리한다.
  - `README.md`에는 상세 runbook 링크와 DAG 용도 요약만 둔다.
- 테스트 workflow에 넘길 확인 포인트:
  - 깨끗한 환경에서 setup walkthrough.
  - 흔한 오류 checklist.
