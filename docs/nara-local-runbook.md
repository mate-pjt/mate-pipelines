# 나라장터 입찰공고 로컬 실행 Runbook

이 문서는 로컬에서 `mate-backend`와 Airflow를 함께 실행하고, 나라장터 입찰공고 원본 수집 DAG를 직접 확인하기 위한 절차다.

운영 주수집 DAG는 한 Collection Run에서 공사·물품·용역의 등록·변경 공고 전체 페이지를 Backend로 전달하고, 공고 목록 처리가 준비된 뒤 면허제한과 참가가능지역을 보강한다.

## 1. 전체 흐름

```text
나라장터 OpenAPI
-> Airflow DAG task
-> raw source payload request 생성
-> mate-backend internal ingestion API
-> backend DB의 raw payload 저장/도메인 정규화
```

Airflow는 Mate 도메인 테이블에 직접 쓰지 않는다. Airflow의 책임은 수집 시점, 조회 window, retry, requestKey, 원본 payload 전달이다. 도메인 파싱과 `bid_notices` upsert는 `mate-backend` 책임이다.

## 2. DAG 종류

### `nara_bid_backfill_sync`

과거/전체 데이터 수집용 수동 DAG다.

현재 최소 구현:

```text
build_backfill_window_plan
-> select_backfill_window
-> collect_bid_notice_page
-> post_source_payload_to_backend
```

지금은 수동 실행으로 받은 `start_date`, `end_date` 중 첫 번째 하루 window의 `page_no`만 수집한다. 이후 pagination과 dynamic task mapping을 붙이면 여러 날짜와 여러 page로 확장한다.

### `nara_bid_notice_enrichment_sync`

서비스 운영 주수집 DAG다. 30분 window 하나에 Collection Run을 하나 만들고 공사·물품·용역의 등록일·변경일 조회를 독립적으로 실행한다.

공고 목록 수집 흐름:

```text
build_collection_window
-> create_collection_run
   -> CONSTRUCTION의 REGISTERED_AT / CHANGED_AT 전체 페이지
   -> GOODS의 REGISTERED_AT / CHANGED_AT 전체 페이지
   -> SERVICE의 REGISTERED_AT / CHANGED_AT 전체 페이지
-> 모든 업무 유형 page 전달 완료
-> BID_NOTICE_LIST readiness
-> BID_NOTICE_LIST complete
-> LICENSE_LIMIT / PARTICIPATION_REGION 병렬 수집
```

여섯 조회는 같은 `collectionRunId`와 `BID_NOTICE_LIST` Collection Run operation을 사용한다. Backend source payload의 `operation`은 공사·물품·용역 source API에 따라 구분된다.
각 업무 유형은 `REGISTERED_AT 전체 페이지`와 `CHANGED_AT 전체 페이지`를 각각 독립적으로 전달한다.

- `inqryDiv=1`: 등록일시 기준. 새로 등록된 공고를 수집한다.
- `inqryDiv=3`: 변경일시 기준. 기존 공고 중 수정된 공고를 수집한다.

### `nara_bid_notice_license_limit_target_sync`

Backend가 선정한 공고 target별로 나라장터 면허제한 단건 API를 호출하고 원문을 Backend에 전달한다. schedule과 params는 기존 target 수집 동작을 유지한다.

### `nara_bid_notice_purchase_item_manual`

Backend가 접수한 관리자 재수집 요청을 즉시 처리하는 schedule 없는 DAG다. Backend가 전달한 `requestId`와 `triggerGeneration`으로 요청을 선점한 뒤, 해당 물품·용역 공고의 구매품목 원문을 수집하고 성공 또는 최종 실패 결과를 Backend에 확정한다.

## 3. 로컬 설정 파일

처음 세팅할 때는 예시 파일을 복사한다.

```bash
cp .env.example .env
```

`.env.example`은 필요한 설정 이름을 보여주는 템플릿이다. 실제 키를 넣는 파일은 `.env`다. `.env`는 git ignore 대상이므로 commit하지 않는다.

필수로 확인할 값:

```env
NARA_SERVICE_KEY=공공데이터포털_Decoding_인증키
MATE_BACKEND_BASE_URL=http://host.docker.internal:8080
```

선택값:

```env
NARA_BID_NOTICE_CONSTRUCTION_LIST_URL=https://apis.data.go.kr/1230000/ad/BidPublicInfoService/getBidPblancListInfoCnstwk
NARA_BID_NOTICE_GOODS_LIST_URL=https://apis.data.go.kr/1230000/ad/BidPublicInfoService/getBidPblancListInfoThng
NARA_BID_NOTICE_SERVICE_LIST_URL=https://apis.data.go.kr/1230000/ad/BidPublicInfoService/getBidPblancListInfoServc
NARA_NUM_OF_ROWS=100
NARA_HTTP_TIMEOUT_SECONDS=10
MATE_BACKEND_INGESTION_TOKEN=
MATE_BACKEND_HTTP_TIMEOUT_SECONDS=10
```

`MATE_BACKEND_INGESTION_TOKEN`은 backend internal ingestion API가 Bearer token을 요구할 때만 채운다. 현재 backend가 token을 검사하지 않으면 빈 값으로 둔다.

## 4. 공공데이터 service key

`NARA_SERVICE_KEY`는 공공데이터포털에서 발급받은 나라장터 OpenAPI 인증키다.

이 프로젝트는 `requests.get(..., params=params)` 방식으로 요청 parameter를 보낸다. `requests`가 URL encoding을 처리하므로 `.env`에는 보통 Decoding 인증키를 넣는다.

주의:

- 실제 service key를 README, PR, issue, 코드에 남기지 않는다.
- `.env`에 넣은 뒤 컨테이너를 다시 만들어야 Airflow task가 새 환경변수를 읽는다.

## 5. mate-backend 준비

Airflow DAG는 수집한 raw payload를 backend internal API로 보낸다.

필요한 backend endpoint:

```http
POST /internal/v1/nara/source-payloads
```

로컬 Docker Airflow에서 호스트의 backend에 접근할 때 기본값은 다음과 같다.

```env
MATE_BACKEND_BASE_URL=http://host.docker.internal:8080
```

backend가 다른 port에서 뜨면 `.env`의 `MATE_BACKEND_BASE_URL`을 바꾼다.

## 6. Airflow 시작

Compose 설정이 정상인지 먼저 확인한다.

```bash
docker compose --env-file .env config --quiet
```

Scheduler service만 `MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD=spawn`을 사용한다.
Airflow startup이 `config/airflow_local_settings.py`를 import하면 LocalExecutor를 import하기
전에 scheduler의 multiprocessing start method를 `spawn`으로 고정한다. LocalExecutor
worker는 새 interpreter에서 Airflow module을 다시 import하므로 scheduler가 이미 가진
구버전 Python module을 상속하지 않는다.

Task supervisor가 worker에서 실제 task process를 만드는 내부 `os.fork()`는 유지된다.
다만 그 fork는 scheduler의 stale module graph를 물려받지 않은 clean spawned worker에서
시작한다. API server, DAG processor와 init service에는 scheduler opt-in을 적용하지 않는다.

이 정책은 실행 중인 task나 기존 service를 자동으로 교체하지 않는다. 설정을 최초로
적용하거나 `.env`, Compose 환경 또는 bind-mounted Python source를 수정했다면 실행 중인
task를 확인하고 안전한 시점에 API server, scheduler, DAG processor를 반드시 recreate한다.

```bash
docker compose --env-file .env up -d --force-recreate \
  airflow-api-server airflow-scheduler airflow-dag-processor
```

이 명령은 컨테이너만 다시 만들고 `airflow-postgres-db-volume`과 Backend 데이터는
삭제하지 않는다. MAT-125 복구에는 `down --volumes`, 실패한 DagRun 삭제 또는 Backend
snapshot 삭제를 사용하지 않는다.

scheduler container가 spawn policy에 opt-in했는지 확인한다.

```bash
docker compose --env-file .env exec airflow-scheduler \
  printenv MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD
```

정상값:

```text
spawn
```

Airflow startup hook을 실제로 import한 process에서 worker start method를 확인한다. 아래
명령은 `import airflow`로 `/opt/airflow/config/airflow_local_settings.py`를 먼저 로드한 뒤
LocalExecutor의 import-time 판단을 출력한다.

```bash
docker compose --env-file .env exec airflow-scheduler \
  python -c 'import airflow; import multiprocessing; from airflow.executors.local_executor import LocalExecutor; print(multiprocessing.get_start_method()); print(LocalExecutor.is_mp_using_fork)'
```

정상값:

```text
spawn
False
```

scheduler의 LocalExecutor task runner가 별도 API server를 사용하도록 effective 설정을
확인한다.

```bash
docker compose --env-file .env exec airflow-scheduler \
  airflow config get-value core execution_api_server_url
```

정상값:

```text
http://airflow-api-server:8080/execution/
```

서비스 갱신 직후 DAG import도 확인한다.

```bash
docker compose --env-file .env exec airflow-scheduler \
  airflow dags list-import-errors
```

Airflow UI는 다음 주소에서 확인한다.

```text
http://localhost:8081
```

Airflow 3 로컬 설정은 Simple auth manager를 사용한다. local admin password는 API server 로그에서 확인한다.

```bash
docker compose --env-file .env logs airflow-api-server
```

## 7. DAG 로딩 확인

Airflow가 DAG 파일을 import할 수 있는지 확인한다.

```bash
docker compose --env-file .env exec airflow-scheduler airflow dags list-import-errors
```

정상이라면 다음과 같이 나온다.

```text
No data found
```

DAG 목록도 확인한다.

```bash
docker compose --env-file .env exec airflow-scheduler airflow dags list
```

확인할 DAG:

```text
nara_bid_backfill_sync
nara_bid_notice_enrichment_sync
nara_bid_notice_license_limit_target_sync
nara_bid_notice_purchase_item_manual
```

제거된 `daily_nara_bid_sync`, `nara_bid_incremental_sync` 또는 이름이 변경된 `nara_bid_notice_license_limit_sync`가 UI나 CLI 목록에 잠깐 남을 수 있다. 실제 파일은 제거되었고, Airflow metadata DB의 serialized DAG 기록이 늦게 정리되는 경우다.

## 8. Backfill DAG 수동 실행

Airflow UI에서 `nara_bid_backfill_sync`를 선택하고 수동 실행한다.

추천 첫 실행 conf:

```json
{
  "start_date": "2024-01-01",
  "end_date": "2024-01-01",
  "page_no": 1,
  "inqry_div": "1"
}
```

이 실행은 다음 의미다.

```text
2024-01-01 하루 window를 만들고,
그중 첫 번째 window의 page 1을,
등록일시 기준(inqryDiv=1)으로 수집한다.
```

성공 확인:

- `build_backfill_window_plan`: 하루 window 계획 생성
- `select_backfill_window`: 첫 번째 window 선택
- `collect_bid_notice_page`: 나라장터 API 호출
- `post_source_payload_to_backend`: backend ingestion API 호출

## 9. 통합 운영 DAG 확인

`nara_bid_notice_enrichment_sync`는 30분 schedule을 가진 운영 주수집 DAG다.

명시적인 Window를 확인하는 수동 테스트 conf:

```json
{
  "window_start": "2026-08-12T00:00:00+09:00",
  "window_end": "2026-08-12T00:29:59+09:00",
  "collection_mode": "BACKFILL",
  "bid_notice_num_of_rows": 999
}
```

명시적인 두 경계가 있으면 logical date가 없는 REST API 수동 DagRun도 같은 결정적
Window와 Collection Run key를 만든다. 두 경계 중 하나만 보내면 실행은 즉시 실패한다.
두 경계가 모두 없으면 기존처럼 logical date와 `window_minutes`, `overlap_minutes`로
증분 Window를 계산한다.

과거 공고를 하루 단위로 채울 때 구매품목 수집 시간을 아끼려면 BACKFILL conf에
`"skip_purchase_items": true`를 더한다. 그러면 Backend Run을 `PURCHASE_ITEM` 작업 없이
만들고, Run key 끝에 `:EXCLUDE:PURCHASE_ITEM`을 붙여 전체 작업 Run과 구분한다. 구매품목
task와 그 종료 확인 task는 모두 skipped가 된다. 이 값은 bool만 받고, `collection_mode`가
`BACKFILL`이 아니면 실행이 즉시 실패한다. 빠진 구매품목은 이 DAG가 다시 채우지 않는다.

이 DAG는 하나의 Window와 Collection Run에 대해 여섯 전체 페이지 경로를 만든다.

```text
CONSTRUCTION 등록일시(inqryDiv=1) / 변경일시(inqryDiv=3) 전체 page 수집
GOODS 등록일시(inqryDiv=1) / 변경일시(inqryDiv=3) 전체 page 수집
SERVICE 등록일시(inqryDiv=1) / 변경일시(inqryDiv=3) 전체 page 수집
여섯 경로 완료 후 BID_NOTICE_LIST readiness와 complete
```

처음 로컬 테스트에서는 DAG를 활성화하기 전에 수동 실행으로 확인하는 편이 안전하다.
설정이나 Python 코드 변경 전에 시작된 DagRun을 clear해서 이어 쓰지 않는다. 서비스를
갱신한 뒤 새 DagRun과 새 Collection Run으로 확인하여 이전 request metadata와 새 코드를
한 실행에 섞지 않는다. 기존 Backend 원문과 실패 기록은 삭제하지 않는다.

## 10. Backend DB 확인

backend가 raw payload를 저장한다면 backend DB에서 다음 기준으로 확인한다.

확인할 값:

- `source`: `NARA`
- `operation`: `GET_BID_PBLANC_LIST_INFO_CNSTWK`, `GET_BID_PBLANC_LIST_INFO_THNG`, `GET_BID_PBLANC_LIST_INFO_SERVC` 중 하나
- `requestKey`: `NARA:{operation}:div=...:from=...:to=...:page=...:rows=...`
- `payloadJson`: 나라장터 원본 JSON
- `status`: backend 처리 상태

정확한 table 이름과 query는 `mate-backend`의 현재 schema에 맞춘다.

## 11. 자주 나는 오류

### `Required environment variable is missing: NARA_SERVICE_KEY`

원인:

- `.env`에 `NARA_SERVICE_KEY`가 비어 있다.
- `.env` 수정 후 Airflow 컨테이너를 recreate하지 않았다.

해결:

```bash
docker compose --env-file .env up -d --force-recreate
```

### backend connection refused

원인:

- `mate-backend`가 실행 중이 아니다.
- `MATE_BACKEND_BASE_URL`이 현재 backend port와 다르다.

확인:

```env
MATE_BACKEND_BASE_URL=http://host.docker.internal:8080
```

### 나라장터 인증 실패

원인 후보:

- service key가 틀렸다.
- Encoding 키를 넣어서 double encoding이 발생했다.
- 공공데이터포털 활용신청이 승인되지 않았거나 API 사용 권한이 없다.

이 프로젝트는 `requests`의 `params`를 사용하므로 Decoding 키를 우선 사용한다.

### DAG import error

확인:

```bash
docker compose --env-file .env exec airflow-scheduler airflow dags list-import-errors
```

Python 문법과 import 가능 여부도 확인한다.

```bash
python3 -m compileall dags plugins/mate_pipelines
```

## 12. 현재 한계와 다음 확장

운영 주수집은 등록일·변경일 공고의 전체 pagination을 처리한다.

남은 확장:

- backfill 날짜 범위 전체 fan-out
- 실제 backend DB query runbook 보강
- `/test` workflow에서 mock 기반 DAG/task/client 테스트 추가
