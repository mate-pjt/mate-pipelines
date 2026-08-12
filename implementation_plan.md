# MAT-87 실제 E2E 런타임 계약 보완

```yaml
active_track: MAT-87-e2e-runtime-contract
linear_issue: MAT-87
repository: mate-pipelines
workflow: design
status: approved
readiness: ready
baseline: origin/main@52d23a5
approved_by: coordinator
approval_scope:
  - airflow-execution-api-routing
  - explicit-manual-window-without-logical-date
  - purchase-item-direct-bid-notice-order
  - local-runtime-code-refresh
  - docker-compose-line-ending-normalization
```

## 1. 목적과 비목표

### 1.1 목적

- 로컬 Airflow 3.2.1 Docker의 분리 서비스 구성에서 LocalExecutor task runner가
  `localhost`가 아니라 `airflow-api-server`의 Execution API를 사용하게 한다.
- 명시적인 `window_start`, `window_end`를 가진 수동 DagRun은 `logical_date` 없이도
  결정적인 수집 Window를 만들게 한다.
- 구매품목 공고번호 조회인 `inqryDiv=2`에서 나라장터 필수값 `bidNtceOrd`를 실제
  HTTP 요청과 Backend 원문 `requestParams`에 동일하게 포함한다.
- 장기 실행 중인 Airflow 서비스가 Compose 설정과 bind-mounted Python 변경을
  확실하게 읽도록 로컬 재기동 절차를 정리한다.
- `docker-compose.yaml`의 혼합 CRLF/LF를 저장소의 LF 규칙으로 정규화하고 이후
  같은 문제가 재발하지 않게 한다.

### 1.2 비목표

- Backend 구매품목 모델, DB schema 또는 internal endpoint 변경
- Airflow 배포 구조나 executor의 전면 개편
- DAG schedule, retry 횟수, timeout, Pool 또는 pagination 정책 변경
- Window `inqryDiv=1` 구매품목 수집 계약 변경
- 실제 API key, 원문 응답 또는 인증 정보의 로그 노출
- 독립 test workflow가 소유하는 구체적인 test matrix 또는 신규 test case 확정

## 2. 실제 E2E 발견과 원인

### 2.1 Airflow Execution API

Compose는 API server, scheduler, DAG processor를 별도 서비스로 실행한다. Airflow
3 task runner의 `core.execution_api_server_url`이 설정되지 않으면 API server base
URL을 찾지 못한 환경에서 `http://localhost:8080/execution/`을 사용한다. scheduler
컨테이너 안의 localhost에는 API server가 없으므로 task 실행이 시작되지 않는다.

### 2.2 수동 Window의 `logical_date`

통합 enrichment DAG의 `build_collection_window`는 명시적인 두 Window 경계만으로
수동 범위를 만들 수 있다. 그러나 분기 전에 `context["logical_date"]`를 읽어,
Airflow REST API로 logical date 없이 생성한 수동 DagRun이 `KeyError`로 실패한다.

### 2.3 구매품목 공고번호 조회

나라장터 물품·용역 구매품목 API의 `inqryDiv=2` 호출은 `bidNtceNo`뿐 아니라
`bidNtceOrd`도 필수다. 기존 target에는 두 값이 모두 있지만 HTTP request builder는
공고차수를 전달하지 않았고, 결과적으로 나라장터 `resultCode=08`이 발생했다.

## 3. 전체 데이터 흐름

```text
Airflow scheduler / LocalExecutor task runner
-> http://airflow-api-server:8080/execution/
-> Task SDK 실행 상태와 runtime context 교환

명시적 수동 DagRun
-> window_start + window_end
-> logical_date 비참조
-> 결정적 queryWindow와 collectionRunKey

증분 DagRun
-> explicit window 없음
-> logical_date + window_minutes + overlap_minutes
-> 기존 증분 queryWindow

구매품목 미해결 target
-> Backend target의 bidNtceNo + bidNtceOrd
-> 나라장터 inqryDiv=2 HTTP query
-> 동일 request identity를 requestParams에 기록
-> 원문 JSON과 함께 Backend ingestion API 전달
```

## 4. DAG와 Task 범위

### 4.1 영향 DAG

- `nara_bid_notice_enrichment_sync`
  - `build_collection_window`
  - 기존 `PURCHASE_ITEM` 미해결 target mapped task 경로
- `nara_bid_notice_purchase_item_manual`
  - 자동 경로와 공유하는 구매품목 direct target helper

새 DAG나 Task ID는 추가하지 않는다. 기존 schedule, dependencies, TaskGroup,
dynamic mapping, `nara_api` Pool과 operation finalizer를 유지한다.

### 4.2 Task 입력과 출력

| 경계 | 입력 | 출력 | 저장 위치 |
|---|---|---|---|
| 명시적 Window | `window_start`, `window_end`, `collection_mode` | `queryWindow`, `collectionRunKey`, page size control data | 작은 제어값만 XCom |
| 증분 Window | `logical_date`, `window_minutes`, `overlap_minutes` | 동일 | 작은 제어값만 XCom |
| 구매품목 direct fetch | Backend target의 `bidNtceNo`, `bidNtceOrd`, business type, page | 나라장터 원문 JSON | Task 내에서 즉시 Backend 전달 |
| 구매품목 source envelope | target identity, page metadata, 원문 | 기존 raw source payload envelope | Backend 원문 저장과 Processing Job |

원문 JSON은 XCom에 저장하지 않는다. Airflow metadata DB와 Mate application DB의
소유 경계도 바꾸지 않는다.

## 5. 구현 계약

### 5.1 Airflow Compose 설정

공통 Airflow 환경에 다음 값을 둔다.

```yaml
AIRFLOW__CORE__EXECUTION_API_SERVER_URL: http://airflow-api-server:8080/execution/
```

scheduler가 LocalExecutor task runner를 시작하므로 scheduler 컨테이너에서 이 값이
보여야 한다. 같은 anchor를 상속하는 다른 Airflow 서비스에도 동일 값이 전달되는
것은 로컬 구성에서 허용한다. 외부 host port `8081`이나 `localhost`를 컨테이너 내부
주소로 사용하지 않는다.

### 5.2 명시적 Window와 `logical_date`

`build_collection_window`는 다음 순서로 동작한다.

1. params에서 `window_start`, `window_end`, `collection_mode`를 읽는다.
2. 두 경계 중 하나만 있으면 기존처럼 즉시 실패한다.
3. 두 경계가 모두 있으면 `_manual_query_window`만 호출하고 `logical_date`를 읽지 않는다.
4. 두 경계가 모두 없을 때만 `context["logical_date"]`를 읽고 기존 증분 Window를 만든다.

명시적 Window의 형식, KST 변환, 시작/종료 역전 검증과 collectionRunKey 형식은
변경하지 않는다. 증분 schedule과 overlap 의미도 변경하지 않는다.

### 5.3 구매품목 `bidNtceOrd`

구매품목 direct fetch 계약은 다음과 같다.

```text
inqryDiv=2
bidNtceNo=<target.bidNtceNo>
bidNtceOrd=<target.bidNtceOrd>
pageNo=<page>
numOfRows=<configured page size>
type=json
```

- `fetch_purchase_item_direct_payload_json`은 target의 `bidNtceOrd`를 client에 전달한다.
- 실제 HTTP query와 Backend `requestParams`는 같은 공고번호·공고차수를 가진다.
- `serviceKey`는 HTTP query에만 존재하고 Backend payload, request key, 로그에는
  포함하지 않는다.
- Backend가 만든 `directRequestKey`와 `:page={pageNo}` suffix는 변경하지 않는다.
- 첫 page의 `totalCount`, 후속 page 수집, final external failure 보고 의미를 유지한다.

공용 detail builder를 사용하는 기초금액과 A값 호출은 기존처럼 공고차수를 생략할
수 있어야 한다. 새 optional parameter로 기존 positional pagination 호출이 조용히
다른 의미로 바인딩되지 않도록 `bid_ntce_ord`와 선택 옵션은 keyword-only 경계로
정리한다. 구매품목 fetch에서는 `bid_ntce_ord`를 required keyword로 유지한다.

### 5.4 Pipeline-to-Backend 선행 검증

`post_purchase_item_source_payload`은 `inqryDiv=2` direct payload에서 다음을 로컬로
검증한다.

- `requestParams.bidNtceNo`가 공백이 아닌 문자열이다.
- `requestParams.bidNtceOrd`가 공백이 아닌 문자열이다.
- 기존 target ID, target page count, page suffix와 manual fencing 계약이 유효하다.

Window `inqryDiv=1` payload에는 target 공고번호·차수를 강제하지 않는다. Backend
endpoint와 DTO/schema는 변경하지 않으며, Backend는 확장된 `requestParams` 원문을
기존 JSON 필드에 저장한다.

## 6. 설정, 보안과 소유권

- 신규 secret, Airflow Variable 또는 Connection은 없다.
- Execution API URL은 로컬 Compose 서비스 DNS이며 운영 endpoint를 의미하지 않는다.
- 기존 `NARA_SERVICE_KEY`, Backend ingestion token과 JWT secret 처리를 유지한다.
- 로그에는 service key, Authorization header, 전체 query URL, raw payload를 남기지 않는다.
- Airflow는 수집·재시도·전달을 소유하고 Backend는 원문 보존·target outcome·정규화를
  계속 소유한다.

## 7. 재시도, Backfill, 멱등성과 장애 복구

### 7.1 재시도와 멱등성

- Execution API routing 수정은 Task SDK 통신 위치만 바꾸며 task retry 정책은
  변경하지 않는다.
- 구매품목 direct 요청은 기존 Backend `directRequestKey`를 그대로 사용한다.
- 같은 target/page 재시도는 같은 request key와 같은 `requestParams`를 전송한다.
- Backend 응답 유실이나 Airflow retry가 발생해도 기존 source payload/Job 멱등
  계약을 유지한다.

### 7.2 Backfill과 수동 실행

- 명시적인 `window_start/window_end`를 가진 BACKFILL 또는 수동 Run은 logical date가
  없어도 실행 가능해야 한다.
- explicit window가 없으면 기존 증분 경로가 logical date를 계속 요구한다.
- 구매품목 자동 미해결 보완과 관리자 수동 재수집은 동일 direct helper 계약을 쓴다.

### 7.3 장애 복구

- 설정이나 Python 코드 변경 뒤 기존 장기 실행 컨테이너를 그대로 신뢰하지 않는다.
- Compose 환경 변경은 관련 Airflow 서비스를 recreate한다.
- bind-mounted Python 변경도 scheduler와 DAG processor를 restart/recreate해 새 process가
  코드를 읽게 한다.
- 이미 옛 코드와 request metadata로 시작한 DagRun을 clear해 섞지 않고, 서비스 갱신
  뒤 새 DagRun/Collection Run으로 E2E를 확인한다.
- 기존 Backend 원문과 실패 기록은 삭제하지 않는다.

## 8. 로컬 실행 절차

Runbook에 다음 순서를 명시한다.

```bash
docker compose --env-file .env config --quiet
docker compose --env-file .env up -d --force-recreate \
  airflow-api-server airflow-scheduler airflow-dag-processor
docker compose --env-file .env exec airflow-scheduler \
  airflow config get-value core execution_api_server_url
docker compose --env-file .env exec airflow-scheduler \
  airflow dags list-import-errors
```

확인할 effective value:

```text
http://airflow-api-server:8080/execution/
```

그 뒤 explicit Window를 가진 새 `nara_bid_notice_enrichment_sync` DagRun을 시작한다.
코드만 바뀌었더라도 장기 실행 process가 이미 모듈을 import했을 수 있으므로 scheduler와
DAG processor를 갱신한 후 fresh Run을 사용한다.

## 9. 줄바꿈 정규화

저장소 index의 text file은 LF이며 Python과 shell에는 `.gitattributes`로 LF가 이미
명시돼 있다. `docker-compose.yaml`은 현재 attribute가 없어 사용자 환경의
`core.autocrlf=true`와 부분 편집이 섞여 CRLF/LF 혼합 상태가 됐다.

구현 단계에서는 다음 원칙을 적용한다.

- `.gitattributes`에 `docker-compose.yaml text eol=lf`를 추가한다.
- `docker-compose.yaml` 전체를 한 번 LF로 정규화한다.
- 정규화 전후 YAML 내용과 Compose 해석이 동일함을 확인한다.
- 최종 Git diff에서 Compose의 의미 변경은 Execution API 설정 한 줄뿐이어야 한다.
- file mode, 인코딩, trailing whitespace 또는 unrelated formatting은 변경하지 않는다.
- `git ls-files --eol docker-compose.yaml`에서 index와 working tree가 모두 LF인지 확인하고
  Git line-ending conversion warning이 없어야 한다.

정규화는 현재 사용자의 Compose 설정 변경을 보존한 상태에서 수행한다. 파일을
checkout/reset하거나 기존 네 파일 patch를 재생성하지 않는다.

## 10. 변경 예상 영역과 보존 규칙

승인 시점에 다음 네 production 파일의 미커밋 patch가 존재하며 구현 입력으로 보존한다.

- `docker-compose.yaml`
- `plugins/mate_pipelines/bid_notice_enrichment/collection_run_flow.py`
- `plugins/mate_pipelines/nara/client.py`
- `plugins/mate_pipelines/nara/purchase_item_payloads.py`

승인된 추가 변경 예상 영역:

- `.gitattributes`
- `plugins/mate_pipelines/backend/purchase_item_client.py`
- `docs/nara-local-runbook.md`
- 기존 계약과 달라진 fixture/assertion 파일

현재 production patch는 원인 지점과 방향이 맞으므로 버리거나 되돌리지 않는다.
구현 workflow에서 그 위에 keyword-only API 경계, payload 선행 검증, 문서와 LF 정책을
보완한다.

## 11. 구현 Slice

MAT-87은 작은 하나의 수직 slice로 구현한다.

```text
mat-87-e2e-runtime-contract
```

완료 조건:

- split Docker 서비스의 task runner가 내부 Execution API에 연결된다.
- explicit Window가 logical date 없이 생성된다.
- 구매품목 direct HTTP query와 Backend requestParams에 같은 `bidNtceOrd`가 존재한다.
- direct payload 경계가 필수 공고번호·차수를 검증한다.
- local service refresh/fresh Run 절차가 문서화된다.
- Compose 줄바꿈이 LF로 고정되고 semantic diff가 제한된다.

독립적으로 배포할 가치가 없는 중간 상태로 slice를 나누지 않는다.

## 12. 구현 검증

구현 workflow는 다음 검증 범주를 수행한다. 구체적인 신규 test matrix와 test case는
독립 test workflow에서 정한다.

- Python compile과 관련 module import
- 기존 영향 범위 unit suite와 전체 회귀
- Airflow 3.2.1 DAG import 및 기존 task graph 유지 확인
- Compose config 해석과 scheduler 컨테이너의 effective Execution API URL 확인
- 기존 네 파일 patch가 보존됐는지 diff 대조
- `requestParams`에서 `serviceKey`가 계속 제외되는지 확인
- `docker-compose.yaml`의 LF 상태와 conversion warning 부재 확인
- 장기 실행 서비스 갱신 뒤 fresh explicit-window DagRun으로 implementation verification

실제 E2E 완료 판정은 나라장터 성공 응답, Backend target의
`SOURCE_RECEIVED/APPLIED`, 모든 operation과 Collection Run의 terminal 완료를 기준으로
한다. 실제 secret이나 원문 전체를 검증 로그에 남기지 않는다.

## 13. 운영 전환 고려사항

- 이번 Compose URL은 로컬 서비스 이름에 묶인 개발 설정이다. 운영 배포에서는 해당
  환경의 routable Execution API URL을 별도 배포 설정으로 제공해야 한다.
- 운영에서 API server를 분리하거나 prefix/TLS를 사용하면 URL의 scheme, host, path를
  함께 맞춰야 한다.
- scheduler와 task runner가 같은 JWT 설정과 동기화된 시간을 사용한다는 기존 Airflow
  전제를 유지한다.
- 구매품목 API 명세 변경 시 `inqryDiv`별 필수 parameter를 공용 detail API 전체로
  일반화하지 말고 source operation별 계약으로 다시 확인한다.

## 14. Wiki Update Check

이번 변경은 기존 Airflow/Backend 소유 경계나 장기 아키텍처 결정을 바꾸지 않는다.
따라서 `mate-docs` ADR 또는 architecture 문서 갱신은 필요하지 않다. 반복 가능한 로컬
실행 교훈은 저장소의 `docs/nara-local-runbook.md`에 남기는 것으로 충분하다.
