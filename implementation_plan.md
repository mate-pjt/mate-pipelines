status: approved
readiness: ready
active_track: MAT-275-airflow-warning-logging
linear_issue: MAT-275
repository: mate-pipelines
parent_issue: MAT-19

# 실제 Airflow task의 업무 경고 로그 복구

## 계약 원천과 승인

실행 범위의 원천은 [실제 Linear MAT-275](https://linear.app/mate-pjt/issue/MAT-275)다. 2026-10-19 design 시작 시 직접 읽었다. 이 계획은 Linear의 범위를 파일·전략·증거로 구체화한 로컬 문서이며 별도의 범위 원천이 아니다. 상세 파일·명령·증거는 외부 Linear로 복사하지 않는다. 외부 동기화는 총괄이 담당한다.

| Linear 필드 | 이번 설계에 적용하는 경계 |
| --- | --- |
| goal | 부분 반영 경고 누락의 격리 재현과 최소 로그 전달 수정 |
| done_when | 실제 task 성공 유지, 저장 WARNING/PARTIAL/정확한 보류 수, 독립 test/review |
| non_goals | 데이터 정책·Backend·운영 접근/배포/재시작/수집 제어·commit/push/PR 제외 |
| allowed_files | 업무 로그 전달/형식, 직접 관련 검증, 이 계획; 정확한 경로는 아래 표 |
| risk_checks | 프로세스 경로 차이, 필드 유실, 중복·혼입·정보 노출, 성공/실패/재시도 오인 |
| validation_commands | 합성 데이터, 외부 연결 차단, 실제 Airflow 실행과 저장 파일 검산 |
| dependency | MAT-268 main 반영 완료; 다른 저장소 변경 불필요 |

사용자는 2026-10-19 “로그 누락 원인 확실히 확인하고, 실제 Airflow 작업에서도 부분 반영 경고랑 보류 건수가 남도록 수정해서 테스트·리뷰까지 진행. 운영 적용 금지”를 요청했다. 후속 이슈 1개, 별도 설계·구현·테스트·리뷰 대화, 합의 범위 내 단계별 재승인 없는 진행도 명시 승인했다. 전달 요청과 실제 Linear 승인 범위에서 확인했다. 따라서 이 좁은 범위의 plan/strategy/step/matrix/review-fixes는 해당 workflow에서 승인 근거를 기록하고 진행한다. 범위·권한 확대는 멈춘다. commit 승인은 포함하지 않는다.

이 대화는 원인 재현과 설계까지만 수행한다. 제품 수정, 회귀 테스트 작성, 최종 검증은 후속 전용 대화가 직접 수행한다. 다른 대화에 작업 메시지를 보내지 않았다.

## 브랜치와 사용자 변경

- 작업 위치: `/Users/sanghoon/Desktop/shoon/project/mate/mate-pipelines`
- 새 브랜치: `codex/MAT-275-airflow-warning-logging`
- 기준 main: `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6` (원격 조회 후 fetch).
- 이전 HEAD `08d8a118880ec892c1d7889804087f6f14841fcf`와 main의 tree는 모두 `21ec28f25415d2962d26cc689f83a0f61e18b243`으로 동일했다. main에서 branch만 만들고 미커밋 변경을 유지했다. 새 worktree는 만들지 않았다. 이전 MAT-268 계획은 Git 이력에 보존되어 있다.
- 사용자 변경: `.agents/skills/diagnose/SKILL.md`, `.agents/skills/implementation-self-audit/SKILL.md`, `.agents/workflows/design.md`, `.agents/workflows/implement.md`, `.agents/workflows/review.md`, `.agents/workflows/test.md`, `logs/.gitkeep` 삭제. 읽고 적용하되 수정·복구·commit 포함 금지.
- 보호 diff `git diff -- .agents logs/.gitkeep` SHA-256: `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`. `/private/tmp/mat275-preserved-user.patch`와 동일함을 확인했다.

## 변경 전 가설과 실제 관찰

제품 수정 전에 세 가지 반증 가능한 가설을 세웠다.

| 순위 | 가설 / 반증 조건 | 결과 |
| --- | --- | --- |
| 1 | 컨텍스트 없는 FileTaskHandler와 전파 차단으로 누락. 실제 child에서 내부 handler가 열려 있거나 Mate 이벤트가 저장되면 반증 | **확인**: `mate.pipeline.propagate=False`, `MateFileTaskHandler.handler=None`. 완료 WARNING이 emit에 도달하지만 저장 Mate 이벤트 0개 |
| 2 | SDK의 stdlib→JSON 변환에서 extra 업무 필드 유실. 동일 extra를 보낸 일반 logger의 저장 JSON에 필드가 있으면 반증 | **확인**: 대조 WARNING은 저장됐지만 eventCode/status/finalDeferredRelationItemCount는 모두 없음. 전파만 고쳐서는 건수 복구 불가 |
| 3 | 소스/설정 차이 또는 로그 레벨 때문에 이벤트 미생성. 동일 hash/INFO 레벨에서 WARNING 생성이 관찰되면 반증 | **재현에서 배제**: 세 production 파일 hash 일치, disabled=False, effective level=20, 실제 WARNING 생성/handler 진입 확인 |

### 재현 환경과 범위

Airflow 3.2.1 / Python 3.13.13 검증 이미지 `mate-pipelines:mat268-inspect-final`, image ID `sha256:fdb1145a14d676b1faf524e817ee1316c34355dbbc3ce3eb0d66f93336959f01`을 사용했다. Dockerfile은 Airflow 3.2.1-python3.13 digest를 pin한다.

`--network none --read-only --cap-drop ALL --security-opt no-new-privileges`, `/tmp` tmpfs, 재현 디렉터리 read-only mount만 사용했다. 합성 SQLite를 migrate하고 Backend 응답만 `requests.post` 경계에서 합성했다. 실제 자격증명·운영 서비스·나라장터·외부 API·Docker socket mount는 사용하지 않았다.

합성 DAG sensor가 생산 `sync_runtime.complete_industry_sync_run`을 호출한다. DAG/TaskInstance/XCom은 실제 Airflow metadata를 쓴다. `dag.test()`의 in-process 실행 부분만 실제 `supervise → ActivitySubprocess → _fork_main → task_runner`로 교체했다. Execution API는 Airflow `InProcessExecutionAPI` transport를 사용한다. queued 상태로 전달한 실제 child가 DAG를 다시 parse하고 task를 실행한다. 로그는 SDK JSON socket과 supervisor의 실제 파일 writer를 통과했다. 테스트 handler, assertLogs, formatter 직접 호출, `log_pipeline_event` mock/wrap은 쓰지 않았다.

`sys.setprofile`로 FileTaskHandler.emit 진입 시 안전한 이벤트 필드와 `handler is None`만 관찰했다. `[DEBUG-MAT275-*]`는 진단 출력이므로 제품 이벤트 건수에서 제외한다. production 로그 설정과 emit 동작은 바꾸지 않았다.

이 재현은 LocalExecutor queue/worker spawn 전체를 통과하지 않았다. 실제 SDK child/생산 업무 함수/Execution API/저장 경로는 통과했다. 최종 test에서는 spawn worker 경계까지 추가 검증한다. 과거 종료된 운영 task의 내부 객체를 직접 관찰했다는 뜻은 아니다. 같은 소스와 Airflow 버전에서 운영 증상과 같은 누락 원인을 확정했다.

### 재현 명령과 증거

```bash
bash /private/tmp/mat275-repro/run.sh > /private/tmp/mat275-repro/baseline.log 2>&1
```

- runner: `/private/tmp/mat275-repro/run.py`
- DAG: `/private/tmp/mat275-repro/dags/repro_dag.py`
- 격리 실행 조건: `/private/tmp/mat275-repro/run.sh`
- 원본 결과: `/private/tmp/mat275-repro/baseline.log`
- 설치 소스 조사: `/private/tmp/mat275-airflow-source.txt`, `/private/tmp/mat275-shared-source.txt`
- runner는 DAG 검색 폴더 밖에 둔다. 실행 timeout 150초, 컨테이너 `--rm`. 회귀 fixture는 test에서 repository에 별도로 작성한다.

최종 재현 run ID: `manual__2026-10-19T07:58:21.393790+00:00`; DAG: `mat275_log_repro`; task: `complete_industry_sync_run`. 다음 실제 파일을 종료 전에 읽어 baseline.log의 SAVED_CONTENT_START/END 사이에 보존했다.

```text
/tmp/airflow/logs/dag_id=mat275_log_repro/run_id=manual__2026-10-19T07:58:21.393790+00:00/task_id=complete_industry_sync_run/attempt=1.log
```

- supervisor exit=0, task success, DAG success.
- XCom 기존 10필드: `completionOutcome=PARTIAL`, `runStatus=PARTIALLY_APPLIED`, `relationPublicationStatus=PARTIALLY_COMMITTED`, `finalDeferredRelationItemCount=18`.
- 저장 JSON 9줄 중 `logger`가 `mate.pipeline`으로 시작하는 이벤트 **0개**.
- 일반 대조 logger의 WARNING 1개에는 전달한 extra 세 필드가 없음.
- emit 관찰: `PROCESSING_READINESS_CHECKED/INFO`, `INDUSTRY_SYNC_COMPLETED/WARNING/industry_sync_partial/PARTIAL/18` 모두 내부 handler=None.
- 이미지/현재 tree SHA-256 일치:
  - `config/log_config.py`: `1d9821b7d0a07659eba06fb736fc1bb6f063e00b4192fda0797f533ebc72a340`
  - `components/mate_pipelines/pipeline_logging.py`: `4eac6d03ece2fd7efc690c57fcfdb50750f54ea8fc5b67de2ca2c932a15b9dba`
  - `components/mate_pipelines/industry_master/sync_runtime.py`: `5690bf3636a1e49e6c064d3d7641e77d9b02792add43b38eede82737b8a21fc6`

재현 도구의 초기 tests import 경로 누락, runner의 DAG 폴더 포함에 따른 재귀 import, scheduled→queued 전환 누락은 harness 오류다. 제품 원인 근거로 쓰지 않았고, 이를 제거한 최종 실행만 판정에 사용했다. 실패 실행의 컨테이너도 이 작업이 만든 정확한 ID만 종료했다. 최종 Docker 실행 목록은 비어 있었다.

## 선택한 최소 대응

완료 정책은 이미 WARNING/PARTIAL/18을 만든다. 로그 전달과 안전 필드 직렬화만 바꾼다.

1. `mate.pipeline`은 `handlers=[]`, `propagate=True`로 Airflow가 child에 설정한 root 경로를 사용한다. namespace와 severity를 유지한다. 기본 config는 deepcopy하고 task handler를 Mate handler로 교체하지 않는다.
2. `log_pipeline_event`가 기존 eventCode와 PipelineLogContext 허용 필드만 메시지에 한 번 직렬화한 뒤 `logger.log`로 보낸다. 기존 extra도 유지해 record 기반 호출 계약을 유지한다. SDK가 extra를 버려도 저장 JSON의 event 문자열에 업무 값이 남는다. 예: `industry_sync_partial | eventCode=INDUSTRY_SYNC_COMPLETED operation=... requestKey=industry-sync:12 status=PARTIAL finalDeferredRelationItemCount=18`.
3. 직렬화 책임을 formatter에서 event 생성 경계로 옮긴다. `MateFileTaskHandler`와 `MateTaskFormatter`는 제거하고 관련 테스트를 생성 record/message와 저장 파일 검증으로 바꾼다. 현재 repo 사용처는 config와 관련 테스트뿐이다. CR/LF escape, boolean 소문자, enum value, 필드 순서, 0/False 보존을 유지한다. 임의 LogRecord 속성·HTTP body·예외 원문·token·payload는 출력 대상에 추가하지 않는다.
4. 저장 JSON의 `level=warning`과 `event`의 승인된 key/value를 함께 검사한다. top-level JSON에 camelCase 필드가 생긴다고 주장하지 않는다. 파일 형식/경로/소유권과 masking은 Airflow가 담당한다.

handler에 context를 수동 연결하면 process별 수명·동시 task 파일 선택을 다시 구현해야 하고 supervisor 저장 경로도 우회한다. structlog로 전체 호출부를 바꾸면 stdlib logger 계약과 테스트에 더 넓은 변경이 생긴다. 따라서 root 전파와 기존 안전 필드 직렬화를 선택했다. 데이터 소유권·동시성·복구 구조를 바꾸지 않아 별도 대안 설계 대화는 불필요하다.

## 유지하는 데이터·운영 계약

- 기존 `nara_industry_master_sync`/`build_sync_flow` graph, task ID, dependency, trigger rule은 유지한다. 완료 sensor의 결과는 기존 10필드 XCom이다.
- 원천 API·pagination·원문 보존·Backend ingest/완료 API·보류/게시 정책은 변경하지 않는다. Backend가 데이터 집계와 게시 상태를 소유한다.
- schedule `20 3 * * *`, KST, catchup=False, deterministic producer/page key, FULL 페이지 흐름, retry/timeout/reschedule 정책을 유지한다.
- PARTIAL은 task success + WARNING/PARTIAL, FULL은 success + INFO/FULL, pending은 terminal event 없음, 실패/재시도는 기존 상태와 severity/attempt/willRetry를 유지한다.
- 로그는 전역 exactly-once가 아니다. 같은 시도에서 한 호출의 중복 저장은 없어야 하지만 재실행/replay의 새 완료 관측은 정상이다.
- secret 설정과 resource limit은 변경하지 않는다. 테스트 서비스는 외부 network 없는 합성 의존성만 사용한다.

### 기존 Compose 검증 경계 유지

README와 `docs/nara-local-runbook.md`의 로컬 개발 설정 검증은 `docker compose --env-file .env config --quiet`를 사용한다. `--quiet`는 해석된 설정값 전체를 출력하지 않고 Compose 구성을 검증하기 위한 옵션이다. 실제 `.env`를 읽는 명령이므로 이 설명을 이번 MAT-275의 실행 지시로 사용하지 않는다. 이번 작업에서는 실제 `.env` 열람·해당 명령 실행·서비스 기동·운영 명령 실행을 하지 않는다.

CI의 합성 설정 검증은 기존 `.github/workflows/ci.yml`의 `docker compose --env-file /dev/null -f docker-compose.yaml config --quiet`를 유지한다. 실제 `.env` 대신 `/dev/null`을 지정하는 이 경계와 `--quiet` 사용을 보존하며, 이번 문서 보완에서는 CI 명령도 실행하거나 수정하지 않는다.

### 기존 배포 경계 유지

`.github/workflows/ci.yml`와 `docs/deployment.md`의 배포 계약을 그대로 유지한다. 원본 저장소의 main push에서 verify가 통과한 build 입력을 publish가 검증·게시하고, publisher가 반환한 digest로 `ghcr.io/mate-pjt/mate-pipelines@sha256:<64 lowercase hex>` 참조를 만든다. 배포 identity는 이 검증된 immutable digest이며 재사용 tag를 전달하지 않는다.

Deploy job은 main push 조건에 더해 `vars.MATE_PIPELINES_DEPLOY_ENABLED == 'true'` 조건을 충족할 때만 전용 `mate-pipelines-deploy` runner에서 실행한다. `needs.publish.outputs.image_ref`를 `IMAGE_REF`로 받아 형식을 확인하고, 유일한 고정 명령 `exec sudo -n -- /usr/local/sbin/mate-deploy-pipelines "$IMAGE_REF"`에 인자 하나로 전달한다. 이 job에는 checkout/build/Docker 직접 접근이 없으며, 명령의 실패 코드를 보존하고 배포를 직렬화한다. VM 서비스·runner 권한·실제 교체와 복구는 인프라 책임이다.

MAT-275의 로그 수정과 검증은 이 배포 명령의 실행 승인이 아니다. 이번 작업에서는 고정 배포 도구 실행, 도구·runner 권한 변경, 운영 적용·VM 접근, DAG unpause·실제 수집 제어를 수행하지 않는다. CI·배포 도구·배포 문서도 수정하지 않는다.

## 정확한 편집 경로

| 경로 | 허용 변경/담당 |
| --- | --- |
| `implementation_plan.md` | 전략·증거·audit·test/review 인계 갱신 |
| `config/log_config.py` | implement: Mate 전파, task handler 교체 제거와 이유 주석 |
| `components/mate_pipelines/pipeline_logging.py` | implement: 허용 필드 직렬화, formatter/handler 제거, 한국어 역할 docstring |
| `tests/test_remote_errors_and_logging.py` | implement focused expectation 조정, test routing/필드/escape/중복/노출 검사 |
| `tests/test_industry_master_completion_runtime.py` | implement formatter import/메시지 expectation 조정, test 관련 계약 보강 |
| `tests/test_airflow_pipeline_logging_runtime.py` | test: 실제 worker/task/저장 로그 검증 신규 |
| `tests/fixtures/airflow_pipeline_logging_runtime_dag.py` | test: 합성 경계로 생산 완료 함수를 실행하는 DAG |
| `tests/fixtures/airflow_pipeline_logging_runtime_support.py` | test: 필요시 합성 응답·worker 지원; DAG 탐색 시 실행 부작용 금지 |
| `.dockerignore` | 2026-10-19 후속 명시 승인: 위 신규 runtime test/fixture 3파일의 정확한 `!` 예외만 추가. 디렉터리/glob 예외와 다른 파일의 포함 변경 금지 |

그 외 production DAG, sync_runtime/flow, task_execution, Backend client, Dockerfile/Compose/CI, `.agents/**`, `logs/.gitkeep`, mate-docs 편집 금지. 범위를 넘는 보완 필요는 총괄에 보고한다.

## Coding steps와 검증 인계

### Implement

전체 전략: production 두 파일에서 공통 로그 경로와 직렬화를 함께 교체하고 업무 정책을 보존한다. 첫 절의 일괄 승인에 근거해 strategy/step label을 기록한다. 각 step의 focused 검증·완료 보고·`complete step`을 순서대로 수행한다.

1. **MAT275-log-delivery**: root 전파와 단일 직렬화 구현, 직접 관련 기존 테스트의 handler/formatter expectation 조정. extra 계약, immutable context, 개행 escape, severity/0/False 보존을 focused 검산한다. 한쪽만 수정한 중간 상태를 완료로 보고하지 않는다.
2. **MAT275-implementation-audit**: 실제 DAG graph와 최종 diff를 계약에 대조한다. 함수 주석 필요 여부, 공통 logger 영향, retry/failure 불변을 확인하고 implementation-self-audit을 PASS/FAIL/N/A+근거로 기록한다. debug/profiler는 production에 남기지 않는다. FAIL이 남으면 test로 인계하지 않는다.

이 설계의 변경 전 재현을 수정 후 검증 결과로 재사용하지 않는다. 새 실제 task 회귀 테스트 작성과 독립 판정은 test 대화가 담당한다.

### Test의 최소 관측 기준

테스트 담당은 실제 diff와 Linear를 읽고 matrix·반례·fixture를 독립 결정한다. 다음은 done_when의 관측 기준이다.

- pinned Airflow3.2.1/Python3.13, production config 그대로, 외부 network 차단, 합성 HTTP만 사용한다.
- 실제 LocalExecutor spawn worker와 SDK supervisor child를 거쳐 생산 완료 함수와 task runner를 실행한다. 합성한 실행/API 경계를 명시한다. process-state probe나 dag.test 기본 in-process 실행만으로 대체하지 않는다.
- 닫은 실제 파일을 다시 읽은 JSON으로 판정한다. logger/run/task/attempt 경로로 제품 이벤트를 구분한다. debug/XCom에 문자열이 있다는 이유로 통과시키지 않는다. assertLogs/event mock/wrap/테스트 handler/formatter 직접 호출은 저장 로그 oracle이 아니다.
- PARTIAL task/DAG success와 XCom, 저장 WARNING/INDUSTRY_SYNC_COMPLETED/status=PARTIAL/finalDeferredRelationItemCount=18을 연결한다. FULL은 INFO/FULL/0, pending은 terminal event 없음, BLOCKED/영구 실패는 성공 완료 없음, retry/응답 유실은 실제 attempt와 결과를 대조한다.
- 호출당 중복 없음, 동시 run/task 로그 혼입 없음, token/raw/free-text marker 없음, 개행 위장 없음, 허용 필드/0/False 보존을 검사한다.
- 공유 변경이므로 REMOTE_REQUEST_FAILED의 실제 WARNING/ERROR와 willRetry/attempt/maxAttempts도 저장 파일에서 확인한다. 기존 단위·업종 DAG 테스트는 유지한다.
- test_*.py discovery에 포함하며 timeout·소유 process만 종료·임시 DB/log 정리를 갖춘다. 최종 성공을 skip으로 대체하지 않는다.

### Review / Inspect

review는 diff·계약·저장 파일 검증을 독립 판단한다. Python/Airflow, 책임/운영, 데이터/보안, 검증 무결성 네 관점을 검사하고 승인 범위의 결함 수정 뒤 focused 검증한다. 확대가 필요한 finding은 총괄에 보고한다.

Inspect와 commit/push/PR은 총괄 소유다. 이번 승인에는 commit/push/PR·운영 적용이 없다. 장기 문서 영향 후보는 “로그 호출 검증과 supervisor 저장 검증의 차이”이며 Inspect가 기존 문서 갱신 필요 여부를 최종 판단한다. design은 문서를 수정하지 않는다.

## 구체 검증 명령

구현 focused 검증은 새 verification image의 합성 SQLite에서 실행한다.

```bash
docker buildx build --platform linux/amd64 --network=none --load \
  --target verification --tag mate-pipelines:mat275-verification .

docker run --rm --pull never --platform linux/amd64 --network none --read-only \
  --tmpfs /tmp:rw,nosuid,size=1g --cap-drop ALL --security-opt no-new-privileges \
  -e AIRFLOW_HOME=/tmp/airflow \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow/airflow.db \
  -e MATE_RUNTIME_IMAGE_QC=1 \
  -e MATE_BACKEND_BASE_URL=http://backend.test \
  -e MATE_BACKEND_INGESTION_TOKEN=synthetic \
  --entrypoint /bin/bash mate-pipelines:mat275-verification -euc \
  'airflow db migrate >/tmp/migration.log 2>&1; python -m unittest tests.test_remote_errors_and_logging tests.test_task_execution tests.test_industry_master_completion_runtime tests.test_nara_industry_master_dag -q'
```

test는 같은 격리 명령의 unittest 대상을 신규 `tests.test_airflow_pipeline_logging_runtime`과 승인 matrix 대상으로 바꾼다. spawn opt-in 환경변수는 subprocess 시작 전에 설정하고 사용자의 서비스에 전역 정책을 적용하지 않는다.

Inspect full QC: `bash ops/ci/verify_image.sh` (verification/runtime build, migrate, full unittest/DAG QC). 운영 배포 명령이 아니다. 이 design 대화는 focused 회귀/최종 QC를 실행했다고 주장하지 않는다.

## Design 판정과 다음 단계

| 항목 | 판정과 근거 |
| --- | --- |
| Linear/승인 | PASS: 실제 이슈 조회, 일괄 승인/운영 금지 확인 |
| 원인 재현 | PASS: 실제 task success/PARTIAL18, emit handler=None, 저장 Mate0, control extra 유실 |
| 독립 merge/rollback | PASS: main 기반 단일 repo/branch, API/DB migration 없이 같은 slice revert 가능 |
| DAG/책임 | PASS(설계): production graph 변경 제외; 최종 graph 검산은 implement/test 필요 |
| retry/idempotency/partial recovery | PASS(설계): 정책 변경 제외, 공통 logger 실제 저장 검증을 요구 |
| 보안/외부 경계 | PASS: 합성 fixture/network none, 원문·secret 필드 추가 없음 |
| 사용자 변경 보존 | PASS: 보호 diff hash 동일, 제품 수정 없음 |
| implementation audit/test/review/full QC | N/A: 아직 미수행, 후속 전용 대화/총괄 담당 |
| 운영 적용 | N/A: 금지, 미수행 |

다음 명령은 `.agents/bin/workflow implement`이다. `refresh-rules`, `check`, 실제 MAT-275 재조회와 이 계획/필요 diff만 이어 읽는다. design 완료 후 이 대화는 workflow state를 더 변경하지 않고 총괄/구현 대화에 반환한다.

참고: [Airflow 3.2.1 task logging 공식 문서](https://airflow.apache.org/docs/apache-airflow/3.2.1/administration-and-deployment/logging-monitoring/logging-tasks.html)는 표준 logger의 root 전파를 설명한다. 이번 handler 상태와 extra 유실 판정은 설치 코드와 실제 파일 관찰에 근거한다.

## Implement 실행 기록 (2026-10-19)

실제 MAT-275를 다시 읽고 `In Progress`, 이 계획의 `approved/ready`, branch와 main 기준 HEAD를 확인했다. 보호 diff hash는 `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`로 일치했다. 외부 Linear는 수정하지 않았다.

전체 전략과 첫 step 상세를 구현 대화에 제시한 뒤 위 일괄 승인 근거로 `approve strategy MAT275-root-log-delivery`, `approve step MAT275-log-delivery`, `guard edit MAT275-log-delivery`를 기록했다. 적용 주체는 이 구현 대화다. 좁은 승인 범위에서 재질문 없이 진행하며 commit 승인은 기록하지 않는다.

첫 step은 production 두 파일에서 task handler 교체를 제거하고 root 전파와 허용 필드 직렬화를 함께 적용한다. 기존 관련 테스트 두 파일은 제거된 formatter 대신 생성 메시지/표준 formatter와 기본 Airflow config 보존을 검사한다. 독립 저장 로그 검증의 대체 근거로 사용하지 않는다.

### Focused 실행 조건과 진단

- 새 이미지: `mate-pipelines:mat275-verification`, ID `sha256:2dc8117b172464c5831f2bde6751640a6640c5d9bc456ff5909c2a57e6829756`. 위 `--network=none` build 완료. `/private/tmp/mat275-implementation-build.log`에 dependency/pip check와 build exit 0 근거를 보존했다. 최초 sandbox Docker socket 거부 후 승인된 socket 접근으로 실행했으며 제품 변경은 없었다.
- 첫 focused 실행은 구현자가 임시로 붙인 `timeout 240`이 검사 분량에 비해 짧았다. 가설은 (1) 여러 실제 DAG 실행의 총량이 제한을 넘음, (2) 특정 task 정지, (3) 테스트 실패다. 5분 이상의 프로세스 시간과 계속 갱신되는 task/run 진행 로그로 (1)을 확인하고 (2)는 당시 관찰에서 배제했다. (3)은 최종 결과 전이라 판정하지 않았다. 해당 실행은 중단(exit 137)했으며 통과 근거에서 제외한다. 원본은 `/private/tmp/mat275-implementation-focused.log`다.
- `refresh-rules/check` 뒤 이 대화 소유의 `mat275-implement-focused`만 stop/자동 제거했다. 제품 수정 없이 같은 이미지·검사·격리 조건으로 `timeout -k 10 1800`을 적용해 다시 실행했다. 수정된 제한은 테스트 기대나 production 동작을 바꾸지 않는다.

최종 focused 명령:

```bash
docker run --rm --name mat275-implement-focused-final --pull never --platform linux/amd64 \
  --network none --read-only --tmpfs /tmp:rw,nosuid,size=1g \
  --cap-drop ALL --security-opt no-new-privileges \
  -e AIRFLOW_HOME=/tmp/airflow \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow/airflow.db \
  -e MATE_RUNTIME_IMAGE_QC=1 -e MATE_BACKEND_BASE_URL=http://backend.test \
  -e MATE_BACKEND_INGESTION_TOKEN=synthetic \
  --entrypoint /bin/bash mate-pipelines:mat275-verification -euc \
  'airflow db migrate >/tmp/migration.log 2>&1; timeout -k 10 1800 python -m unittest tests.test_remote_errors_and_logging tests.test_task_execution tests.test_industry_master_completion_runtime tests.test_nara_industry_master_dag -q' \
  > /private/tmp/mat275-implementation-focused-final.log 2>&1
```

### MAT275-log-delivery 결과

- **PASS**: 최종 focused 실행 exit 0, `Ran 53 tests in 849.621s`, `OK`, skip 없음. 성공 근거는 `/private/tmp/mat275-implementation-focused-final.log` 마지막 요약이다. 중단한 첫 실행은 제외했다.
- 실제 편집은 `config/log_config.py`, `components/mate_pipelines/pipeline_logging.py`, 직접 관련 기존 테스트 두 파일, 이 계획으로 한정됐다. root 전파와 메시지 직렬화를 함께 반영했으며 namespace/severity/extra/필드 순서/0/False와 frozen context 선언을 유지했다. CR/LF는 필드와 메시지 모두 escape한다.
- `pipeline-conventions-check`: PASS. retry/idempotency/timeout/pagination/partial success/XCom/Pool/원문 보존의 소유 코드에 diff가 없다. 공통 오류 처리 및 업종 완료 runtime/DAG focused 검증도 통과했다. 허용 필드 밖의 record 속성이나 원문·인증값을 직렬화 대상에 추가하지 않았다.
- `git diff --check` PASS. 제거한 Mate handler/formatter의 production/test 참조가 없고 생산 코드에 재현 profiler/debug를 넣지 않았다. 로그 관련 production 변경은 +17/-77줄이다.
- 계획과의 차이는 검사 실행 제한을 240초에서 1800초(+강제 종료 유예 10초)로 고친 것뿐이다. 검사 범위·기대값·제품 전략의 확대는 없다.
- 기존 단위 캡처와 `dag.test()` 기반 검증이다. 실제 LocalExecutor worker/supervisor 저장 파일, 동시 task 격리와 저장 단계 masking까지 통과했다고 해석하지 않는다.

첫 step 완료 뒤 `complete step MAT275-log-delivery`로 편집 승인을 만료한다. 두 번째 `MAT275-implementation-audit`은 최종 graph/diff/함수 주석과 운영 경계를 대조하고 이 계획에 판정과 남은 한계를 기록하는 단계다. 구현 대화에 전략을 제시했으며 같은 일괄 승인 근거로 step 승인과 guard를 기록한다. 추가 production 변경은 예정하지 않는다.

### Implementation self-audit

판정 대상은 승인된 **구현 단계**의 최종 production diff다. 필수 12항목은 모두 PASS이며 미해결 FAIL은 없다. 실제 저장 로그를 포함한 Linear 전체 `done_when`은 아래 별도 단계의 미검증 항목이 남아 있으므로 이 이슈 전체를 완료한 것은 아니다.

| Area | 판정 | 구체 근거 |
| --- | --- | --- |
| Approved contract | PASS | `config/log_config.py:17`의 빈 handler/root 전파와 `pipeline_logging.py:130`의 단일 메시지 직렬화를 함께 적용했다. `sync_runtime.complete_industry_sync_run`의 FULL/PARTIAL/pending/실패 판단과 10필드 결과는 변경하지 않았고 기존 완료 정책/runtime focused 검사가 통과했다. |
| Scope | PASS | 새 제품 diff는 승인된 로그 production 2파일과 관련 기존 test 2파일뿐이다. 계획에는 실행 근거만 추가했다. DAG/runtime/client/Compose/Dockerfile/CI에 diff가 없다. 보호 diff hash가 시작값과 동일하며 HEAD도 `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6` 그대로다. |
| DAG graph | PASS | 실제 DagBag으로 `test_nara_industry_master_dag.py:53`의 정확한 10 task/19 edge/완료 단일 leaf 검사가 통과했다. join의 `none_failed_min_one_success`, 두 sensor의 `all_success`, 2개 mapped task와 길이 0 mapping 처리도 기존 검사에서 유지됐다. 새 분기/TaskGroup/skip 경로가 없다. |
| Responsibilities | PASS | DAG는 `build_sync_flow`를 통해 orchestration만 유지한다. 이번 변경은 로그 생성 경계의 형식과 Airflow 전달 경로만 맡는다. HTTP/client, Backend 집계·게시·DB 쓰기 책임으로 이동한 로직이 없다. |
| Data boundary | PASS | Backend client와 업종 runtime diff가 없다. focused 검사에서 고정 `expectedRunRevision`, 같은 완료 request body/key, 원문 접수 후 receipt 흐름과 정확한 최종 XCom 10필드를 유지했다. 로그 허용 필드와 `PipelineLogContext`의 frozen/slots 선언도 그대로다. |
| Failure and recovery | PASS | `task_execution.execute_remote_call`의 retryable/attempt/maxAttempts/willRetry 및 WARNING/ERROR 선택은 변경하지 않았다. 관련 13개 기존 task_execution 검사와 업종 완료의 응답 유실·재실행·pending·차단/영구 실패 검사가 통과했다. 메시지에서 동일 호출의 suffix를 한 번 만들며 전역 exactly-once나 worker 저장 중복까지 주장하지 않는다. |
| Capacity and scheduling | PASS | `nara_industry_master_sync`의 KST `20 3 * * *`, catchup=False, `nara_api` Pool/priority, source retry 2회, Backend retry 1회/60초, reschedule/timeout 설정에 diff가 없다. `test_nara_industry_master_dag.py:44,63,77`의 실제 DAG 속성 검사가 통과했다. |
| Configuration and security | PASS | `config/log_config.py:7`의 deepcopy와 기본 handler/formatter 보존을 검산했다. serializer는 기존 eventCode와 context 허용 필드만 읽고 bool/enum/0/False/CR/LF 표기를 보존한다. raw/auth/free-text/임의 record 속성을 출력에 추가하지 않는 기존 assertion을 유지했다. DAG import의 외부 I/O 차단 검사도 통과했다. 실제 저장 masking/혼입은 미검증으로 구분한다. |
| Function documentation | PASS | 유지되는 변경 함수 `get_pipeline_logger`, `log_pipeline_event`, `_format_log_value`를 전부 검토했다. root 전달, SDK extra 유실에 대비한 메시지 보존, enum/bool/개행 처리의 한국어 역할 docstring을 갱신/추가했다. 새 의미 변경 함수의 주석 생략은 없다. 삭제한 handler/formatter의 오래된 설명과 import도 제거했다. |
| Maintainability | PASS | 직렬화는 `log_pipeline_event` 한 경계에 모았고 기존 namespace/enum/field mapping을 재사용했다. 사용자 정의 FileTaskHandler와 formatter 수명 관리를 제거했으며 남은 참조가 없다. 새 추상화·업무 로직 중복·진단용 production 코드가 없다. |
| Validation integrity | PASS | 새 verification image의 합성 SQLite/network none 환경에서 승인된 4개 focused module, 53 tests, 849.621초, exit 0/OK/skip 없음. 제거된 formatter 관련 assertion은 생성 record/message와 Airflow 기본 config 보존으로 옮겼고 업무 결과·심각도·금지 필드 기대를 완화하지 않았다. 중단한 첫 실행과 변경 전 재현은 최종 통과 근거에서 제외했다. |
| Residual risk | PASS | 실제 LocalExecutor spawn worker→SDK supervisor→닫힌 저장 파일의 독립 증명, 동시 task/run 격리와 저장 단계 masking, 독립 review 및 inspect full QC는 아직 수행하지 않았다. 현재 focused 통과를 그 증명으로 사용하지 않는다. 운영 적용은 승인 범위 밖이며 수행하지 않았다. |

| 별도 단계 / 제외 범위 | 판정과 이유 |
| --- | --- |
| 실제 worker 저장 로그·독립 test/review | N/A: 승인된 다음 전용 대화의 소유 범위. 구현자가 새 회귀나 matrix를 작성하지 않았다. |
| Inspect full QC와 장기 문서 최종 판정 | N/A: 총괄/inspect 소유. 문서 영향 후보는 기존 설계의 “로그 호출 검증과 supervisor 저장 검증의 차이”를 그대로 인계하며 문서는 수정하지 않았다. |
| 운영 접근/적용/수집 제어, Backend/저장 정책, commit/push/PR, Linear 수정 | N/A: 금지 또는 총괄 소유이며 미수행. |

### 구현 인계 상태

두 coding step과 self-audit을 완료했다. 두 번째 step은 계획의 audit 기록만 추가했고 제품 diff가 바뀌지 않아 통과한 focused 검사를 불필요하게 반복하지 않았다. 최종 `git diff --check`, 경로 대조, 보호 hash 검사를 통과했다. 보호 hash는 `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`다.

`complete step MAT275-implementation-audit`로 마지막 편집 승인을 만료한 뒤 workflow state 소유권을 총괄에 반환한다. 이 대화는 후속 workflow를 시작하거나 다른 대화에 메시지를 보내지 않고 대기한다. 다음 담당은 `.agents/bin/workflow test`로 시작해 실제 Linear와 최종 diff를 독립 판단한다. Linear는 기존 `In Progress`를 유지한다.

## Independent test 실행 (2026-10-19)

test 전용 대화에서 launcher/refresh/check, 실제 MAT-275, 승인 계획, production diff와 기존 테스트를 독립적으로 읽었다. Linear의 일괄 승인과 전달된 같은 범위의 재승인 면제에 근거해 `approve matrix MAT275-stored-worker-logs`, `guard edit MAT275-stored-worker-logs`를 기록했다. 사용자 보호 diff hash는 시작값과 동일하다. 이 단계의 파일 작성은 허용된 테스트 3개와 이 계획으로 제한하며 production finding은 수정 없이 보고한다.

| Matrix | P0/P1 반례·경계 | 새 저장 oracle와 직접 관련 회귀 |
| --- | --- | --- |
| M1 completion | PARTIAL 18을 FULL/INFO/0으로 오인하거나 필드를 누락 | 실제 LocalExecutor spawn → SDK child → 생산 완료 함수; task/DAG success, XCom 10필드와 닫힌 JSON 파일 WARNING/PARTIAL/18 및 INFO/FULL/0 대조 |
| M2 false completion | pending, BLOCKED, HTTP 영구 실패, 잘못된 partial이 완료로 기록 | 각 실제 task 상태, terminal event 부재, return XCom 부재와 ERROR 대조 |
| M3 retries | 응답 유실·429 첫 시도와 최종 결과 혼동, 중복 전달 | 실제 attempt 별 파일에서 WARNING/ERROR, attempt/maxAttempts/willRetry; 동일 revision 재전달과 성공 시도에만 완료 |
| M4 isolation | 중복 handler, 같은 task의 다른 run 또는 병행 task 혼입 | 복수 workload 동시 실행 및 다른 run; 호출 수와 저장 이벤트 수, 파일 귀속과 고유 requestKey 대조 |
| M5 safe fields | raw/auth/free-text 누출, CR/LF 위장, 0/False 유실 | 합성 HTTP body/예외 marker 비노출; 안전 context의 CR/LF escape와 0/False 저장; stdlib extra 계약 기존 회귀 |
| M6 integration | fixture import I/O, production graph 변화, 이미지에서 새 검사 누락 | DagBag shape/기존 production graph/import 검사; 기본 verification inventory와 unittest discovery를 mount 실행과 별도 판정 |

Focused command는 `python -m unittest tests.test_airflow_pipeline_logging_runtime tests.test_remote_errors_and_logging tests.test_task_execution tests.test_nara_industry_master_dag -q`다. 실제 worker suite를 먼저 실행하고 직접 관련 회귀를 이어간다. 기존 완료 전체 DAG suite는 구현에서 약 850초가 소요됐으며 새 저장 oracle와 겹치지 않는 정책 검사를 선택해 실행한다. full QC는 총괄 inspect의 `bash ops/ci/verify_image.sh`다.

현재 `.dockerignore`는 파일별 allowlist로 새 세 경로가 제외된다. 허용 범위 밖 설정은 편집하지 않는다. 새 verification image를 만들고 세 파일만 read-only bind mount해서 저장 oracle를 수행하되, 기본 이미지에 실제 포함되는지 독립 검사해 CI 회귀 방지 공백을 finding으로 남긴다. 마운트 실행 성공을 기본 CI 통합 성공으로 해석하지 않는다.

### Test 환경·관찰 경계와 fixture 진단

- 새 image: `mate-pipelines:mat275-test-verification`, ID `sha256:e5d4a65ac33c79ee5491cb68b11d4abacdb3359502fce08785594b573d1c41c6`. `docker buildx build --platform linux/amd64 --network=none --load --target verification --tag mate-pipelines:mat275-test-verification .` 성공. build 원본 `/private/tmp/mat275-test-build.log`.
- image와 현재 production SHA-256 일치: config `4e7c49c2c2dadc298f48cbff8e996829d1efd9307d47634cd6e68b36c42d993c`, logger `4b3fccdb88c49b2eea3ef79a2b69d6e7aa46a7462884c81c28dcf32b146183f9`, 수정하지 않은 sync runtime `5690bf3636a1e49e6c064d3d7641e77d9b02792add43b38eede82737b8a21fc6`.
- Airflow/Python 3.2.1/3.13과 spawn을 runner에서 필수 assert한다. production `log_config.LOGGING_CONFIG`를 그대로 사용한다. `network=none`, root readonly, `/tmp` tmpfs, cap-drop ALL, no-new-privileges와 파일 3개 read-only mount를 적용하고 실제 Docker inspect로 격리 옵션도 대조했다. 로컬 합성 SQLite·인증값 외 운영 값은 사용하지 않는다.
- scheduler daemon 대신 Airflow의 `DAG.test(use_executor=True)` scheduling loop를 사용한다. selector에서 생성된 실제 `LocalExecutor` 객체를 보관하는 관찰용 patch만 두며 worker loop, queue, `_execute_work`, `supervise`, SDK `ActivitySubprocess/task_runner`, 파일 writer를 교체하지 않는다. 실제 worker PID와 task PPID를 대조하며 `executor.end()`가 worker를 join한 뒤에만 로그를 읽는다.
- Execution API는 동일 컨테이너의 ephemeral localhost HTTP/uvicorn에서 Airflow 실제 route와 SQLite 처리를 사용한다. `InProcessExecutionAPI.app`의 JWT·connection·variable·XCom access override가 적용되므로 운영 인증·권한 검증은 아니다. 별도 FastAPI 구현이나 fake XCom 저장소는 없다.
- 업무 경계는 `requests.post`만 합성하며 production `complete_industry_sync_run`, Backend parser/validation, `execute_remote_call`을 그대로 거친다. 응답 유실은 첫 attempt에 Timeout을 주고 다음 attempt에 같은 terminal 응답을 제공한 것으로, 실제 Backend commit·멱등 저장의 E2E 증거가 아니다. response body/exception의 private marker를 저장 전체 파일에서 검사한다.
- logger/event/formatter를 mock·wrap하거나 테스트 handler·assertLogs·직접 formatter 호출을 쓰지 않는다. XCom·보조 process/request 파일만으로 로그 저장 성공을 판정하지 않는다. 최종 판정은 닫힌 JSON의 logger/level/event와 실제 DB 상태를 함께 사용한다.
- 첫 runtime은 task/DAG success 뒤 fixture가 잘못 보관한 executor에 `workers`가 없어 실패했다(`/private/tmp/mat275-test-stored-v1.log`). 가설: selector가 다른 객체 반환 / end가 workers 삭제 / 설정된 executor 차이. 설치 소스에서 `ExecutorLoader.load_executor`가 호출마다 새 객체를 만드는 것을 확인했고 LocalExecutor.end는 workers 속성을 삭제하지 않으며 실행 로그의 executor도 LocalExecutor였다. selector 관찰을 수정했다. 제품 결함이나 통과 근거로 사용하지 않는다.
- 수정 fixture의 1차 전체 저장 검사(v2)는 5 tests/9 DAG runs, 205.139초, OK/skip 없음(`/private/tmp/mat275-test-stored-v2.log`, archive 추출 `/private/tmp/mat275-test-v2-evidence`). 최종 검사는 run별 다른 syncRunId와 모든 호출 대비 저장 이벤트 수를 추가하고 discovery 경로로 재실행한다. 이 추가는 승인 matrix M4의 혼입·중복 탐지력을 보강한다.
- 직접 관련 기존 회귀: `tests.test_remote_errors_and_logging`, `tests.test_task_execution`, `tests.test_nara_industry_master_dag`, `tests.test_industry_master_completion_runtime.IndustryCompletionPolicyTests` 40 tests/0.663초, OK/skip 없음. 원본 `/private/tmp/mat275-test-focused.log`. 격리 image에서 migrate 후 `timeout -k 10 900 python -m unittest <위 네 대상> -q`로 실행했다.

### 범위 밖 finding: 기본 verification/CI에 회귀 파일 누락

**P1 / FAIL — 신규 저장 로그 검사가 기본 image에 포함되지 않는다.** 마운트 없는 새 verification image의 세 경로 존재 여부가 전부 false였고, `unittest.defaultTestLoader.discover("tests", pattern="test_airflow_pipeline_logging_runtime.py").countTestCases()`는 **0**이었다. `.dockerignore`의 `**` 차단과 파일별 예외 방식 때문에 기존 `COPY tests/` 및 full discovery가 새 검사를 볼 수 없다. 기존 packaging 검사 `tests/test_deployment.py:138`도 현재 source의 모든 `.py`가 allowlist에 있어야 한다고 요구한다.

최소 보완 후보는 `.dockerignore`에 다음 **세 개의 정확한 파일 예외만** 추가하는 것이다. Dockerfile/CI resource 설정이나 production 동작 변경은 필요하지 않다. `.dockerignore`는 승인된 8경로 밖이며 총괄의 추가 지시에 따라 **미편집** 상태로 finding을 반환한다. 이후 총괄이 범위를 결정하면 새 image를 다시 build하여 마운트 없이 신규 5개 discovery와 기존 packaging 검사, inspect full QC를 실행해야 한다.

```text
!tests/test_airflow_pipeline_logging_runtime.py
!tests/fixtures/airflow_pipeline_logging_runtime_dag.py
!tests/fixtures/airflow_pipeline_logging_runtime_support.py
```

기존 packaging 검사를 마운트된 실제 source에서 별도 실행한 결과도 **FAIL**이다: `python -m unittest tests.test_deployment.RuntimePackagingTests.test_docker_context_has_no_directory_or_glob_exceptions -v` → 1 test/0.675초, 위 세 경로만 missing. 원본 `/private/tmp/mat275-test-packaging.log`. 마운트 없는 CI가 현재 이를 놓치는 이유는 파일 자체가 image에 없어서 expected inventory에서도 사라지기 때문이다.

### 변경 전 코드의 동일 worker 경로 대조

`git show HEAD:config/log_config.py`와 `git show HEAD:components/mate_pipelines/pipeline_logging.py`를 임시 파일로 보존해 같은 새 image에 read-only mount했다. hash는 설계 baseline의 두 파일과 각각 정확히 일치한다. repository 파일을 되돌리지 않았다. 실행은 `bash /private/tmp/mat275-test-baseline.sh`; exit 0은 아래 **누락 재현 assertion이 충족됐음**을 의미하며 제품 정상 판정이 아니다.

- 실제 `LocalExecutor` worker PID 13/14, run `manual__2026-10-19T08:43:48.546813+00:00`.
- PARTIAL/FULL/safe_fields 세 task와 DAG 모두 success. PARTIAL XCom 10필드는 PARTIAL/PARTIALLY_APPLIED/PARTIALLY_COMMITTED/deferred18.
- 닫힌 저장 JSON은 partial 12줄/full 12줄/safe_fields 11줄이지만 Mate namespace 이벤트는 모두 **0개**. 새 oracle의 필수 기대(완료 경고 1개)를 만족하지 못한다.
- 재현 원본 `/private/tmp/mat275-test-baseline.log`, 보존된 저장 문자열·상태 `/private/tmp/mat275-test-baseline-evidence/tmp/mat275-stored-baseline/results.json`, HTTP/process 관찰은 같은 폴더 `calls/**`.
- 이는 기존 설계 재현의 LocalExecutor spawn 공백까지 보완한다. 운영 task나 인증/Backend 저장 E2E를 실행한 것은 아니다.

fixture는 빠르고 유한한 검증을 위해 자체 sensor timeout 2초, retry delay 0초, retries 1, task execution timeout 90초, 한 executor의 parallelism 2를 사용한다. 이 설정은 합성 fixture/자식 환경에만 존재하며 production DAG/resource/CI에는 diff가 없다. pending의 관측 범위는 timeout으로 실패할 때까지 완료 이벤트가 없다는 것이다. 운영의 전체 reschedule 시간 정책을 검증했다고 주장하지 않는다.

### 최종 matrix 판정과 증거

최종 실행 `bash /private/tmp/mat275-test-run.sh`는 **exit 0**, `Ran 5 tests in 217.109s`, `OK`, skip 없음이다. 내부 명령은 `python -m unittest discover -s tests -p test_airflow_pipeline_logging_runtime.py -v`이며 migration은 별도 합성 DB에서 실행한다. 같은 pinned image/production logging 설정의 **9 DAG runs, 닫힌 저장 파일 17개, Mate 이벤트 25개, terminal 완료 7개**를 대조했다. 두 run의 실제 task 실행 구간은 최대 9.444초 겹쳤다.

증거 루트는 `/private/tmp/mat275-test-evidence/tmp/mat275-stored-nebyw4cg`다. `results.json`에는 run/task 상태·최종 XCom·worker PID·실행 구간·원래 저장 JSON 문자열이 있고, `airflow/logs/**/attempt=*.log`는 실제 파일 사본이다. `calls/**`는 이벤트 생성 함수가 아닌 합성 HTTP 요청·실제 child identity의 보조 증거다. 원본 unittest 및 archive는 `/private/tmp/mat275-test-stored-final.log`, 전체 묶음은 `/private/tmp/mat275-test-evidence/evidence.tar.gz`다.

| Matrix | 판정 | 실제 evidence |
| --- | --- | --- |
| M1 completion | **PASS** | 성공 DAG 3개에서 PARTIAL/FULL task success 및 정확한 XCom 10필드. `INDUSTRY_SYNC_COMPLETED`는 호출당 1개, PARTIAL은 WARNING/PARTIAL/18, FULL은 INFO/FULL/0. 생산 requestKey는 첫 run 12/13, 병행 run 112/113 및 212/213으로 다르게 대조. `test_partial_full_task_dag_xcom_and_stored_severity` 통과. |
| M2 false completion | **PASS** | pending은 readiness만 남긴 뒤 timeout 실패, BLOCKED/401/잘못된 PARTIAL은 첫 시도에서 ERROR와 task/DAG failed. 완료 이벤트·return XCom 없음. `test_pending_blocked_permanent_and_malformed_have_no_false_completion` 통과. |
| M3 retries | **PASS** | 응답 유실 attempt1은 TIMEOUT/WARNING/willRetry=true/1/2, attempt2만 PARTIAL18 완료·task/DAG success. 429 소진은 WARNING/true/1/2 → ERROR/false/2/2, 완료 없음. 각 시도 body는 정확히 `{expectedRunRevision: 7}` 한 번. `test_lost_response_and_retry_exhaustion_store_distinct_attempts` 통과. |
| M4 isolation/duplicates | **PASS** | 실제 spawn worker PID와 task child PPID, production config/빈 Mate handler/root 전파 확인. 병행 run별 고유 syncRunId·safe requestKey 및 실제 실행 구간 교집합 확인. 각 HTTP 호출당 readiness 또는 실패 이벤트 1개, terminal 성공 호출당 완료 1개, 동일 key 중복 직렬화 없음. `test_real_spawn_worker_child_config_and_file_isolation` 통과. |
| M5 safety | **PASS** | 전체 저장 파일에서 raw/auth/free-text/예외 marker 4종 없음. CR/LF는 실제 줄로 남지 않고 escape되며 itemCount=0/retryable=false/willRetry=false/attempt=0/maxAttempts=0 보존. `test_private_markers_escape_zero_false_survive_closed_file` 통과. 기존 extra/enum/불변 context/로그 설정 회귀 포함 직접 관련 40개도 PASS. |
| M6 integration | **FAIL** | 실제 fixture DAG 7개 import 성공, production DAG shape/import I/O 회귀 PASS. 그러나 기본 image inventory 3파일 없음/discovery 0개 및 기존 packaging unittest 1개 FAIL. 위 P1 finding이 해결되기 전 CI 회귀 통합 완료로 판단하지 않는다. |
| 수정 전 누락 감지 | **PASS** | 동일 LocalExecutor 경로에서 baseline은 task/DAG success와 PARTIAL18 XCom을 유지하면서 저장 Mate0. 수정 후 완료 기대를 만족하지 못하므로 oracle가 원래 결함을 감지함. |
| production logging 결함 | **N/A (추가 finding 없음)** | 이번 독립 검사에서 두 production 변경 파일의 새 결함은 발견하지 못했다. 결함 없음의 일반 증명은 아니며 합성 경계의 한계를 유지한다. |
| source pagination/ingestion·Backend 저장/운영 인증 | **N/A** | 변경 없는 외부 책임이고 이번 승인 범위가 실제 완료 함수와 로그 전달에 한정된다. 실제 외부 수집/Backend·운영 서비스에 접속하지 않았다. |
| full QC·독립 review·Wiki 판정 | **N/A** | 후속 review/총괄 inspect 소유. `bash ops/ci/verify_image.sh`를 이 대화에서 실행하거나 장기 문서 필요 여부를 확정하지 않았다. |

대표 증거는 `airflow/logs/dag_id=mat275_logging_success/run_id=manual__2026-10-19T08:43:54.779263+00:00/task_id=partial/attempt=1.log`의 `level=warning` 및 아래 `event`다.

```text
industry_sync_partial | eventCode=INDUSTRY_SYNC_COMPLETED operation=getIndstrytyBaseLawrgltInfoList requestKey=industry-sync:12 status=PARTIAL finalDeferredRelationItemCount=18
```

최종 fixture SHA-256:

- test module: `5de05d80b1034f32470cb79e18d1d813d85d69e63a1f5ff7e7b0fec0b2d8000b`
- DAG: `452dd6b9934d531206631cdb4dbfafb68eeffbf329f88018cc11d03c3c7e268d`
- support: `6db15547f0f88fda768dfdc12bcf6d64cc3a2d3107b3a26336d05538cb34f09f`

### Test 인계

이 테스트 대화가 새로 편집한 repository 파일은 신규 테스트 3개와 이 계획뿐이다. production 두 파일과 기존 집중 테스트 두 파일은 구현 인계 상태 그대로다. 보호 diff hash `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`, HEAD `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6`를 유지했고 `git diff --check`를 통과했다. v1/v2 종료 컨테이너만 정리했으며 최종/대조/focused는 자동 제거했다. 검증 image와 증거는 후속 독립 review를 위해 보존한다.

**실제 저장 동작 검증은 PASS, 기본 CI 연결은 P1 FAIL로 남는다.** 전체 이슈 완료나 inspect 통과로 해석하지 않는다. 총괄은 범위 밖 `.dockerignore` 최소 보완의 처리 여부를 결정하고 독립 review와 inspect를 이어간다. 이 대화는 Linear/외부 상태·commit/push/PR·운영 제어를 수행하지 않았으며 다른 대화에 메시지를 보내지 않았다. 이 보고로 workflow state 소유권을 총괄에 반환하고 이후 state를 수정하지 않고 대기한다.

## Independent review 실행 (2026-10-19)

이 절은 R1 보완 전의 리뷰 이력이다. 현재 finding 처리와 review gate는 문서 마지막의 **R1 독립 review 후속** 판정을 따른다.

review 전용 대화가 `.agents/bin/workflow review`, `refresh-rules`, `check`를 실행하고 실제 MAT-275를 다시 읽었다. `pipeline-conventions-check`, `pipeline-test-planner`, `diagnose`를 적용했다. production 두 모듈 전체와 diff, 직접 관련 기존 테스트 두 파일의 diff, 신규 테스트/fixture 세 파일 전체, 호출부·업종 DAG/flow·완료 함수·공통 retry 처리·패키징 경계를 독립적으로 대조했다. 구현/test의 PASS 설명 자체를 판정 근거로 삼지 않고 실행 원본, 저장 파일과 assertion도 확인했다.

### Review 전략과 승인 경계

기존 일괄 승인에 근거해 `approve review-fixes MAT275-review-evidence`, `guard edit MAT275-review-evidence`를 기록했다. 전략은 이미 저장된 합성 실행 증거를 별도 checker로 검산하고, P1 패키징 누락은 기존 이미지 inventory/discovery와 기존 packaging unittest 1개로 재현한 뒤 이 계획만 갱신하는 것이다. repository의 제품·테스트 수정은 필요하지 않았다. `.dockerignore`는 여전히 승인 8경로 밖이며 추가 승인 답변을 받지 않았으므로 편집하지 않았다. checker는 `/private/tmp/mat275-review-evidence.py`에만 두었다. 모든 편집은 `apply_patch`로 수행했다.

### 최종 finding 처리표

| ID / severity | 위치 / 도달 경로 | 영향과 직접 근거 | 처리 / 최소 보완 |
| --- | --- | --- | --- |
| R1 / **P1** | `.dockerignore:125-126`의 test allowlist, `tests/test_airflow_pipeline_logging_runtime.py:20-22`, `Dockerfile:30`의 verification COPY | 새 회귀 module과 fixture 2개가 `**` 차단에서 예외 처리되지 않는다. 기존 검증 image의 제품 두 파일 hash는 현재 소스와 같지만 신규 3파일 존재 여부는 모두 false이고 해당 unittest discovery는 0개다. 세 파일만 read-only mount하면 기존 `tests/test_deployment.py:138-148` 검사가 그 세 경로만 missing으로 실패한다. 기본 full discovery가 원래 로그 누락을 잡는 새 검사를 실행하지 않으므로 CI 통과만으로 회귀 방지를 보장할 수 없다. | **반영 필요 / 미해결 / 범위 확대 대기**. 앞 test finding과 동일 원인이므로 중복 산정하지 않는다. `.dockerignore`에 정확한 파일 예외 3줄만 추가한 뒤 새 image에서 mount 없이 discovery 5개와 실행 PASS, packaging PASS를 확인해야 한다. Dockerfile·CI 변경은 현재 근거상 필요하지 않다. |

P0 없음, 미해결 P1 **1개**, 추가 P2/P3 finding 없음. 승인 범위 안 제품 결함은 발견하지 못했다. 이는 검토한 diff와 합성 실행 범위의 결론이며 모든 실행 환경에서 결함이 없다는 증명은 아니다. R1을 거절하거나 해결 처리하지 않았으며, 기존 일괄 승인으로 범위 밖 파일을 수정하지 않았다.

### 관점별 독립 판정

| 관점 | 판정 | 코드·실행 근거 |
| --- | --- | --- |
| Python / Airflow | **PASS** | `config/log_config.py:6-22`는 기본 설정을 deepcopy하고 Mate의 handler만 비운 뒤 root로 전파한다. 기본 task handler/formatter와 severity 설정을 보존한다. `pipeline_logging.py:130-163`은 eventCode와 기존 context 필드만 순서대로 한 번 직렬화하고 extra 계약을 유지한다. bool/enum/0/False/CR/LF 처리와 변경 함수 세 개의 한국어 docstring을 확인했다. 삭제한 handler/formatter의 실행 참조가 없다. 두 모듈에 API/DB/file I/O나 무거운 parsing이 추가되지 않았다. 실제 child 저장 및 기존 설정 불변 assertion도 일치한다. |
| Orchestration / 인프라 / 책임 | **PASS (제품), R1은 검증 통합 FAIL** | production 변경은 로그 두 파일뿐이다. `dags/nara_industry_master_sync.py:14-28`, `industry_master/sync_flow.py:7-83`의 schedule/KST/catchup, graph/mapping/join, retry/timeout/reschedule, Pool/XCom 소유 코드에 diff가 없다. 실제 task 파일 경로/수명은 SDK/supervisor가 소유하고 Mate가 전역 파일 handler나 task별 mutable state를 추가하지 않는다. fixture의 HTTP 합성·로컬 API·SQLite·단축 timeout은 테스트 프로세스 안에만 있다. |
| 데이터 / 보안 / 복구 | **PASS** | `industry_master/sync_runtime.py:210-242`의 완료 판단·정확한 10필드 결과와 `task_execution.py:83-128`의 실패 분류/재시도/심각도는 그대로다. logger의 allowlist도 변경하지 않았다. event 메시지 호출은 고정 이름 또는 enum 기반이며 raw response·예외 원문을 새 직렬화 입력으로 추가하지 않는다. 저장 파일에서 PARTIAL18/FULL0, 실패·재시도 attempt 구분, 호출 대비 이벤트 수, run별 다른 업무 key와 네 private marker 비노출을 확인했다. 원문 보존/게시/DB 책임은 Backend에 남는다. |
| 검증 무결성 | **저장 oracle PASS / 기본 CI 연결 FAIL** | 신규 세 파일에서 event/logger/formatter mock·wrap이나 테스트 handler는 발견되지 않았다. `runtime_support.py:104-109`는 requests.post만 합성한다. `:174-189`의 executor selector patch는 실제 객체를 관찰하며 LocalExecutor queue/worker/supervise/task_runner를 교체하지 않는다. `:190-201`은 executor 종료 뒤 실제 DB와 파일을 읽고, test는 상태·XCom·level/event를 대조한다. 변경 전 HEAD 두 모듈을 같은 worker 경로에 놓았을 때 저장 Mate0을 감지한 원본도 확인했다. 다만 CI에서 oracle 자체가 제외되는 R1이 남는다. |

Airflow 설치 소스의 child JSON channel, root stdlib ProcessorFormatter 경로와 supervisor 파일 writer를 읽어 전달 경계를 대조했다. [Airflow 3.2.1 공식 task logging 문서](https://airflow.apache.org/docs/apache-airflow/3.2.1/administration-and-deployment/logging-monitoring/logging-tasks.html#writing-to-task-logs-from-your-code)도 root로 전파되는 표준 logger의 task 로그 연결을 설명한다. extra 보존 실패와 수정 결과는 문서 일반론이 아니라 이 버전의 실제 저장 증거로 판정했다.

### 리뷰에서 직접 재확인한 결과

1. **소스·증거 동일성 PASS**: 현재 config/logger/신규 세 파일 SHA-256은 위 test 최종 기록과 모두 같다. 기존 image ID도 `sha256:e5d4a65ac33c79ee5491cb68b11d4abacdb3359502fce08785594b573d1c41c6`와 같으며 image 내부 제품 두 파일 hash도 현재 값과 일치했다. 구현 원본의 53 tests/849.621s/OK, 독립 test 원본의 5 tests/217.109s/OK 및 관련 40 tests/0.663s/OK를 직접 읽었다. 이 리뷰에서 그 장시간 suite를 새로 실행했다고 주장하지 않는다.
2. **저장 원본 별도 검산 PASS**: `python3 -B /private/tmp/mat275-review-evidence.py`. 테스트 assertion 함수를 import하거나 실행하지 않는 별도 checker로 결과 JSON과 실제 17개 파일의 경로·내용 일치, 각 호출·작업 상태·심각도·업무 key·개행/0/False·private marker를 확인했다. 결과는 `runs=9, closed_files=17, events=25, terminal_events=7, concurrent_overlap_seconds=9.444, baseline_mate_events=0`이다. 첫 checker의 “attempt당 process 1개” 가정은 pending reschedule의 같은 attempt 내 두 child 때문에 틀렸으며, 모든 child의 PID/PPID/identity를 검산하도록 바로잡았다. 이는 검산 도구의 가정 오류이고 제품 finding이나 통과 근거가 아니다. 최종 checker만 PASS 근거로 쓴다.
3. **기본 image inventory/discovery FAIL 재현**: mount 없는 같은 image에서 세 경로의 `Path.exists()`가 모두 false이고 `unittest.defaultTestLoader.discover('tests', pattern='test_airflow_pipeline_logging_runtime.py').countTestCases()`는 0이다. inventory 확인 자체의 exit 0은 누락 상태를 성공으로 승인한 의미가 아니다.
4. **기존 packaging 검사 FAIL 재현**: 신규 세 파일만 `/opt/mate/tests/...`의 같은 상대 경로에 read-only mount하여 `python -m unittest tests.test_deployment.RuntimePackagingTests.test_docker_context_has_no_directory_or_glob_exceptions -v` 실행. 1 test/0.330s/exit 1이며 missing은 정확히 신규 세 경로다. 새로운 실패 원인이 추가되지 않았다.

Docker 확인 두 번은 모두 `--rm --pull never --platform linux/amd64 --network none --read-only --tmpfs /tmp:rw,nosuid,size=256m --cap-drop ALL --security-opt no-new-privileges -e AIRFLOW_HOME=/tmp/airflow`를 사용했다. 3번은 `--entrypoint python -i mate-pipelines:mat275-test-verification -`로 stdin의 inventory/discovery/hash 코드를 실행했다. 4번은 `--entrypoint python mate-pipelines:mat275-test-verification -m unittest ... -v`에 정확한 세 파일 read-only mount만 추가했다. 운영 서비스·DB·실제 자격증명에 접근하지 않았다.

### 계약별 결론과 한계

| 계약 | 판정 / 이유 |
| --- | --- |
| done_when: 같은 Airflow 실제 task에서 누락 재현 | **PASS**: 3.2.1/3.13, 동일 LocalExecutor spawn/SDK 경로의 baseline task/DAG success·PARTIAL18과 Mate0 저장 근거를 직접 대조했다. |
| done_when: 부분 성공 유지 + WARNING/PARTIAL/정확한 보류 수 | **PASS**: 실제 닫힌 파일의 WARNING/PARTIAL18과 task/DAG success·10필드 XCom 일치. FULL은 INFO/FULL0. |
| done_when / risk: 실패·재시도 오인, 중복·혼입·노출 | **PASS (관찰 범위)**: pending/차단/영구 오류/잘못된 partial은 완료 없음. 응답 유실/429는 시도별 WARNING/ERROR·willRetry 대조. 같은 호출의 이벤트 수, 병행 run별 key·파일 귀속과 private marker 비노출 확인. |
| done_when: 독립 test/review와 한계 명시 | **검토 수행 완료, 전체 완료 gate FAIL**: 저장 동작 근거는 타당하지만 기본 CI에 회귀가 연결되지 않아 R1이 남는다. |
| non_goals | **PASS**: 데이터·수집·보류·게시 정책, Backend, 운영 제어/배포/DB/권한, commit/push/PR 변경 없음. Linear는 read-only로 조회했고 In Progress 상태를 바꾸지 않았다. |
| pagination / 원문 ingestion / Backend 저장 멱등성 | **N/A**: 해당 소유 코드에 diff가 없으며 외부 수집·Backend 저장 E2E를 이번 검사로 증명하지 않는다. |
| scheduler daemon / 운영 인증 / log-serving UI / 원격 로그 저장 | **N/A**: DAG.test(use_executor=True)의 scheduling과 실제 worker/SDK/로컬 파일 저장까지 확인했다. Execution API는 실제 route/SQLite에 테스트 인증 override를 쓰고 Backend HTTP는 합성했다. 운영 인증/권한, 전체 scheduler 서비스, UI 조회, 원격 sink 검증으로 확장해 해석하지 않는다. |
| full QC / Wiki Update Check | **N/A**: 총괄 inspect 소유. 이 리뷰는 full QC나 장기 문서 갱신 필요 여부를 판정하지 않는다. |

### 전체 review gate와 총괄 인계

**전체 review gate: FAIL — 미해결 P1 R1 1개.** 현재 상태를 inspect 통과나 PR 준비 완료로 넘기지 않는다. 범위 확대 승인이 오면 총괄이 `.dockerignore`의 정확한 세 예외를 처리한 뒤 새 image의 mount 없는 5개 discovery/실행과 기존 packaging 검사를 확인하고, inspect의 `bash ops/ci/verify_image.sh` 전체 QC로 이어가야 한다. 승인이 오기 전까지 이 리뷰에서는 범위 밖 수정이나 재질문을 하지 않는다.

repository에서는 이 review 절만 추가했다. 최종 `git diff --check`와 workflow check를 통과했다. 사용자 보호 diff hash `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`와 HEAD `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6`는 유지했다. 이 보고로 workflow state 소유권을 총괄에 반환한다. launcher에 별도 release 명령은 없으므로 review 상태 파일을 삭제하거나 다른 workflow로 전환하지 않고, 이후 이 대화는 state·파일을 더 변경하지 않는다. 다른 대화에 메시지를 보내지 않았다.

## R1 packaging 후속 구현 (2026-10-19)

### 승인과 현재 범위

사용자가 신규 테스트 3파일만 검증 이미지에 포함하는 범위 확대를 명시 승인했다는 총괄의 후속 요청을 받았다. 실제 MAT-275는 재조회했고 `In Progress`다. Linear의 현재 요약은 아직 승인 대기이지만 최신 명시 승인에 따라 이 로컬 계획의 `allowed_files`에 `.dockerignore`를 추가한다. Linear 갱신은 총괄 소유이므로 이 대화는 수정하지 않는다. 위 test/review의 미승인·FAIL 기록은 당시 결과로 보존하며, 이번 후속 결과를 별도로 기록한다.

승인된 추가는 다음 세 줄뿐이다.

```text
!tests/test_airflow_pipeline_logging_runtime.py
!tests/fixtures/airflow_pipeline_logging_runtime_dag.py
!tests/fixtures/airflow_pipeline_logging_runtime_support.py
```

이번 후속 편집 경로는 `.dockerignore`와 `implementation_plan.md`다. 기존 production/test 소스와 Dockerfile/CI는 수정하지 않는다. 디렉터리 전체/glob 허용, 권한 변경, commit/push/PR, 운영 적용/VM 접근은 승인에 포함되지 않는다.

Implement launcher/refresh-rules/check로 소유권을 받고 branch `codex/MAT-275-airflow-warning-logging`, HEAD `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6`, 보호 diff SHA-256 `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`를 확인했다. 시작 시 `git diff -- components config tests`의 hash는 `63832556d4f797aca825c1bffa40cfd14d93212d24b9dc7a49ce1608bbfe55eb`다.

전체 전략과 step 상세를 구현 대화에 제시한 뒤 최신 명시 승인 및 기존 일괄 승인 근거로 `approve strategy MAT275-R1-exact-packaging`, `approve step MAT275-R1-package-regressions`, `guard edit MAT275-R1-package-regressions`를 기록했다. 한 step에서 세 예외를 추가하고 새 verification image의 mount 없는 inventory/hash·discovery 5개·기존 packaging unittest를 확인한다. 후속 self-audit은 변경된 packaging 경계와 실제 최종 diff를 근거로 기록한다. 실제 저장 로그 전체 실행과 독립 review 판정은 별도 대화에 남긴다.

### Focused packaging 결과

**PASS**: `.dockerignore`의 실제 diff는 추가 3줄/삭제 0줄이며 승인된 세 경로와 정확히 같다. 새 이미지 `mate-pipelines:mat275-r1-verification`, ID `sha256:72d5cb3a1516e6f45db42ff90c304620515aca0cbbc26926339e5ff67064d52b`를 빌드했다. build exit 0, 원본 `/private/tmp/mat275-r1-build.log`.

```bash
docker buildx build --platform linux/amd64 --network=none --load \
  --target verification --tag mate-pipelines:mat275-r1-verification . \
  > /private/tmp/mat275-r1-build.log 2>&1
```

다음 mount 없는 컨테이너에서 stdin 검사 코드를 실행했다. exit 0이며 원본은 `/private/tmp/mat275-r1-packaging.log`다.

```bash
docker run --rm --name mat275-r1-packaging --pull never --platform linux/amd64 \
  --network none --read-only --tmpfs /tmp:rw,nosuid,size=256m \
  --cap-drop ALL --security-opt no-new-privileges -e AIRFLOW_HOME=/tmp/airflow \
  -i --entrypoint /bin/bash mate-pipelines:mat275-r1-verification \
  -euc 'timeout -k 10 120 python -' > /private/tmp/mat275-r1-packaging.log 2>&1
```

stdin 검사 순서는 `/opt/mate` 아래 승인된 세 `Path.is_file()` 및 `hashlib.sha256(path.read_bytes()).hexdigest()` 원본 일치 assert → `unittest.TestLoader().discover('tests', pattern='test_airflow_pipeline_logging_runtime.py')`의 loader 오류 없음/정확히 5개 assert → `tests.test_deployment.RuntimePackagingTests.test_docker_context_has_no_directory_or_glob_exceptions`만 실제 실행이다. 이 코드와 실행 출력은 구현 대화의 도구 기록에도 보존했다. runtime suite의 `setUpClass`나 실제 worker 실행은 호출하지 않았다.

| 확인 대상 | 판정 / 근거 |
| --- | --- |
| 기본 image 파일 존재·내용 | PASS: 세 파일 모두 포함되고 아래 SHA-256이 현재 원본과 일치 |
| 신규 회귀 discovery | PASS: 5개, loader 오류 없음. 출력에 `runtime_tests_executed: false` 명시 |
| 기존 packaging unittest | PASS: 1 test / 0.246s / OK / skip 없음. exact-file allowlist·중복/디렉터리/glob/비밀 경로 금지 assertion 유지 |
| 범위 보존 | PASS: 기존 production/test diff hash와 신규 세 파일 hash 모두 시작값 그대로. Dockerfile/CI/Compose/DAG 변경 없음 |
| 보호 대상 | PASS: `.agents`와 `logs/.gitkeep`의 보호 diff hash 동일. 해당 파일 수정·복구 없음 |

원본과 image가 일치한 SHA-256:

```text
5de05d80b1034f32470cb79e18d1d813d85d69e63a1f5ff7e7b0fec0b2d8000b  tests/test_airflow_pipeline_logging_runtime.py
452dd6b9934d531206631cdb4dbfafb68eeffbf329f88018cc11d03c3c7e268d  tests/fixtures/airflow_pipeline_logging_runtime_dag.py
6db15547f0f88fda768dfdc12bcf6d64cc3a2d3107b3a26336d05538cb34f09f  tests/fixtures/airflow_pipeline_logging_runtime_support.py
```

### 후속 implementation self-audit

승인 파일 범위가 확장됐으므로 12항목 전체를 다시 대조했다. 이번 후속 구현에는 미해결 FAIL이 없다. 기존 review R1은 구현 대응과 packaging 확인을 마쳤으며, 최종 review gate 재판정은 독립 review 소유다.

| Area | 판정 | 근거 |
| --- | --- | --- |
| Approved contract | PASS | 최신 명시 승인한 exact-file 예외 3줄만 추가했다. mount 없는 새 기본 verification image에서 파일 3개와 discovery 5개를 확인했다. |
| Scope | PASS | 이번 편집은 `.dockerignore`와 계획뿐이다. 기존 tracked production/test diff hash `63832556d4f797aca825c1bffa40cfd14d93212d24b9dc7a49ce1608bbfe55eb` 및 신규 세 파일 hash가 동일하다. |
| DAG graph | PASS | production DAG/flow와 fixture 모두 변경하지 않았다. 기존 실제 graph 판정의 소스가 그대로이며 packaging 예외로 task/dependency/trigger/mapping 경로를 바꾸지 않았다. |
| Responsibilities | PASS | Dockerfile의 기존 `verification` 단계 `COPY tests/`가 세 파일을 포함한다. packaged/runtime 단계나 DAG/업무 모듈/client/Backend 책임 배분은 변경하지 않았다. |
| Data boundary | PASS | API 요청/응답/key/페이지/건수/XCom/원문 보존 소유 코드와 승인된 logging 필드가 그대로다. 새 데이터 필드나 외부 호출을 추가하지 않았다. |
| Failure and recovery | PASS | retry/idempotency/timeout/partial completion/readiness 정책 소스와 회귀 assertion을 수정하지 않았다. packaging 검사 누락의 원인인 context 제외만 제거했다. |
| Capacity and scheduling | PASS | schedule/Pool/concurrency/resource/start method 설정과 Dockerfile/Compose/CI diff 없음. 새 검사를 실제 실행할 때의 전체 QC 시간은 후속 test/inspect가 관찰할 사항이다. |
| Configuration and security | PASS | `**` 기본 차단을 유지하고 합성 테스트의 세 정확한 파일만 추가했다. packaging unittest가 glob/디렉터리/중복/금지 비밀 경로 부재를 검사했다. Docker 검증은 network none/read-only/tmpfs이고 실제 환경값·운영/VM에 접근하지 않았다. |
| Function documentation | N/A | 이번 후속 변경에는 production/test 함수 추가나 의미 변경이 없다. 기존 함수 주석의 앞선 판정을 바꾸는 소스 diff도 없다. |
| Maintainability | PASS | 기존 파일별 allowlist 패턴을 따른 최소 3줄 추가다. Dockerfile/CI 우회나 runtime에 테스트를 복사하는 새 경로가 없다. |
| Validation integrity | PASS | source mount 없이 새 image 내부 파일과 원본 hash를 대조했고 실제 기존 packaging unittest 1개가 통과했다. discovery 5개를 실행 5개로 보고하지 않았다. 테스트 코드·expectation을 완화하지 않았다. |
| Residual risk | PASS | 새 기본 image에서 저장 로그 회귀 5개의 실제 실행과 독립 review 재판정은 후속 전용 대화에 남긴다. full QC/Wiki 판정은 총괄 inspect 소유이고 이번에 수행하지 않았다. |

`pipeline-conventions-check`도 같은 근거로 PASS다. 데이터·재시도·운영 책임에는 변경이 없고, 이번 변경이 영향을 준 검증 파일 전달 경계를 실제 image에서 확인했다. 계획 대비 동작/파일 범위 확대는 없었다.

후속 step은 `complete step MAT275-R1-package-regressions`로 편집 승인을 만료한 뒤 총괄/test/review에 workflow state 소유권을 반환한다. launcher의 별도 release 명령은 없으므로 상태 파일을 삭제하거나 다른 workflow로 전환하지 않는다. 이 대화는 후속 대화에 메시지를 보내거나 Linear를 수정하지 않고 대기한다. commit/push/PR·운영 적용·VM 접근은 수행하지 않았다.

## R1 / M6 독립 test 후속 (2026-10-19)

기존 test 대화가 다시 `workflow test`, `refresh-rules`, `check`를 실행하고 실제 MAT-275·현재 plan·diff를 재조회했다. Linear도 이제 신규 3파일의 검증 이미지 포함과 운영 이미지 제외 범위 승인을 명시한다. `.dockerignore` diff는 정확한 3줄 추가뿐이다. production/test tracked diff hash `63832556d4f797aca825c1bffa40cfd14d93212d24b9dc7a49ce1608bbfe55eb`, production/fixture 파일 hash, 보호 hash와 HEAD가 앞선 증거와 모두 같다.

사용자의 최신 후속 실행 승인 및 기존 일괄 승인에 근거해 `approve matrix MAT275-R1-packaged-runtime`, `guard edit MAT275-R1-packaged-runtime`를 기록했다. 기존 스킬과 workflow의 승인·실패 분류 기준을 계속 적용한다. 이번 독립 test는 계획과 임시 실행 증거만 작성하며 제품·fixture·패키징 파일은 편집하지 않는다.

| 후속 matrix | 실패 반례 | 관측 / 실행 |
| --- | --- | --- |
| R1-A / M6 | 파일 누락, 다른 파일 내용, discovery 0 또는 import 오류, allowlist 불일치 | current-tree 새 verification build; mount 없이 세 파일 존재·원본 SHA-256·5-test discovery 및 기존 packaging unittest |
| R1-B / M1–M5 | 파일 포함만 통과하고 실제 child 저장 경로가 깨짐 | 같은 새 verification image에서 mount 없이 기존 5개 저장 검사/9 DAG runs 실행; 기존 모든 severity·XCom·중복·혼입·노출 assertion 유지 |
| R1-C / M6 | 검증 파일이 최종 runtime에도 포함됨 | 별도 current-tree runtime build; `/opt/mate/tests` 및 fixture 이름과 개발 파일 부재, production 파일 hash 일치 |

변경 전 같은 LocalExecutor 경로의 Mate0 재현, 이전 40개 focused 회귀, 독립 리뷰의 상세 저장 검산은 소스 동일성을 확인했으므로 재사용한다. 새 no-mount 실행을 이전 mount 실행으로 대신하지 않는다. 전체 `bash ops/ci/verify_image.sh`는 후속 총괄 inspect 소유로 남긴다.

### 독립 build / 이미지 포함·제외 확인

다음 current-tree build 두 개가 exit 0으로 완료됐다. 구현 대화가 만든 tag를 재사용하지 않고 이번 test의 새 tag를 사용했다.

```bash
docker buildx build --platform linux/amd64 --network=none --load \
  --target verification --tag mate-pipelines:mat275-r1-test-verification . \
  > /private/tmp/mat275-r1-test-verification-build.log 2>&1
docker buildx build --platform linux/amd64 --network=none --load \
  --target runtime --tag mate-pipelines:mat275-r1-test-runtime . \
  > /private/tmp/mat275-r1-test-runtime-build.log 2>&1
```

| Image | 정확한 ID |
| --- | --- |
| verification | `sha256:0b5c3ec5eb99ba170934def7f1a55e64dfa2bff988d9c11654baa7b4e18102b3` |
| runtime | `sha256:27c4038e12d46eb64efce6dadf268594e2817452d8def4b3be6dcb7ff2f474f4` |

verification inventory 검사는 아래 명령으로 수행했다. stdin 코드는 `/private/tmp/mat275-r1-test-inventory.py`이며 파일 존재/현재 원본 hash 5개(새 test 3개 + production logger/config)/discovery 정확히 5개와 loader 오류 없음 assertion 뒤 기존 packaging 검사 1개만 실행한다. **exit 0, packaging 1 test/0.082초/OK/skip 없음**. 원본은 `/private/tmp/mat275-r1-test-inventory.log`다. discovery 5개를 실제 runtime 실행 5개로 혼동하지 않도록 출력에도 구분했다.

```bash
docker run --rm --name mat275-r1-test-inventory --pull never --platform linux/amd64 \
  --network none --read-only --tmpfs /tmp:rw,nosuid,size=256m \
  --cap-drop ALL --security-opt no-new-privileges -e AIRFLOW_HOME=/tmp/airflow \
  -i --entrypoint python mate-pipelines:mat275-r1-test-verification - \
  < /private/tmp/mat275-r1-test-inventory.py > /private/tmp/mat275-r1-test-inventory.log 2>&1
```

별도 runtime inventory도 아래 명령으로 **exit 0/PASS**다. `/opt/mate/tests`와 `.github/.git/.env/.env.example/docker-compose.yaml/README.md`가 없고, `/opt/mate` 전체에서 신규 세 fixture/test 파일 이름이 발견되지 않았다. uid=50000이며 production logger/config hash는 원본 및 verification image와 같다. 검증 파일이 runtime으로 들어가는 새 경로는 발견하지 못했다.

```bash
docker run --rm --name mat275-r1-test-runtime-inventory --pull never --platform linux/amd64 \
  --network none --read-only --cap-drop ALL --security-opt no-new-privileges \
  -i --entrypoint python mate-pipelines:mat275-r1-test-runtime - \
  < /private/tmp/mat275-r1-test-runtime-inventory.py > /private/tmp/mat275-r1-test-runtime-inventory.log 2>&1
```

실제 저장 회귀는 `bash /private/tmp/mat275-r1-test-nomount.sh`로 실행한다. 이 파일은 위 verification image에 `--mount`나 `-v`를 전달하지 않고, 이전과 같은 격리 옵션 및 `python -m unittest discover -s tests -p test_airflow_pipeline_logging_runtime.py -v`를 사용한다. 컨테이너 종료 전에 합성 SQLite/닫힌 로그/관찰값을 archive로 보존한다. 실행 중 Docker inspect 원본 `/private/tmp/mat275-r1-test-container-inspect.json`은 image ID 일치, `mounts=[]`, `binds=null`, `network=none`, readOnlyRoot=true, `/tmp` tmpfs, capDrop=ALL, no-new-privileges를 확인했다.

### No-mount 실행 결과와 M6 재판정

**PASS — exit 0, 5 tests / 449.822초 / OK / skip 없음.** image 안에 포함된 기존 회귀 코드만으로 9개 실제 DAG run을 실행했다. 중간 재시작·timeout 축소·테스트 또는 제품 코드 변경 없이 원래 1,800초 제한 안에서 완료했다.

정확한 실행 명령은 `bash /private/tmp/mat275-r1-test-nomount.sh`이며, 파일의 Docker 실행부는 다음과 같다. 뒤이어 스크립트가 출력 archive를 추출하고 unittest의 원래 종료 코드를 반환한다.

```bash
docker run --rm --name mat275-r1-test-nomount --pull never --platform linux/amd64 \
  --network none --read-only --tmpfs /tmp:rw,nosuid,size=1g \
  --cap-drop ALL --security-opt no-new-privileges \
  -e AIRFLOW_HOME=/tmp/airflow \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow/airflow.db \
  -e MATE_RUNTIME_IMAGE_QC=1 \
  --entrypoint /bin/bash mate-pipelines:mat275-r1-test-verification -c \
  'python -m unittest discover -s tests -p test_airflow_pipeline_logging_runtime.py -v; result=$?; printf "\nMAT275_ARCHIVE_BEGIN\n"; tar -czf - /tmp/mat275-stored-* 2>/dev/null | base64; printf "MAT275_ARCHIVE_END\n"; exit "$result"' \
  > /private/tmp/mat275-r1-test-nomount.log 2>&1
```

새 evidence 루트는 `/private/tmp/mat275-r1-test-evidence/tmp/mat275-stored-07orjr1r`다. `results.json`과 `airflow/logs/**`의 실제 파일 사본 17개 내용이 일치함을 별도로 대조했다. 모든 `calls/**`의 child 관찰 17개도 worker PID/child PPID 및 dag/run identity가 일치했다. 저장 Mate 이벤트 24개, terminal 완료 7개, 병행 run 실제 task 구간 교집합 최대 13.005초다. pending은 이번 실행에서 한 번 호출 후 timeout됐고 readiness 이벤트도 한 개다. 이전 실행의 pending 두 번 호출/이벤트 두 개와 횟수는 다르지만, 호출 대비 이벤트 수·완료 부재 assertion을 그대로 충족했다.

| 후속 matrix / 기존 risk | 최종 판정 | 새 실행 근거 |
| --- | --- | --- |
| R1-A / M6 파일 포함·discovery·packaging | **PASS** | 새 verification image의 세 파일/원본 hash 일치, 5개 discovery/loader 오류 없음, 기존 packaging 1개 PASS. 파일 마운트 없는 inventory 확인. |
| R1-B / M1 completion | **PASS** | 성공 DAG 3개에서 PARTIAL/FULL task success·10필드 XCom 유지. PARTIAL은 저장 WARNING/PARTIAL/deferred18, FULL은 INFO/FULL/0. 각 terminal 호출당 한 개. |
| R1-B / M2 false completion | **PASS** | pending, BLOCKED, 401 영구 오류, 잘못된 PARTIAL의 task/DAG failed 및 terminal event/return XCom 없음. |
| R1-B / M3 retries | **PASS** | 응답 유실은 attempt1 WARNING/willRetry=true/1/2, attempt2에만 PARTIAL18 완료·success. 429 소진은 WARNING/true/1/2 → ERROR/false/2/2, 완료 없음. 고정 revision 요청 assertion 유지. |
| R1-B / M4 isolation/duplicates | **PASS** | 실제 spawn worker/SDK child, 서로 다른 업무 key의 병행 run, 실제 실행 구간 교집합, 호출 대비 이벤트 수 및 필드 중복 부재 assertion 통과. |
| R1-B / M5 safety | **PASS** | 전체 저장 파일의 합성 raw/auth/free-text/예외 marker 비노출, CR/LF escape, 0/False 보존 assertion 통과. |
| R1-C / M6 runtime 제외 | **PASS** | 별도 runtime image에서 프로젝트 tests·신규 세 파일·개발 파일 부재, uid 50000 및 production hash 일치. |
| 기존 baseline·40개 focused 회귀 | **PASS 근거 재사용** | production/test 파일 hash와 tracked diff hash 동일. 기존 동일 worker baseline의 Mate0 재현 및 40개 PASS를 이번에 재실행했다고 주장하지 않는다. |
| full QC·review gate 재판정 | **N/A** | 후속 독립 review/총괄 inspect 소유. 이 test는 전체 full QC 또는 이전 review gate를 대신 승인하지 않는다. |

**Test의 R1/M6 최종 판정은 PASS다.** 이전 test/review의 FAIL은 당시 image 누락을 기록한 역사이며, 이번 새 image의 no-mount 실행으로 그 검증 통합 공백이 해소됨을 확인했다. 새로운 P0/P1 finding은 발견하지 않았다. 합성 Backend HTTP 및 테스트 인증 override, `DAG.test(use_executor=True)` scheduling, 로컬 파일 저장까지라는 기존 관측 경계는 그대로다. 운영 Backend·인증·scheduler daemon·로그 UI/원격 sink E2E로 확대해 해석하지 않는다.

### 후속 test 인계

새 결과 원본은 `/private/tmp/mat275-r1-test-nomount.log`, 전체 묶음은 `/private/tmp/mat275-r1-test-evidence/evidence.tar.gz`다. 대표 실제 저장 파일은 evidence 루트 아래 `airflow/logs/dag_id=mat275_logging_success/run_id=manual__2026-10-19T11:56:50.736971+00:00/task_id=partial/attempt=1.log`다. build·inventory·격리 옵션 원본은 위 경로에 보존했다. 새 image와 증거를 후속 review에 남기며 이번 컨테이너는 모두 `--rm`으로 정리됐다.

이 후속 대화는 repository에서 이 계획만 갱신했다. `.dockerignore`의 승인된 3줄, 기존 production/test 소스와 fixture hash, 보호 diff hash `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`, HEAD `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6`를 유지했다. 최종 `git diff --check`와 workflow check를 통과했다. 운영/VM/실제 수집 접근, 타 작업 process 종료, Linear 수정, commit/push/PR은 수행하지 않았다.

이 결과로 workflow state 소유권을 총괄에 반환한다. 후속은 독립 review의 R1 재판정 및 총괄 inspect의 `bash ops/ci/verify_image.sh`다. 별도 release 명령이 없으므로 현재 state 파일을 지우거나 다른 workflow로 바꾸지 않고, 이 대화는 이후 state·파일을 수정하지 않고 대기한다.

## R1 독립 review 후속 (2026-10-19)

review 전용 대화가 launcher/refresh/check로 소유권을 다시 받고 실제 MAT-275, 승인된 계획, `.dockerignore` diff와 새 실행 증거를 직접 읽었다. Linear의 allowed_files도 신규 테스트 세 파일의 검증 이미지 포함과 운영 이미지 제외를 승인한다. 기존 `pipeline-conventions-check`, `pipeline-test-planner`, `diagnose` 기준을 유지했다. 후속 전략은 제품·fixture 동일성을 확인해 이전 상세 리뷰를 재사용하고, R1의 파일 포함·자동 discovery·실제 저장 검증·runtime 제외만 독립 재판정하는 것이다. 기존 일괄 승인과 이번 후속 요청에 근거해 `approve review-fixes MAT275-R1-review-verdict`, `guard edit MAT275-R1-review-verdict`를 기록했다. repository 편집은 이 계획의 리뷰 기록뿐이다.

### 현재 finding 처리표와 gate

| Finding | 후속 diff / 직접 검증 | 최종 처리 |
| --- | --- | --- |
| R1 / P1: 신규 저장 로그 회귀가 기본 verification image에서 제외됨 | `.dockerignore:206-208`에 승인한 정확한 세 파일 예외만 추가됐다(+3/-0). 디렉터리/glob 예외나 Dockerfile·CI 변경은 없다. 새 image 내부 세 파일 hash 일치, mount 없는 discovery 5개/loader 오류 없음, 기존 packaging 검사 PASS를 리뷰에서 직접 재확인했다. test의 새 no-mount 5개 실행과 실제 닫힌 파일도 별도로 대조했다. | **반영 완료 / 해결 / CLOSED**. 앞선 미해결 판정을 이 판정으로 대체한다. |
| 추가 finding | 제품 두 파일·테스트 세 파일 hash와 tracked production/test diff hash가 이전 리뷰와 동일하며 후속 변경은 승인된 packaging 세 줄뿐이다. 새 증거에서 추가 계약 위반을 발견하지 못했다. | 추가 P0/P1 없음. 미해결 P0/P1 **0개**이며 추가 P2/P3도 없다. |

**현재 전체 review gate: PASS.** R1의 원인과 도달 경로가 제거됐고 승인된 수정에 대한 독립 test/review가 완료됐다. 총괄 inspect로 인계할 수 있다. 이 판정은 전체 QC·실제 CI run·PR 준비·운영 적용의 통과를 의미하지 않는다.

### 직접 재검증한 근거

- **변경·이미지 동일성**: current tracked `components/config/tests` diff SHA-256은 `63832556d4f797aca825c1bffa40cfd14d93212d24b9dc7a49ce1608bbfe55eb`이며 기존 기록과 같다. production config/logger 및 신규 세 파일 hash도 이전 리뷰와 모두 같다. `docker image inspect`로 verification `sha256:0b5c3ec5eb99ba170934def7f1a55e64dfa2bff988d9c11654baa7b4e18102b3`, runtime `sha256:27c4038e12d46eb64efce6dadf268594e2817452d8def4b3be6dcb7ff2f474f4`를 직접 확인했다.
- **verification 포함·packaging 재실행 PASS**: 검토한 `/private/tmp/mat275-r1-test-inventory.py`를 같은 verification image의 stdin으로 실행했다. source mount 없이 현재 파일 hash 5개(제품 2/테스트 3)가 일치하고 신규 discovery는 정확히 5개였다. 기존 `RuntimePackagingTests.test_docker_context_has_no_directory_or_glob_exceptions`를 실제 재실행해 **1 test/0.337s/OK/skip0/exit0**를 확인했다. 검사 기준을 바꾸지 않았다.
- **자동 실행 연결 PASS**: `.github/workflows/ci.yml:3-6,53-54`는 PR/main push에서 기존 verify job과 `ops/ci/verify_image.sh`를 실행하고, 해당 script `:5-18`은 verification build 후 `unittest discover -s tests -p "test_*.py"`를 실행한다. 신규 파일명은 이 pattern에 해당하며 `setUpClass`의 worker 실행에 skip/별도 opt-in gate가 없다. 기존 `Dockerfile:28-30`의 COPY가 이제 파일을 포함한다. 설정상 자동 실행 연결을 확인했으며 실제 full CI 결과는 아직 주장하지 않는다.
- **runtime 제외 재실행 PASS**: 검토한 `/private/tmp/mat275-r1-test-runtime-inventory.py`를 같은 runtime image의 stdin으로 실행했다. uid=50000, `/opt/mate/tests`와 개발 파일 부재, `/opt/mate` 전체에서 신규 세 파일 이름 부재, 제품 hash 일치가 **exit0**였다. Dockerfile의 최종 `FROM packaged AS runtime`은 verification의 test COPY layer를 상속하지 않는다.
- **새 저장 증거 독립 검산 PASS**: test 원본의 **5 tests/449.822s/OK/skip0**와 실행 스크립트를 읽었다. source log 안의 archive bytes와 `evidence.tar.gz`가 같고, archive의 결과 JSON 1개와 실제 로그 17개가 추출된 파일과 정확히 같음을 확인했다. 실행 중 inspect 원본은 같은 verification ID, `mounts=[]`, `binds=null`, network none/read-only/tmpfs 조건이다. 기존 별도 checker에 evidence 경로 인자만 추가하여 아래 명령을 실행했다. 테스트 assertion/event 함수를 import하거나 logger를 대체하지 않았다.

```bash
python3 -B /private/tmp/mat275-review-evidence.py \
  /private/tmp/mat275-r1-test-evidence/tmp/mat275-stored-07orjr1r
```

checker 결과는 `review_evidence=PASS, runs=9, closed_files=17, events=24, terminal_events=7, concurrent_overlap_seconds=13.005, baseline_mate_events=0`이다. 새 실행에서 pending은 실제 호출 1회/readiness 이벤트 1개이며 완료 이벤트가 없다. 이전 pending 호출 2회와 이벤트 수 차이가 생겼지만 호출 대비 이벤트 수와 실패 결과는 동일 계약을 만족한다. PARTIAL18/FULL0, task/DAG 상태·XCom, 재시도 attempt·WARNING/ERROR·willRetry, run별 업무 key와 파일 귀속, CR/LF·0/False, private marker 비노출을 새 원본에서 확인했다. 변경 전 baseline Mate0은 소스 동일성을 확인해 이전 근거를 재사용한 것이며 baseline이나 449.822초 runtime suite를 이번 리뷰에서 다시 실행하지 않았다.

리뷰의 두 Docker inventory 실행도 모두 `--rm --pull never --platform linux/amd64 --network none --read-only --cap-drop ALL --security-opt no-new-privileges -i --entrypoint python <위 image tag> -`에 위 script를 stdin으로 전달했다. verification에는 `--tmpfs /tmp:rw,nosuid,size=256m -e AIRFLOW_HOME=/tmp/airflow`를 추가했다. mount는 두 실행 모두 없다. 명령 상세는 앞 test 절과 같으며 새 긴 worker suite나 full QC를 반복하지 않았다.

### 관점별 후속 결론과 남은 한계

| 관점 / 계약 | 후속 판정 |
| --- | --- |
| Python / Airflow | **PASS 유지**. 제품·fixture 소스가 동일하므로 기존 전체 모듈/SDK/graph 검토를 재사용한다. packaged fixture의 실제 worker/저장 결과도 새 원본에서 일치했다. |
| Orchestration / 인프라 / 책임 | **PASS**. 이번에는 빌드 context의 정확한 세 파일 포함만 바뀌었다. DAG/Pool/retry/timeout/배포/CI 설정의 변경이 없으며 runtime 테스트 제외를 직접 재확인했다. |
| 데이터 / 보안 / 복구 | **PASS 유지**. 데이터·보류·게시·수집 정책과 허용 로그 필드·원문/Backend 책임이 같다. 기본 `**` 차단 유지와 파일별 예외만 허용하는 기존 packaging assertion도 통과했다. |
| 검증 무결성 / R1·M6 | **PASS로 갱신**. 기본 image의 실제 파일·내용·discovery·no-mount 실행과 원본 파일을 확인했다. 과거 mount 통과를 새 no-mount 실행으로 대신하지 않았으며 기대값·timeout·skip을 완화하지 않았다. |
| Linear done_when / risk_checks | 승인한 합성 경계에서 기존 로그 누락 재현, 부분 성공·정확한 경고/보류 수, 실패·재시도·중복/혼입/노출 검증과 독립 리뷰 **PASS**. R1의 검증 통합 공백도 해소됐다. |
| non_goals | **PASS**. 제품/권한/배포/수집 정책/CI 수정, 운영·VM 접근, commit/push/PR, Linear 쓰기와 타 대화 메시지 전송 없음. |
| 전체 QC / 운영 E2E | **미수행 / 인계**. 총괄 inspect의 full unittest/DAG QC와 전체 suite 상호작용·실행 시간 확인이 남아 있다. 실제 Backend 저장/운영 인증/전체 scheduler daemon/로그 UI·원격 sink는 이번 증거의 범위 밖이다. |

후속 리뷰를 마치고 workflow state 소유권을 총괄에 반환한다. 보호 diff SHA-256 `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`와 HEAD `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6`를 유지한다. 총괄은 inspect launcher와 `bash ops/ci/verify_image.sh` 전체 QC를 이어가며 장기 문서 여부도 inspect에서 판정한다. 이 대화는 review state를 삭제하거나 다른 workflow로 전환하지 않고 추가 변경 없이 대기한다.

## Inspect 문서 계약 누락 보완 (2026-10-19)

총괄의 재개 요청과 기존 승인 범위에 따라 계획 파일만 보완한다. Inspect 원본 `/private/tmp/mat275-inspect-boundary-tests-final.log`는 37개 중 `WorkflowContractTests.test_deploy_has_only_fixed_command_no_checkout_or_docker`만 실패했다. 순위 가설 (1) 계획 교체 중 기존 배포 경계 설명 누락은 `ops/tests/test_ci_contract.py:209-210`, 현재 CI/배포 문서와 대조해 확인했다. (2) CI 설정 변경은 관련 diff 없음으로 배제했고, (3) 환경 문제는 총괄이 준비한 Python 3.11/PyYAML 6.0.3 환경에서 다른 36개가 통과한 근거와 대조했다. 로그 전체 대신 실패명·요약만 읽었다.

Implement launcher/refresh/check 후 `MAT275-preserve-deploy-contract` strategy와 `MAT275-plan-deploy-boundary` step 승인/guard를 기록했다. 위 “기존 배포 경계 유지” 절에 실제 digest 전달·고정 도구·책임·운영 작업 제외 계약을 복원했다. 이번 변경에는 제품/test/CI/배포 도구 수정이 없으며, 총괄이 실행 중인 고정 이미지의 제품 QC를 조회·중단·재시작하지 않는다.

재검증은 총괄이 고정 requirements-ci 해시로 준비한 임시 환경을 그대로 사용했다. 새 의존성 설치나 image build 없이 다음 두 명령을 순서대로 실행했다.

```bash
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat275-ci-deps.sYaBT7/bin/python \
  -m unittest ops.tests.test_ci_contract.WorkflowContractTests.test_deploy_has_only_fixed_command_no_checkout_or_docker -v \
  > /private/tmp/mat275-plan-deploy-focused.log 2>&1
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat275-ci-deps.sYaBT7/bin/python \
  -m unittest discover -s ops/tests -p 'test_*.py' -v \
  > /private/tmp/mat275-plan-deploy-ops37.log 2>&1
```

- **PASS**: focused 1 test / 0.001s / OK / exit 0, ops 전체 37 tests / 85.540s / OK / exit 0. skip 없음. 결과 출력은 검사명과 요약만 사용했다.
- ops 검사는 테스트 소유 임시 fixture 및 fake sudo/Docker를 사용한다. 실제 배포·게시·VM 접근이나 총괄의 기존 QC process 제어는 하지 않았다.
- 계획 밖 tracked diff의 SHA-256은 시작과 종료 모두 `8c66238614d4d81214abec27cde0f51d5f3d43d86d2a21a8ab4e3c282f774496`다. 사용자 보호 diff는 `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`, HEAD는 `7f1b30aec4f8abfbe731a9e40869a1d5407ca2b6` 그대로다. 신규 회귀 3파일의 원본 hash도 앞선 기록과 동일하다.

Self-audit은 문서만 수정했으므로 기존 12항목 판정에서 영향받은 항목을 갱신한다.

| 영향 항목 | 판정 / 근거 |
| --- | --- |
| Approved contract / Responsibilities / Configuration and security | PASS: 실제 CI의 publisher→digest→고정 deploy 도구 경계와 인프라 책임을 설명했고, 이번 작업의 운영·권한 변경 제외를 명시했다. 실행 설정을 바꾸거나 배포 권한을 추가하지 않았다. |
| Scope | PASS: 이번 후속 편집은 계획뿐이며 계획 밖 diff/fixture hash가 동일하다. 제품·테스트·CI·배포 도구·배포 문서 수정 없음. |
| Validation integrity | PASS: 기존 실패 assertion을 유지한 focused 1개와 ops 37개 모두 실제 실행해 통과했다. 소스 수정이나 환경 재설치로 검사를 우회하지 않았다. |
| Residual risk | PASS: 이 결과는 문서/CI 경계 검사 통과다. 진행 중인 제품 full QC 결과나 실제 CI·배포·운영 검증 완료를 주장하지 않는다. |
| Function documentation | N/A: production/test 함수 추가 또는 의미 변경이 없다. |

나머지 DAG graph, Data boundary, Failure and recovery, Capacity and scheduling, Maintainability의 기존 PASS 근거는 코드와 실행 설정이 같아 유지한다. 미해결 implementation self-audit FAIL은 없고 해당 문서 계약 누락은 해소했다. 최종 `git diff --check`와 workflow check를 확인하고 `complete step MAT275-plan-deploy-boundary`로 편집 승인을 만료한 뒤 공유 workflow state 소유권을 총괄에 반환한다. 다른 workflow 시작·타 대화 메시지·Linear 수정·repository commit/push/PR·운영 적용은 수행하지 않는다.

### 문서 계약 보완 독립 test (2026-10-19)

test launcher/refresh/check 및 실제 MAT-275(In Progress) 재조회 후, 최신 후속 승인에 근거해 `approve matrix MAT275-plan-deploy-contract-test`와 `guard edit MAT275-plan-deploy-contract-test`를 기록했다. Matrix는 설명과 실제 CI의 일치, 기존 실패 검사 재실행, 계획 밖 변경 부재로 한정했다.

- **PASS — 설명 대조**: 계획의 “기존 배포 경계 유지”를 `.github/workflows/ci.yml:93-95,155-186` 및 `docs/deployment.md:90-110`과 직접 대조했다. verify→publish→digest 참조→조건부 deploy, 단일 고정 도구 `/usr/local/sbin/mate-deploy-pipelines`, deploy job의 checkout/build/Docker 직접 접근 부재와 일치한다. 계획은 이번 MAT-275에서 해당 도구 실행·VM/운영·권한 변경을 승인하지 않는다고 명시한다.
- **PASS — 기존 실패 검사**: 아래 지정 임시환경에서 assertion을 바꾸지 않고 **1 test / 0.001s / OK / exit 0 / skip 없음**을 확인했다. 이 검사는 YAML/문서의 계약을 읽으며 실제 배포 명령은 실행하지 않는다.

```bash
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat275-ci-deps.sYaBT7/bin/python \
  -m unittest ops.tests.test_ci_contract.WorkflowContractTests.test_deploy_has_only_fixed_command_no_checkout_or_docker -v \
  > /private/tmp/mat275-plan-deploy-independent-test.log 2>&1
```

- **PASS — 범위 보존**: 계획 밖 tracked diff hash `8c66238614d4d81214abec27cde0f51d5f3d43d86d2a21a8ab4e3c282f774496`, 보호 diff hash `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`, 신규 runtime 회귀 세 파일 hash와 HEAD가 기존 기록과 동일하다. `.github/ops/docs` diff도 없다. 이 후속 test는 이 기록 외 repository 파일을 편집하지 않았다.
- 구현 원본 `/private/tmp/mat275-plan-deploy-ops37.log`의 **37 tests / 85.540s / OK**는 직접 읽고 재사용했다. 새 의존성 설치·image build·37개 재실행·장시간 Airflow 검사는 하지 않았다. 새로운 finding은 없다.

문서 계약 보완에 대한 독립 test 판정은 **PASS**다. 총괄이 진행 중이라고 전달한 immutable image full QC는 이 대화에서 조회·중단·재시작하지 않았으며 완료로 판정하지 않는다. full QC 및 `bash ops/ci/verify_image.sh` 결과 판정은 총괄 Inspect 소유다. 최종 diff/check 확인 후 workflow state 소유권을 총괄에 반환하며 이후 state·파일을 수정하지 않고 대기한다. commit/push/PR·VM/운영 접근·Linear 수정·타 대화 메시지 전송은 수행하지 않았다.

### 문서 계약 보완 독립 review (2026-10-19)

Review launcher/refresh/check와 실제 MAT-275 재조회 후, 최신 후속 요청 및 기존 일괄 승인으로 `approve review-fixes MAT275-plan-deploy-review`, `guard edit MAT275-plan-deploy-review`를 기록했다. 이번 리뷰는 계획의 “기존 배포 경계 유지” 설명과 실제 CI/배포 문서/검사 기준의 일치만 판단한다.

- **계약·책임 PASS**: `implementation_plan.md:110-116`을 `.github/workflows/ci.yml:93-104,156-186` 및 `docs/deployment.md`의 GitHub Actions 전달 계약과 직접 대조했다. verify 의존 publish가 반환한 digest, 고정 image reference 형식, main/명시적 deploy 활성화 조건, 단일 고정 도구로 한 인자 전달, deploy job의 checkout/build/Docker 직접 접근 부재와 인프라 책임이 실제 코드에 부합한다.
- **검증 무결성 PASS**: `ops/tests/test_ci_contract.py:200-210`의 문서 assertion은 고정 경로 문자열 존재만 확인하므로 그 통과만으로 설명의 정확성을 판정하지 않았다. 복원된 세 문단은 위 실제 전달 순서·조건·책임까지 설명하고 있어 단순 문자열 우회가 아니다. 동일 임시 Python 환경에서 기존 focused 검사를 변경 없이 재실행해 **1 test/0.001s/OK/exit0/skip0**를 확인했다. 독립 test 원본과 구현의 ops **37 tests/85.540s/OK** 원본도 읽고 재사용했다.
- **보안·범위 PASS**: 계획은 배포 도구 실행·권한 변경·운영/VM 접근·DAG unpause·실제 수집 제어를 이번 승인에서 명시적으로 제외한다. 해당 명령은 기존 계약의 설명이며 새로운 실행 지시가 아니다. 계획 밖 tracked diff hash `8c66238614d4d81214abec27cde0f51d5f3d43d86d2a21a8ab4e3c282f774496`, 제품/test diff 및 신규 세 fixture hash, 사용자 보호 diff hash `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`가 기존과 같다. `.github/ops/docs` 변경은 없다. Python/Airflow·데이터/복구의 기존 리뷰 근거도 소스 동일성으로 유지한다.

**문서 보완 리뷰 완료 / 기존 review gate PASS 유지 / 추가 finding 및 미해결 P0/P1 없음.** 이 기록 외 repository 변경은 하지 않았다. 장시간 Airflow 검사·37개 재실행·image build는 하지 않았고 총괄이 진행 중인 고정 image full QC도 조회·중단·재시작하지 않았다. full QC 성공 여부는 아직 판정하지 않으며 총괄 Inspect 소유로 남긴다. workflow state 소유권을 총괄에 반환하고 추가 변경 없이 대기한다. commit/push/PR·운영 실행·Linear 쓰기·타 대화 메시지 전송은 하지 않았다.

## Inspect quiet 문서 계약 보완 (2026-10-19)

총괄 full QC 원본 `/private/tmp/mat275-inspect-full-qc.log`는 **765 tests / 1992.999s / FAIL 1**이다. 실패는 `Mat87RuntimeConfigTests.test_documented_compose_validation_is_quiet`의 plan subcase 하나이며, 이 결과를 전체 PASS로 바꾸어 기록하지 않는다. 같은 계획 교체 원인의 반복이므로 수정 전 `rg -n -C 5 'implementation_plan' tests ops/tests`로 모든 직접 참조를 대조했다. 결과는 아래 세 곳뿐이었다.

| plan 계약 위치 | 이번 확인 |
| --- | --- |
| `tests/test_mat87_runtime_config.py:41-52` | README/runbook의 quiet 검증 명령을 계획에도 복원하고, 설정값 출력 방지와 실제 `.env` 읽기/명령 실행 제외를 설명했다. CI의 `/dev/null` 합성 설정 경계도 실제 YAML과 일치한다. |
| `ops/tests/test_ci_contract.py:200-210` | 직전 복원한 고정 배포 도구·digest 전달 설명을 유지하고 기존 검사 1개를 다시 통과했다. |
| `tests/test_deployment.py:138-148` | plan이 exact-file allowlist에 있어야 하는 계약이다. `.dockerignore:7`의 `!implementation_plan.md`와 기존 전체 QC의 해당 검사 PASS 근거를 유지한다. 목록·파일 집합이 바뀌지 않아 이 검사는 반복하지 않았다. |

가설 (1) 기존 안전한 검사 설명 누락은 위 실패와 README/runbook/최신 plan 대조로 확인했다. (2) Compose/CI 설정 변경은 관련 diff 없음, (3) 환경·image 차이는 최신 plan에도 해당 설명이 없었다는 사실로 배제했다. 실제 MAT-275와 approved/ready 계획을 재확인하고 implement launcher/refresh/check를 거쳤다. 기존 승인된 계획 보완 범위와 후속 지시에 따라 `MAT275-plan-document-contracts` strategy, `MAT275-plan-compose-quiet` step 승인과 guard를 기록했다. 편집은 계획의 “기존 Compose 검증 경계 유지” 절과 이 근거 기록뿐이다.

후속 요청에서 지정한 임시 환경으로 다음 검사만 실행했다. 실제 `.env`를 읽거나 Compose/운영 명령을 실행하지 않았고 전체 QC·ops 37개·image build도 재실행하지 않았다.

```bash
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat275-ci-deps.sYaBT7/bin/python \
  -m unittest tests.test_mat87_runtime_config \
  ops.tests.test_ci_contract.WorkflowContractTests.test_deploy_has_only_fixed_command_no_checkout_or_docker -v \
  > /private/tmp/mat275-plan-compose-focused.log 2>&1
```

**PASS — 4 tests / 0.039s / OK / exit 0 / skip 없음.** `test_mat87_runtime_config` 3개와 고정 배포 문서 1개가 통과했다. 모든 plan 문서 assertion을 대조했으며 현재 누락은 없다. 이전 전체 실행의 나머지 **764개 통과 근거는 미변경 소스의 근거로 보존**한다. 이번 4개 재검증을 전체 765개 재실행 또는 full QC 자체의 PASS로 보고하지 않는다. 후속 runtime image 확인과 최종 Inspect 판정은 총괄 소유다.

후속 self-audit은 문서 변경의 영향만 갱신한다.

| 영향 항목 | 판정 / 근거 |
| --- | --- |
| Approved contract / Configuration and security | PASS: 기존 quiet 검증의 목적과 CI 합성 입력 경계를 정확히 설명했고 실제 환경값·운영 실행 권한을 추가하지 않았다. |
| Scope / Responsibilities | PASS: 계획만 수정했다. 제품·테스트·Compose·`.dockerignore`·CI·README·runbook은 그대로이고 실행/Inspect 책임도 이동하지 않았다. |
| Validation integrity | PASS: 세 plan 참조를 수정 전에 모두 확인했고, 기존 assertion을 유지한 지정 검사 4개가 통과했다. full QC 원본 실패와 미변경 764개 근거, 이번 좁은 재검증을 구분했다. |
| Residual risk | PASS: 총괄의 후속 runtime image 검사와 Inspect 판정은 이 결과가 대신하지 않는다. 운영/VM/실제 수집 검증도 미수행이다. |
| Function documentation | N/A: 함수 추가·의미 변경이 없다. |

기존 DAG graph, Data boundary, Failure and recovery, Capacity and scheduling, Maintainability의 PASS 근거는 변경 없는 코드/설정으로 유지한다. 미해결 implementation self-audit FAIL은 없다. 계획 밖 tracked diff SHA-256 `8c66238614d4d81214abec27cde0f51d5f3d43d86d2a21a8ab4e3c282f774496`, 보호 diff `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`, 신규 runtime 회귀 세 파일 hash와 HEAD는 기존 그대로다.

최종 diff/workflow check 후 `complete step MAT275-plan-compose-quiet`로 편집 승인을 만료하고 공유 workflow 소유권을 총괄에 반환한다. 다른 workflow 시작·타 대화 메시지·Linear 수정·commit/push/PR·운영 접근 없이 대기한다.

### Quiet 문서 계약 독립 test (2026-10-19)

test launcher/refresh/check와 실제 MAT-275 재조회 후 기존 승인에 근거해 `approve matrix MAT275-quiet-document-image-test`, `guard edit MAT275-quiet-document-image-test`를 기록했다. Matrix는 새 image의 plan 참조 검사 4개, host의 fixed-deploy 검사 1개, 기존 full QC image와의 source 동일성이다. 원본 full QC는 전체 assertion을 출력하지 않고 실패명·요약만 읽어 **765 tests/1992.999s/FAIL 1(plan quiet subcase)**를 직접 확인했다. plan 직접 참조가 지정된 세 test 파일뿐임도 재확인했다.

새 verification image는 `mate-pipelines:mat275-quiet-test-verification`, ID **`sha256:68a431f0c113e80ad2d456ae9336dd035ba8c167d0a60dde6017b2f148593524`**다. 보완된 계획을 포함해 아래 build와 파일 마운트 없는 집중 실행을 수행했다.

```bash
docker buildx build --platform linux/amd64 --network=none --load \
  --target verification --tag mate-pipelines:mat275-quiet-test-verification . \
  > /private/tmp/mat275-quiet-test-build.log 2>&1
docker run --name mat275-quiet-image-tests --pull never --platform linux/amd64 \
  --network none --read-only --tmpfs /tmp:rw,nosuid,size=256m \
  --cap-drop ALL --security-opt no-new-privileges --entrypoint python \
  sha256:68a431f0c113e80ad2d456ae9336dd035ba8c167d0a60dde6017b2f148593524 \
  -m unittest tests.test_mat87_runtime_config \
  tests.test_deployment.RuntimePackagingTests.test_docker_context_has_no_directory_or_glob_exceptions -v \
  > /private/tmp/mat275-quiet-image-tests.log 2>&1
PYTHONDONTWRITEBYTECODE=1 /private/tmp/mat275-ci-deps.sYaBT7/bin/python \
  -m unittest ops.tests.test_ci_contract.WorkflowContractTests.test_deploy_has_only_fixed_command_no_checkout_or_docker -v \
  > /private/tmp/mat275-quiet-fixed-deploy-test.log 2>&1
```

| 확인 | 독립 판정 / 근거 |
| --- | --- |
| quiet/설정/개행 모듈 3개 + plan build-context 포함 1개 | **PASS — 4 tests/0.473s/OK/exit0/skip0**. 기존 assertion 그대로 새 image 내부에서 실행했다. Docker inspect 원본 `/private/tmp/mat275-quiet-image-tests-inspect.json`은 위 image ID, exitCode=0, mounts=[], binds=null 및 격리 옵션을 확인한다. 종료된 이 테스트 컨테이너만 제거했다. |
| fixed-deploy 문서 계약 유지 | **PASS — 1 test/0.001s/OK/exit0/skip0**. 지정 host 임시환경 사용. 고정 명령은 문자열 계약으로만 검사했다. |
| 설명의 실질적 일치 | **PASS**. 계획의 quiet 목적·실제 환경값 출력 방지·이번 명령 실행 제외가 README/runbook과 일치한다. CI의 합성 `/dev/null`·quiet 경계도 `.github/workflows/ci.yml:57`과 같다. 실제 `.env`를 읽거나 Compose/배포 명령, DB 또는 수집을 실행하지 않았다. |
| 기존 764개 근거 재사용 | **PASS (동일 소스의 이전 관측 재사용)**. 아래 manifest 대조로 제품·테스트·패키징/검증 입력이 동일함을 확인했다. 계획 내용 영향은 직접 참조 세 곳의 위 4+1 검사로 집중 확인했다. 전체 765개 fresh PASS로 판정하지 않는다. |

동일성은 `/private/tmp/mat275-quiet-image-manifest.py`를 기존 full QC의 정확한 ID `sha256:4ac4e5a0b1ce68abcfd228d57992ce34148a4ca0cc1639959e4b4f39ddd7087f`와 새 ID에 각각 mount 없이 실행해 확인했다. 결과 `/private/tmp/mat275-quiet-old-manifest.json`, `/private/tmp/mat275-quiet-new-manifest.json`의 **계획 외 203파일(테스트 파일 83개 포함)**은 경로 집합과 SHA-256이 같고 현재 repository 원본과도 전부 같다. 대상은 components/config/dags/plugins/ops-runtime/tests 및 `.dockerignore`, Dockerfile, Compose, Git attributes, CI, README/runbook이다. 실제 환경 파일은 대상에 포함하지 않았다.

- 동일 파일 manifest의 canonical SHA-256: `c7376126aac62e3e7d453259b12e5f46bd7003431885305f889b1c8305d27e89`
- `.dockerignore` SHA-256: `8cc11e79830e00fb842b89e0190bc8c34c796f44f8b3b68efc298106c5b0bc37`
- 이전 image 계획 SHA-256: `2ba33469a00c54ac2a3362263519cd90b9e50e1f95102e1e98239ef5b67e8da5`
- 이번 image에 포함되어 검사한 최신 계획 SHA-256: `d127431a7af864f021148f09206ec0ae2516dffa9909d7409480cc2e12f4036a` — build/검사 시점 host와 같았으며, 이후 plan 추가는 이 결과 기록뿐이다.

**독립 집중 검증 PASS / 추가 finding 없음.** 증거 표현은 “이전 전체 실행의 764개 통과 근거 재사용 + 변경된 문서 계약의 새 집중 검사 통과”다. 이전 full QC 자체는 여전히 FAIL 1 원본이며, 새 전체 765개 실행·PASS가 아니다. 이미 확정된 no-mount 저장 로그 5개/9 DAG runs와 runtime 테스트 제외 증거도 재사용했고 재실행하지 않았다. 최종 합산 근거와 Inspect 판정은 총괄 소유다.

이 후속 test는 repository에서 이 기록만 추가했다. 계획 밖 tracked diff hash `8c66238614d4d81214abec27cde0f51d5f3d43d86d2a21a8ab4e3c282f774496`와 보호 diff hash `c8a50e1028407f0e91366904671717daf8ed118f5e76a291ec80541c93e3c472`를 보존하고 최종 diff/check를 확인했다. commit/push/PR·운영/DB/수집/secret 접근·Linear 쓰기·타 대화 메시지 전송은 하지 않았다. workflow 소유권을 총괄에 반환하고 이후 state·파일을 수정하지 않고 대기한다.

### Quiet 문서 보완 최종 독립 review (2026-10-19)

Review launcher/refresh/check와 실제 MAT-275 조회 후, 최신 후속 요청 및 기존 일괄 승인으로 `approve review-fixes MAT275-quiet-plan-review`, `guard edit MAT275-quiet-plan-review`를 기록했다. 이번 검토와 편집은 계획의 quiet 설명 및 아래 증거 판정에 한정한다.

- **문서·보안 경계 PASS**: 계획 `:110-114`의 설명은 `README.md:55-61`, `docs/nara-local-runbook.md:130-134`, `.github/workflows/ci.yml:56-57`과 일치한다. `--quiet`는 해석된 설정 전체 출력을 생략하는 용도이며, 실제 `.env`를 읽는 개발 명령과 `/dev/null`을 지정하는 기존 CI 명령을 구분했다. 이 옵션을 환경값을 읽지 않는 보장으로 설명하지 않았고, 이번 작업에서 실제 `.env` 열람·명령 실행·서비스 기동을 하지 않는다는 제외 범위도 명시했다. 단순 검사 문자열 추가가 아니라 기존 검증 목적과 실행 경계를 복원한 설명이다.
- **검증 무결성 PASS**: `test_mat87_runtime_config.py:41-52`와 계획의 직접 참조 세 곳을 독립 확인했다. full QC 원본의 **765 tests/1992.999s/FAIL 1(plan quiet subcase)**, 새 image 내부 **4 tests/0.473s/OK**, fixed-deploy **1 test/0.001s/OK** 원본을 직접 읽었다. 새 집중 실행의 inspect 기록은 지정 image ID·exit0·mounts=[]·binds=null·network none/read-only를 확인한다. 검사 assertion·제품·fixture 변경으로 실패를 우회한 근거가 없다.
- **이전 결과 재사용 근거 PASS**: old/new manifest의 경로 집합과 hash를 비교하고, 기록된 모든 경로를 허용된 제품·검증·문서 경로인지 확인한 뒤 현재 파일 bytes의 SHA-256과 직접 대조했다. 계획 외 **203파일(테스트 83개)**이 모두 같았다. 따라서 결론은 **“미변경 764개 기존 통과 + 수정 문서 집중 검사 통과”**로 한정한다. 이전 전체 실행은 FAIL 1 원본으로 보존하며 전체 765개를 새로 실행해 통과했다고 주장하지 않는다. R1 해결, no-mount 저장 회귀 5개/9 DAG runs와 ops 37개 근거도 재사용한다.
- **범위·runtime 후속 근거 확인**: 계획 밖 tracked diff와 사용자 보호 diff hash가 앞선 값과 같고, 독립 경로 검사 결과는 task 9경로 + protected 7경로 / 범위 밖 0 / staged 0이다. `/private/tmp/mat275-runtime-final-check.log`의 Airflow 3.2.1 및 runtime inventory PASS 원본을 확인했다. 제품·데이터·책임 경계는 변경이 없으므로 기존 관점별 리뷰 PASS를 유지한다.

**최종 review gate PASS 유지 / 추가 finding 없음 / 미해결 P0/P1 0개.** 문서 보완과 합산 증거 표현에 대한 독립 리뷰를 완료했다. 새 build·전체 suite·Airflow 재실행·실제 `.env` 접근·운영/VM/배포·commit/push/PR은 하지 않았다. 합산 검증 근거의 최종 Inspect 판정은 총괄 소유이며, 운영 인증/Backend 저장/로그 UI·원격 sink E2E가 미검증이라는 기존 한계도 유지한다. 이 기록만 추가하고 workflow state 소유권을 총괄에 반환한다. 이후 추가 변경 없이 대기하며 Linear 쓰기나 타 대화 메시지 전송은 하지 않는다.
