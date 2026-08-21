# MAT-125 Airflow task runtime revision 일관성 구현 계획

status: approved
readiness: ready
active_track: MAT-125-runtime-stability
linear_issue: MAT-125
repository: mate-pipelines
parent_issue: MAT-42
workflow: design
phase: approved
baseline: origin/main@b4f0add
branch: codex/MAT-125-runtime-stability

## 1. 목적과 승인된 결정

로컬 Airflow의 bind-mounted Python source가 갱신된 뒤에도 LocalExecutor task가 scheduler의 오래된 Python module graph를 fork로 상속하지 않도록 한다. MAT-125는 확인된 mixed-revision root cause만 제거하는 하나의 `mate-pipelines` PR slice다.

사용자와 다음 결정을 합의했다.

- `businessType` source·Backend 계약은 현재 구현을 유지한다.
- `mate-base-amount-recheck`의 100개 mapped target, schedule, Pool과 retry를 유지한다.
- NARA 호출과 Backend 접수를 묶은 현재 target task retry 경계를 유지한다.
- 순차 controller, request-rate limiter, `Retry-After` 처리와 batch 크기 변경은 하지 않는다.
- LocalExecutor worker는 scheduler를 fork하지 않고 새 Python interpreter로 spawn한다.
- Airflow task supervisor의 내부 fork는 유지하되 scheduler의 stale module graph가 없는 clean worker에서 시작한다.
- 실제 NARA에서 429가 coherent revision에서도 재발하면 응답 result code `22/23` 근거를 보존한 별도 이슈로 다시 판단한다. MAT-125에서 선제 구현하지 않는다.

## 2. 확정된 원인과 반증

관찰 환경은 Airflow 3.2.1 Docker Compose, LocalExecutor와 host `dags/`, `plugins/`, `config/`, `logs/` bind mount다.

확정된 사건 흐름은 다음과 같다.

1. scheduler와 LocalExecutor worker parent가 source 변경 전 module을 `sys.modules`에 적재했다.
2. host source가 `cc9768b` 계열에서 `ada310c`로 갱신됐지만 Airflow service 전체 recreate가 수행되지 않았다.
3. task process가 parent memory를 fork로 상속한 뒤 bind-mounted 새 plugin 파일을 함께 import했다.
4. 새 caller가 old cached callee에서 신규 함수를 찾으면서 다섯 plugin ImportError가 task attempt마다 반복됐다.
5. 실제 old/new commit snapshot으로 같은 `sys.modules` 혼합을 만들었을 때 네 신규 함수의 ImportError가 로그와 1:1로 재현됐다.
6. cached `mate_pipelines*` module을 제거하고 fresh import하면 모든 신규 함수가 존재했다.

따라서 현재 디스크의 함수 결손, circular import와 단순 DAG parse 오류는 root cause가 아니다. checkout 중 짧은 비원자적 노출만으로도 source update가 끝난 뒤 수 시간 계속된 동일 오류를 설명할 수 없다.

Airflow 3.2.1 production source를 대조한 결과 실제 실행 경로는 다음과 같다.

1. `LocalExecutor.is_mp_using_fork`는 module import 시점의 `multiprocessing.get_start_method()`가 `fork`인지 저장한다.
2. `LocalExecutor._spawn_worker()`는 `multiprocessing.Process(target=_run_worker)`로 persistent worker를 만든다.
3. worker의 `_execute_work()`는 `supervise()`를 호출한다.
4. `WatchedSubprocess.start()`와 `ActivitySubprocess.start()`는 `os.fork()`로 실제 task process를 만든다.

`AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER`는 이 LocalExecutor worker 생성 경로를 바꾸지 않는다. 따라서 MAT-125는 scheduler에서 worker를 만드는 multiprocessing start method를 `spawn`으로 고정한다. task supervisor의 내부 `os.fork()` 자체는 제거하지 않지만 그 parent를 scheduler의 오래된 `sys.modules`를 상속하지 않은 clean worker로 바꾼다.

## 3. Business goal과 변경하지 않는 데이터 흐름

이 PR의 사용자 가치와 운영 목표는 잘못된 pipeline revision이 NARA·Backend 요청을 수행하지 않게 하는 것이다. 외부 source, Backend 저장 경계와 도메인 결과는 변경하지 않는다.

```text
Backend recheck snapshot
→ mapped sync_recheck_target
→ 업무유형별 NARA 단건 조회
→ Backend raw payload ingestion
→ readiness / complete
```

- NARA operation, parameter, pagination과 raw payload는 기존 계약을 유지한다.
- Backend가 snapshot, canonical requestKey, ingestion 멱등성과 정규화를 계속 소유한다.
- Airflow는 기존 DAG graph, retry, partial success와 finalization을 계속 소유한다.
- DB schema, Backend API와 source envelope 필드는 변경하지 않는다.

## 4. Runtime revision 일관성 계약

`docker-compose.yaml`은 scheduler service에만 다음 opt-in을 둔다.

```yaml
MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD: spawn
```

`config/airflow_local_settings.py`는 Airflow startup hook으로 이 opt-in을 적용한다.

- opt-in이 없으면 multiprocessing start method를 변경하지 않는다.
- opt-in 값이 `spawn`이고 start method가 아직 선택되지 않았으면 `spawn`으로 설정한다.
- 이미 `spawn`이면 spawned child의 module re-import에서도 idempotent하게 유지한다.
- opt-in이 지원하지 않는 값이거나 이미 `fork`·`forkserver` 같은 non-spawn method가 선택됐으면 조용히 계속하지 않고 startup을 실패시킨다.
- `__all__=()`로 hook 내부 symbol을 `airflow.settings` namespace에 export하지 않는다.

API server, DAG processor와 init service에는 opt-in을 두지 않아 전역 multiprocessing 영향을 scheduler와 그 환경을 상속하는 worker로 제한한다. scheduler에서 spawn된 worker는 새 interpreter로 Airflow module을 다시 import하므로 scheduler의 stale `sys.modules`를 복제하지 않는다. task supervisor의 inner fork는 그 clean worker state를 task에 상속한다.

이 정책은 service lifecycle을 대체하지 않는다.

- 설정을 최초 적용하거나 `.env`, Compose environment 또는 bind-mounted Python source를 변경하면 API server, scheduler, DAG processor를 함께 recreate한다.
- recreate는 Airflow metadata Postgres volume과 Backend 데이터를 삭제하지 않는다.
- `down --volumes`, failed DagRun 삭제와 Backend snapshot 삭제는 MAT-125 복구 절차가 아니다.

## 5. Schedule, backfill과 task graph

모든 DAG 계약을 그대로 유지한다.

- DAG ID와 schedule 변경 없음
- `mate-base-amount-recheck.max_active_runs=1` 유지
- recheck 기본 `limit=100` 유지
- mapped `sync_recheck_target` 유지
- `nara_api` Pool 4 slots 유지
- NARA task `retries=2`, exponential backoff와 retry delay 유지
- Window·Manual·Backfill graph 변경 없음

신규 task, TaskGroup, sensor, branch와 XCom을 추가하지 않는다.

## 6. Reliability와 복구

### Retry와 멱등성

- task의 논리 입력, canonical requestKey와 Backend duplicate 수렴을 변경하지 않는다.
- scheduler-only spawn은 worker가 같은 입력을 처리할 때 scheduler의 stale module graph를 상속하지 않게 한다.
- spawned worker가 module top-level을 다시 import하고 multiprocessing argument를 pickle하므로 worker 시작 비용은 fork보다 증가한다.
- persistent clean worker에서 시작되는 task supervisor inner fork는 기존 task 실행·retry 의미를 유지한다.

### 안전한 로컬 복구

1. 현재 source revision을 고정한다.
2. API server, scheduler, DAG processor를 `--force-recreate`한다.
3. scheduler의 multiprocessing start method가 `spawn`이고 `LocalExecutor.is_mp_using_fork=False`인지 확인한다.
4. API server와 DAG processor에는 scheduler opt-in이 없는지 확인한다.
5. `airflow dags list-import-errors`가 0건인지 확인한다.
6. metadata volume과 Backend 데이터를 보존한 상태에서 필요한 DagRun만 다시 실행한다.

실패한 DagRun이나 unrelated Airflow run을 삭제하지 않는다. 기존 Backend snapshot과 source payload도 삭제하지 않는다.

## 7. Configuration, security와 observability

신규 secret 또는 외부 시스템 환경값을 추가하지 않는다. scheduler process policy를 고르는 Mate local opt-in만 추가한다.

- `NARA_SERVICE_KEY`, Backend token, 실제 payload를 읽거나 출력하지 않는다.
- 기존 structured logging과 safe identifier 경계를 유지한다.
- plugin revision을 payload/log에 새로 기록하지 않는다.
- scheduler start method, `LocalExecutor.is_mp_using_fork`와 DAG import result가 운영 검증 증거다.
- ImportError 재발 여부는 기존 task/scheduler error log로 판단한다.

## 8. PR slice와 coding steps

MAT-125는 하나의 `mate-pipelines` PR slice로 유지한다. Backend 또는 mate-docs child가 필요하지 않다.

### Step 1. Scheduler-only spawn policy

파일:

- `docker-compose.yaml`
- `config/airflow_local_settings.py`

변경:

- 효과 없는 `AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER` 설정을 제거한다.
- scheduler service에만 spawn opt-in을 추가한다.
- startup hook은 no-op, spawn 설정, spawn idempotency와 non-spawn fail-fast 경계를 구현한다.
- API server, DAG processor와 init service의 multiprocessing global state는 바꾸지 않는다.

Focused validation:

```bash
docker compose --env-file .env config --quiet
python3 -m compileall config/airflow_local_settings.py
git diff --check
```

### Step 2. Airflow 3.2.1 execution behavior oracle

파일:

- `tests/test_mat125_runtime_config.py`

변경:

- scheduler-only opt-in과 다른 Airflow service opt-out을 구조적으로 검증한다.
- LocalExecutor, plugin bind mount와 metadata named volume 불변을 유지한다.
- hook no-op, idempotent spawn과 non-spawn fail-fast를 subprocess로 검증한다.
- exact Airflow 3.2.1 subprocess에서 actual `LocalExecutor._spawn_worker()`와 `WatchedSubprocess.start()` 경로를 실행한다.
- scheduler parent의 stale sentinel이 worker와 task에 없고, task가 clean worker marker는 inner fork로 상속하는지 검증한다.
- oracle subprocess와 worker/task process에 timeout, exit-code 확인과 cleanup을 둬 hang이 test runner를 붙잡지 않게 한다.

Focused validation:

```bash
docker run --rm \
  -v "$PWD:/workspace" \
  -v "$PWD/config:/opt/airflow/config" \
  -w /workspace apache/airflow:3.2.1 \
  python -m unittest tests.test_mat125_runtime_config tests.test_mat87_runtime_config
git diff --check
```

### Step 3. 지원되는 source update와 복구 절차 정렬

파일:

- `docs/nara-local-runbook.md`

변경:

- scheduler worker spawn과 task supervisor inner fork의 서로 다른 책임을 설명한다.
- 설정 적용과 source/control-plane 갱신에 세 service recreate가 필수임을 명시한다.
- metadata volume, DagRun과 Backend 데이터 비삭제 원칙을 유지한다.
- scheduler start method, `LocalExecutor.is_mp_using_fork=False`와 zero import error 확인 명령을 기록한다.

Focused validation:

```bash
docker run --rm \
  -v "$PWD:/workspace" \
  -v "$PWD/config:/opt/airflow/config" \
  -w /workspace apache/airflow:3.2.1 \
  python -m unittest tests.test_mat125_runtime_config
git diff --check
```

## 9. Allowed files

- `docker-compose.yaml`
- `config/airflow_local_settings.py`
- `tests/test_mat125_runtime_config.py`
- `docs/nara-local-runbook.md`
- `implementation_plan.md`

위 경로 밖의 production, DAG, plugin, Backend와 mate-docs 파일은 수정하지 않는다.

## 10. Non-goals

- base amount DAG 또는 Python task logic 변경
- `businessType`·Backend API·DB schema 변경
- mapped task 제거 또는 순차 controller 도입
- NARA Pool, rate limiter, schedule, batch size와 retry 정책 변경
- `Retry-After` 또는 429 result-code 처리 변경
- raw payload의 XCom·파일·신규 저장소 보존
- Airflow metadata 또는 Backend 데이터 삭제
- immutable custom Airflow image 도입
- 신규 alert·metrics infrastructure 도입

## 11. Risk checks

- 효과 없는 task-interpreter core flag가 Compose와 문서에 남지 않는다.
- scheduler만 spawn opt-in을 갖고 API server, DAG processor와 init은 opt-out 상태를 유지한다.
- opt-in 전에 non-spawn method가 선택되면 hook이 fail-fast한다.
- spawned worker의 module re-import가 hook을 다시 실행해도 idempotent하다.
- exact Airflow 3.2.1 oracle에서 `LocalExecutor.is_mp_using_fork=False`다.
- scheduler parent의 stale module이 worker와 task에 없고, inner fork는 clean worker state에서 시작한다.
- scheduler 전역 multiprocessing 변경과 spawn startup/pickling 비용이 기능 동시성이나 Pool 계약을 바꾸지 않는다.
- oracle timeout과 process cleanup이 실패 시에도 test runner를 붙잡지 않는다.
- runbook이 scheduler worker spawn, task supervisor inner fork와 service recreate 책임을 혼동하지 않는다.
- 기존 DAG IDs, schedules, params, retries, Pools와 task graph가 diff에 포함되지 않는다.
- secret, service key, payload와 실제 환경값이 test·log·commit에 포함되지 않는다.
- 복구 절차가 volume 삭제 명령을 요구하지 않는다.

## 12. Pipeline conventions check

| 관점 | 결과 | 근거와 구현 확인 지점 |
| --- | --- | --- |
| DAG import·책임 | PASS | DAG/plugin production diff 없음, scheduler process startup 경계만 변경 |
| 결정적 task 입력·Window | PASS | 기존 graph, params, schedule과 requestKey 유지 |
| retry·idempotency | PASS | 기존 retry boundary와 Backend duplicate 수렴 유지 |
| pagination·empty·backfill | N/A | 데이터 수집 계약 변경 없음 |
| partial failure | N/A | task state와 Backend finalization 변경 없음 |
| Backend·data 경계 | PASS | raw ingestion API와 Backend 책임 변경 없음 |
| security·logging | PASS | secret이 아닌 scheduler-only local opt-in과 safe operational checks만 추가 |
| resource | PASS WITH RISK CHECK | worker spawn은 fork보다 느리고 module re-import·pickle 비용이 있으므로 exact oracle와 full QC로 확인 |
| worker restart | PASS | scheduler stale module 상속 차단, clean worker inner fork와 supported service recreate 절차 유지 |

Implement 완료 시 실제 path:line과 validation 결과로 다시 대조한다. 미해결 FAIL이 있으면 Test workflow로 인계하지 않는다.

## 13. Validation

### Focused implementation validation

```bash
docker run --rm \
  -v "$PWD:/workspace" \
  -v "$PWD/config:/opt/airflow/config" \
  -w /workspace apache/airflow:3.2.1 \
  python -m unittest tests.test_mat125_runtime_config tests.test_mat87_runtime_config
docker compose --env-file .env config --quiet
python3 -m compileall config/airflow_local_settings.py tests/test_mat125_runtime_config.py
git diff --check
.agents/bin/workflow check
```

검증 반례:

- scheduler spawn opt-in 누락 또는 다른 값
- API server, DAG processor 또는 init에 opt-in이 잘못 전파됨
- start method가 먼저 fork/forkserver로 선택됐는데 hook이 계속 실행됨
- spawned worker와 inner-forked task가 scheduler parent stale sentinel을 상속함
- LocalExecutor 또는 bind mount가 의도치 않게 제거됨
- runbook이 source 변경 후 metadata volume 삭제를 요구함

### Runtime validation

실제 secret과 NARA 호출 없이 로컬 Airflow control-plane만 검증한다.

```bash
docker compose --env-file .env up -d --force-recreate \
  airflow-api-server airflow-scheduler airflow-dag-processor
docker compose --env-file .env exec airflow-scheduler \
  python -c 'import multiprocessing; from airflow.executors.local_executor import LocalExecutor; print(multiprocessing.get_start_method()); print(LocalExecutor.is_mp_using_fork)'
docker compose --env-file .env exec airflow-scheduler \
  airflow dags list-import-errors
```

기대값:

- scheduler start method: `spawn`
- `LocalExecutor.is_mp_using_fork`: `False`
- import errors: `No data found`
- 기존 Airflow metadata volume 유지
- 실제 NARA와 Backend mutation 없음

### Inspect full QC

```bash
PYTHONPATH=plugins python3 -m unittest discover -s tests -p 'test_*.py'
docker compose --env-file .env config --quiet
docker compose --env-file .env exec airflow-scheduler airflow dags list-import-errors
git diff --check
git diff --name-only
```

## 14. Standalone merge와 rollback

- Backend 배포나 schema migration 없이 단독 merge 가능하다.
- 기존 DAG와 source/Backend 계약을 변경하지 않아 forward compatibility dependency가 없다.
- rollback은 scheduler opt-in, startup hook, behavior oracle와 runbook diff를 함께 revert한다.
- rollback하면 LocalExecutor worker가 다시 fork 기본값을 사용할 수 있으므로 live source 변경 전 세 service recreate가 필수다.
- rollback에도 metadata DB와 Backend 데이터 삭제는 필요하지 않다.

## 15. Linear 계약 정렬

최종 plan 승인 뒤 MAT-125 설명을 확정 원인과 이 PR slice에 맞게 갱신한다.

- `done_when`: scheduler-only spawn hook, exact Airflow 3.2.1 worker/task inheritance oracle, safe recreate, zero import errors
- `non_goals`: DAG/plugin/Backend, mapping, retry, Pool, rate-control와 429 정책 변경
- `allowed_files`: 이 plan의 다섯 경로
- `risk_checks`: scheduler 전역 multiprocessing 영향, spawned child module re-import, clean worker inner fork, spawn 비용, 비삭제 복구
- `validation_commands`: focused, runtime, inspect 명령

현재 이슈의 기존 429 rate-control acceptance는 제거한다. 별도 follow-up은 coherent revision에서 독립적인 429가 재현될 때만 만든다.

## 16. Wiki Update Check와 Implement 인계

- shared domain/data contract 변경이 없으므로 `mate-docs` Wiki update는 N/A다.
- branch: `codex/MAT-125-runtime-stability`
- implement workflow: `.agents/bin/workflow implement`
- implement 단계에서는 전체 전략 승인 후 Step 1, Step 2, Step 3을 각각 다시 승인받고 해당 step만 편집한다.
- design 단계에서는 production/config 구현, commit, push와 PR을 수행하지 않는다.
