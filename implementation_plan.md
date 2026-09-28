---
status: approved
readiness: ready
active_track: MAT-242-pipelines-main-cicd
linear_issue: MAT-242
repository: mate-pipelines
parent_issue: MAT-240
---

# MAT-242 — 운영 Airflow 이미지 검증·게시·배포 연결

범위 원천은 [Linear MAT-242](https://linear.app/mate-pjt/issue/MAT-242)의 필수 계약이다. 전체 전달은 MAT-240, metadata DB·runner·VM 배포는 MAT-244가 소유한다. 필수 범위를 이 계획에 이중으로 정의하지 않는다.

## 합의와 작업 격리

2026-09-27 사용자는 현재 대화에서 직접 진행, main GitHub Flow, Airflow 운영 Backend 전용, 기존 수집을 강제 종료하지 않고 안전한 시점에 교체하는 방향과 child 계약을 승인했다. AI 단계 완료 후 첫 immutable-airflow-runtime step에 “좋아”로 승인했고, 2026-09-28에는 main-image-pipeline을 포함한 후속 구현·검증을 포괄 승인했다. test Backend는 연결하지 않으며 운영 Backend 준비 전 실제 수집은 꺼둔다.

- base: main cff10b293199dba7fb7fbb8d14eae8fbb61c365d
- branch: codex/MAT-242-pipelines-main-cicd
- 이전 MAT-85 계획은 base commit에 보존한다. 완료된 수집 기능을 다시 구현하지 않는다.
- 다른 repository의 파일은 현재 child에서 read-only로만 참조한다.

## 바꾸지 않는 수집 계약

외부 원천·작업 window·pagination·retry·idempotency·task ID·DAG graph·schedule·pool과 Backend 원문 ingestion은 기존 code/test 계약 그대로다. CI는 synthetic fixture와 임시 metadata DB만 사용하며 실제 나라장터/Backend API를 호출하지 않는다. 개발용 Compose도 보존한다.

Backend는 정규화·업무 DB·durable state를 소유한다. Airflow는 수집 orchestration과 metadata DB를 소유한다. 이 배포에서 Backend Flyway를 실행하지 않는다.

## 정상 전달 흐름

1. PR/main 이벤트의 전체 unittest/DAG QC를 고정 Airflow 3.2.1 환경에서 수행한다. workflow만 바뀌어도 관련 검증이 빠지지 않게 한다.
2. dags/components/config/plugins가 같은 revision으로 포함된 별도 runtime image를 만든다. 개발 파일·실제 env·logs·git·source bind mount를 image에 넣지 않는다.
3. 성공한 동일 source/run에서만 main 이미지를 GHCR에 게시한다. 재사용 tag가 아니라 action이 반환한 immutable digest를 배포 출력으로 쓴다.
4. repo MATE_PIPELINES_DEPLOY_ENABLED가 켜져야 mate-pipelines-deploy runner의 /usr/local/sbin/mate-deploy-pipelines에 digest-ref 하나를 전달한다. 기본 off다.
5. VM의 root 도구가 auth/metadata DB/안전한 idle 확인/교체/readiness를 담당한다. CI는 DAG unpause와 실제 source 호출을 하지 않는다.

공통 wire: ghcr.io/mate-pjt/mate-pipelines@sha256:<lowercase 64hex>, /usr/local/sbin/mate-deploy-pipelines, mate-pipelines-deploy label. 운영 Backend 연결은 runtime 설정으로만 주입한다.

## 승인된 전략과 단계별 gate

### immutable-airflow-runtime

- 입력/출력: 현재 DAG 및 실행 코드와 고정 Airflow base → 동일 revision을 담은 운영 runtime image.
- 파일: Dockerfile, .dockerignore, 필요한 ops/runtime, tests/test_deployment.py, tests/test_component_package_loading.py, README.md, docs/deployment.md, implementation_plan.md.
- 방식: 기존 LocalExecutor/spawn/PYTHONPATH 책임 유지, runtime과 synthetic QC 이미지를 분리할 필요만 판단한다. 파일 복사는 명시 allowlist를 사용한다.
- 대안: 운영 VM의 git pull/bind mount 또는 서비스별 서로 다른 DAG revision은 배제한다.
- 검증: 기존 전체 unittest/DAG import 및 새 packaging 계약, isolated synthetic startup, diff check. 외부 API·운영 DB·실제 DAG 실행 없음.

### main-image-pipeline

- 입력/출력: PR/main event와 검증된 소스 → main published digest → 기본 off인 전용 CD.
- 파일: .github/workflows/ci.yml, 필요한 ops/ci 및 ops/tests, ops/requirements-ci.txt, README.md, docs/deployment.md, implementation_plan.md.
- 기존 tests/test_component_package_loading.py의 CI 기대값은 새 immutable image 검증 흐름으로 갱신한다. 기능 검사/시간 제한은 완화하지 않는다.
- 방식: verify gate/source provenance/pinned actions/minimum permissions/strict digest/shared VM deployment exclusion/exit-code 보존.
- 검증: 이벤트·권한·source·digest·실패 전달 fixture, actionlint, 전체 QC. registry publish/실제 VM 활성화는 별도 승인.
- 첫 runtime step 완료 뒤 이 step 세부를 다시 제시하고 승인받는다.

## Airflow 운영 위험과 Infra 인계

- LocalExecutor 작업은 scheduler 프로세스 트리와 함께 실행된다. 단순 docker stop과 짧은 grace period로 수집 보존을 보장하지 않는다.
- DAG pause가 현재 run의 다음 task scheduling도 막을 수 있으므로 pause-all 후 drain 완료를 기다리는 단순 설계는 채택하지 않는다. 기존 run이 있는 동안 old scheduler를 유지하고 안전한 idle/trigger 차단/최종 재확인을 충족하지 못하면 배포를 보류한다.
- queued/running DagRun과 unfinished task, 새 trigger 유입 race를 포함한다. timeout 시 kill/clear/성공 표시로 우회하지 않는다.
- Airflow metadata migration은 명시 one-shot 명령의 종료 코드를 확인하고 실패를 숨기지 않는다. DB backup/호환성과 migration 후 확인은 MAT-244에서 소유한다.
- 기존 Backend는 Airflow API에 설정의 고정 Bearer를 사용하고 갱신하지 않는다. 운영 Auth Manager/token 수명과 갱신이 확정되기 전 관리자 trigger 연동 완료로 표시하지 않는다. 필요한 Backend 코드는 별도 승인 slice다.
- Simple Auth 개발 기본값·all-admins·임의 무기한 JWT를 운영 우회로 사용하지 않는다. 운영 auth는 Infra 계약 확정 후 연결한다.
- 초기 DAG paused 및 실제 수집 승인 gate를 유지한다. 서비스 readiness와 수집 활성화는 별개다.

## 독립 merge·rollback·QC

CI/CD gate off로 VM 준비 전 독립 merge 가능. 현재 source 및 wire semantics는 그대로이며 image revert와 metadata schema rollback을 동일시하지 않는다. packaging test와 전체 unittest/DAG QC, actionlint, Compose quiet 검증을 단계별 실행하고 실제 scheduler/GPU/remote CI 증거와 구분한다.

첫 runtime step에 이어 2026-09-28 사용자가 “진행해. 쭉 진행해줘 전부 승인할게”로
남은 구현·검증·전달을 승인했다. 반복적인 step 질의는 생략하고 승인된 child 범위를 유지한다.
Backend 운영 활성화·DB 초기화·DAG 실제 수집은 기존 비목표/보류 상태를 유지한다.

개발용 Compose는 변경하지 않는다. 개발 환경의 기존 검증 안내 `docker compose --env-file .env config --quiet`도 유지하며, 이번 격리 검증에서는 실제 .env 대신 `--env-file /dev/null`을 사용한다.

## immutable-airflow-runtime 완료 증거 (2026-09-27)

첫 runtime step만 구현했다. main-image-pipeline step과 MAT-244의 실제 배포는 아직 구현/활성화 완료가 아니다.
변경 경로는 Dockerfile, .dockerignore, ops/runtime/{entrypoint,check_dependencies}.py,
tests/test_deployment.py, README.md, docs/deployment.md, 이 plan이다.
기존 DAG/components/config/plugins/개발 Compose/CI workflow에는 diff가 없다.

### 구현 결과

- Airflow 3.2.1/Python 3.13 multi-platform index를 digest로 고정했다. CPU별 manifest 존재는 공식 registry에서 확인했다.
- 기존 이미지의 Python 3.13.13, FAB 3.6.1, standard 1.12.3, Postgres provider 6.6.3, psycopg2-binary 2.9.11을 확인했다. build의 dependency 검사와 `pip check` PASS, 추가 설치 없음.
- 실행 코드는 root 소유·쓰기 금지 `/opt/mate`로 묶고 writable AIRFLOW_HOME과 분리했다. packaged layer를 공유하는 verification/runtime target으로 검증 파일 유입을 차단했다.
- guard는 명시적 PostgreSQL/JWT/Fernet/Auth Manager와 실행 설정을 요구하고 개발 SimpleAuth·자동 migration·자동 사용자 생성·추가 pip 옵션을 거절한다. 명시적 `db migrate`는 그대로 위임한다.
- scheduler만 기존 spawn hook을 활성화한다. 기본 명령은 version이며 수집을 시작하지 않는다. 인프라가 실제 prod URL/port·인증·metadata DB 소유권을 최종 검증한다.

### 실제 검증

- Docker build `--network=none --target verification/runtime`: PASS. 로컬 Linux arm64 기반이며, amd64 runtime 실행 검증으로 주장하지 않는다.
- verification image에서 새 packaging/guard 검사: **14 tests PASS**. 테스트 bootstrap 없이 실제 packaged components/config를 import하고 10개 DAG와 scheduler spawn 설정을 확인했다.
- 동일 packaged layer의 verification image에서 `airflow db migrate` 후 전체 unittest: **709 tests PASS, 149.947s**. network none, read-only root, cap-drop ALL, no-new-privileges, `/tmp` tmpfs의 일회성 SQLite metadata DB, host mount 없음. 종료 시 컨테이너와 tmpfs DB 제거.
- runtime target의 실제 기본 entrypoint 실행: `3.2.1`, 정상 종료. source inventory는 **112개 root 소유·쓰기 금지 파일**, project tests/개발 Compose/.env/.env.example/.github/README/plan/bytecode/symlink 없음, UID 50000 확인.
- Python syntax compile, `docker compose --env-file /dev/null -f docker-compose.yaml config --quiet`, `git diff --check`: PASS.
- 새 로컬 이미지 `mate-pipelines:mat242-verification`, `mate-pipelines:mat242-runtime`는 재검증용으로 보존했다. registry 게시·VM 변경·실제 수집·commit/push/PR은 하지 않았다.
- 보조 에이전트의 read-only 점검에서 이번 packaging 범위의 blocking finding은 없었다. formal test/review/inspect 완료를 대신하지 않는다.

### 첫 step self-audit

| Area | 판정 | 실제 근거 |
| --- | --- | --- |
| Approved contract | PASS | Dockerfile stage/경로, runtime guard, 고정 dependency 검사와 실제 이미지 내부 QC. 현재 승인된 packaging 결과만 완료 |
| Scope | PASS | 승인된 8개 파일만 변경, DAG/기존 실행 코드/개발 Compose/CI/타 저장소 변경 없음 |
| DAG graph | PASS | 기존 10개 DAG 그대로 패키징, 실제 DagBag import 및 기존 graph/branch/mapping 전체 QC 통과 |
| Responsibilities | PASS | 기존 orchestration/task/transport/Backend ownership 불변. 신규 runtime guard는 기동 설정만, dependency 도구는 버전만 검사 |
| Data boundary | PASS | 업무 API·request key·pagination·raw payload 처리 변경 없음, 기존 client/flow 계약 전체 QC PASS |
| Failure and recovery | PASS | 기동 설정 오류 exit 2와 비민감 메시지, exec 인자·단일 위임 검사. 자동 migration 실패 은폐 경로는 시작 전 차단. VM rollback은 다음 Infra 책임 |
| Capacity and scheduling | PASS | LocalExecutor·scheduler spawn 보존, scheduler 이외 spawn 제거. schedule/pool/retry 미변경, 초기 paused 유지 |
| Configuration and security | PASS | exact file allowlist, root-owned source, 운영 필수값 누락/개발 기본값 거절. 실서버·실제 키 없이 network none 검증 |
| Function documentation | PASS | 신규 `check_dependencies`, `required`, `checked_environment`, `main` 전체에 역할·실패/부작용 한국어 docstring/이유 주석 적용 |
| Maintainability | PASS | DAG를 수정하지 않고 ops/runtime에 기동 및 dependency 책임을 각각 배치. docs/deployment.md에 설정/검증/운영 gate 분리 |
| Validation integrity | PASS | 기존 assertion/timeout 완화 없음. 새 14개와 전체 709개 PASS, 실제 runtime target에서 test 제외와 source 권한 확인 |
| Residual risk | N/A + 경계 | amd64 실행, 외부 게시, 장기 서비스/API readiness, prod Backend·운영 Auth·metadata DB migration/backup·수집 보존형 교체는 미검증/후속 단계. 숨기지 않고 문서화 |

inspect 인계 후보: 고정 runtime/verification target, 별도 코드 경로, 운영 시작 필수값, 자동 migration 차단과 수집 비활성화 경계. 장기 Wiki 갱신 판정은 inspect에서 한다.

## main-image-pipeline 완료 및 최종 자체 점검 (2026-09-28)

전체 PR/main 경로, linux/amd64 verification/runtime 이미지 QC, 같은 검증 commit/run/attempt의
artifact 출처 재검증, 원본 main만 GHCR 게시, 기본 off digest-only CD를 구현했다.
배포 runner의 유일한 명령은 /usr/local/sbin/mate-deploy-pipelines이며 checkout/build는 없다.
운영 이미지 안에는 CI helper나 합성 검증 파일을 추가하지 않았다.

### 검증과 finding 처리

- CI 계약 33개 PASS. 실제 workflow shell의 잘못된 digest/명령 삽입/실패 exit code와 QC 단계별 조기 종료 검증.
- 최신 verification 이미지의 기존 전체 unittest 709개 PASS, 139.271s (Linux arm64, 외부 네트워크 차단).
- 독립 검토가 Pipeline digest를 AI 배포 명령으로 전달하던 오류 및 잘못된 두 test oracle를 발견했다.
  workflow와 oracle 모두 수정하고 문서에 정한 명령과도 대조했다. 재검증 후 미해결 blocking finding 0.
- actionlint, Bash syntax, diff check PASS. GitHub linux/amd64 실제 실행 및 게시 성공은 로컬 결과와 별개다.

| Area | 판정 | 근거 |
| --- | --- | --- |
| Approved contract | PASS | 실제 workflow verify→publish→deploy dependency, main/repo/default-off 조건과 명령 계약 |
| Scope | PASS | Linear allowed_files 내 변경. 기능 DAG/components/config/개발 Compose 및 Backend 불변 |
| DAG graph | PASS | 10개 DAG import 및 기존 전체 709 검사. graph/schedule/retry 변경 없음 |
| Responsibilities | PASS | CI는 source 증명과 image 전달만, VM 교체/DB/auth는 Infra 소유 |
| Data boundary | PASS | fixture 전용, network none, 원천/업무 API 및 원문 계약 변경 없음 |
| Failure and recovery | PASS | QC/출처/digest 오류면 게시·sudo 진입 차단, 실제 shell 실패 exit37 보존 |
| Capacity and scheduling | PASS | 진행 배포 자동 취소 없음, 고정 concurrency, DAG unpause 명령 없음 |
| Configuration and security | PASS | exact Git blob 및 artifact ID/해시/목록 검증, pinned actions/builder, 최소 권한, 비민감 오류 |
| Function documentation | PASS | CI helper 전체 함수에 역할 중심 한국어 docstring, shell 단계 이유 주석 |
| Maintainability | PASS | artifact 책임은 runtime_context, 실행 검증은 verify_image, 환경별 VM 명령은 Infra에 분리 |
| Validation integrity | PASS | 두 잘못된 oracle를 독립 계약과 대조해 수정. 기존 기능 assertion/timeout 완화 없음 |
| Residual risk | N/A + 명시 | 실제 amd64 CI/GHCR/전용 runner/VM/Auth/GPU 증거는 미완료. CD는 off 유지 |

검증 matrix는 이벤트/권한, artifact 변조·누락·symlink, runtime 파일/권한, 명령 삽입,
실패 전파, 기존 DAG 회귀를 포함한다. 테스트 구현과 독립 review 근거를 대조했고 범위 위반은 0이다.
