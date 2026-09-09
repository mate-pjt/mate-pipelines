# MAT-219 일반 실행 패키지 로딩 경계 분리

status: approved
readiness: ready
active_track: MAT-219-component-package-loading
linear_issue: MAT-219
repository: mate-pipelines
parent_issue: none
workflow: design
phase: approved
baseline: 605a19d
branch: codex/MAT-219-component-package-loading

## 계약 원천과 승인 경계

실행 범위의 원천은 [MAT-219](https://linear.app/mate-pjt/issue/MAT-219)이다.
goal/done_when/non_goals/allowed_files/risk_checks/validation_commands는
Linear 계약을 사용하며 이 문서에 별도 범위 원천으로 복제하지 않는다.
사용자는 기존 plugin 중복 로딩 문제 해결에 필요한 내용 보존 이동과 경로
정합화를 선택했다. MAT-218 호출량 보호는 Backlog이며 Provider 신규 도입,
알림, 모니터링, 추가 lazy import 최적화는 이번 변경에 넣지 않는다.

사용자는 이 상세 계획과 전체 구현 전략을 승인했고, 검증 명령 두 곳의 정합화를
포함하여 현재 component-package-loading step을 계속 진행하도록 승인했다.
구현 서브에이전트는 승인 근거에 따라 전략/step 승인을 기록한다.
commit/push/PR/운영 배포는 각 별도 승인 gate를 따른다.
진행 기록은 Linear에만 남긴다.

## 실행 흐름과 코드 소유권

현재 DAG가 mate_pipelines flow/runtime/client를 import하고 기존
나라장터 조회 → Backend 원문 접수 → readiness → 완료/실패 종료를 실행하는
흐름은 유지한다. Backend의 정규화와 DB 소유권도 변경하지 않는다.

- dags/: 기존 일정, task graph, task 정책과 입력 선언 유지.
- components/mate_pipelines/: 현재 plugins/mate_pipelines 파일의 내용 보존 이동.
  namespace는 mate_pipelines.* 그대로이며 추가 래퍼를 만들지 않는다.
- plugins/: 실제 AirflowPlugin 전용 빈 위치. 코드 복제, shim, symlink를 남기지 않는다.
- config/: 기존 logging과 scheduler-only spawn 설정 유지.

PYTHONPATH는 Python이 모듈을 찾는 위치만 지정한다. components를 plugin
탐색 경로로 설정하지 않는다. 필요한 DAG import와 별도 프로세스 초기 로딩은
남으며, 이번 변경으로 이 비용까지 모두 제거됐다고 주장하지 않는다.

## 런타임·CI 연결 전략

Compose 공통 서비스와 init에 components bind mount를 추가하고 동일한
컨테이너 경로 /opt/airflow/components를 import 경로에 연결한다.
공식 Airflow 3.2.1 이미지, DAG/config/plugins 경로, scheduler-only spawn을 유지한다.
init 디렉터리 준비와 권한 처리가 새 경로를 누락하지 않게 맞춘다.
기존/공식 이미지의 필수 Python 경로가 가려지지 않는지 새 프로세스로 확인한다.

CI는 components 변경 시 실행되어야 하며 기존 site-packages 경로를 보존한다.
테스트 bootstrap과 소스 위치 assertion을 새 위치에 맞추되, runtime 검증은
tests bootstrap 없이 별도로 수행한다. 기존 PYTHONPATH=plugins 단독 명령이
bootstrap으로 호환된다는 가정은 재현 결과 폐기했다. MAT-220이 별도
harness-maintenance worktree에서 두 QC 참조를 PYTHONPATH=components:plugins로
정합화한다. components 우선, plugins는 이동 전 코드 호환용이며 새 shim은 없다.

## 운영 불변식

일정, window, 공고/API 대상, 페이지 계획, task ID/graph, requestKey,
Pool, retries, timeout, mapping, trigger rule, XCom과 원문 전달을 변경하지 않는다.
MAT-203 실패 통지·최종 assertion과 MAT-125 spawn 정책을 보존한다.
실제 환경파일/키/원문은 읽거나 출력하지 않는다. 운영 DB migrate와 실 API 요청은 금지한다.

## 전체 구현 전략과 coding step 제안

한 coding step component-package-loading으로 구성한다. 파일 이동과 runtime
경로 연결은 하나의 로딩 계약이므로 깨진 중간 상태로 나누어 전달하지 않는다.

1. Git 추적 Python 파일을 내용 보존 이동한다. byte 단위 대조로 로직 변경이
   없음을 확인하고 pycache/임시 파일은 옮기지 않는다.
2. Compose 공통/init mount, import 환경, CI trigger/검증 경로를 함께 맞춘다.
3. 승인된 테스트 bootstrap/소스 경로 참조를 정합화하고 신규 로딩 경계 검증은
   tests/test_component_package_loading.py 승인 범위에서 수행한다.
4. focused 검증, 동일 환경 전후 측정과 conventions/self-audit을 수행한다.

예상 제품 변경은 Linear allowed_files에 한정한다. dags와 일반 모듈의 실행 로직,
무관한 formatting은 변경하지 않는다. 추가 변경 필요 시 원인과 범위를 먼저 보고한다.
대안인 plugins ignore 또는 설치형 package 대신, 새 이미지/의존성을 추가하지 않고
일반 코드와 plugin 책임을 분리하는 components + 명시적 import 경로를 선택한다.

## 검증 실행 경계

Python/Airflow 검증은 Airflow 3.2.1 일회성 컨테이너에서 수행한다.
네트워크 차단, 저장소 read-only mount, AIRFLOW_HOME=/tmp/airflow를 사용하며
SQLite metadata와 로그는 tmpfs에만 만든다. 기존 사용자 컨테이너는 변경하지 않는다.

Focused 명령 예시:

    docker run --rm --network none --read-only \
      --tmpfs /tmp:rw,exec,size=512m \
      -v "$PWD:/workspace:ro" -w /workspace \
      -e AIRFLOW_HOME=/tmp/airflow \
      -e AIRFLOW__CORE__LOAD_EXAMPLES=false \
      -e AIRFLOW__CORE__PLUGINS_FOLDER=/workspace/plugins \
      -e PYTHONPATH=/workspace/components \
      -e MATE_BACKEND_BASE_URL=http://backend.test \
      -e MATE_BACKEND_INGESTION_TOKEN=test-token \
      --entrypoint /bin/bash apache/airflow:3.2.1 -c \
      'airflow db migrate && python -m unittest tests.test_component_package_loading \
      tests.test_mat125_runtime_config \
      tests.test_nara_bid_notice_enrichment_dag \
      tests.test_mat203_operation_finalization'

Inspect full QC는 같은 격리 옵션의 /bin/bash -c 안에서 다음을 실행한다:

    airflow db migrate &&
    PYTHONPATH=/workspace/components python -m unittest discover -s tests -p 'test_*.py' &&
    PYTHONPATH=/workspace/components:/workspace/plugins python -m unittest discover -s tests -p 'test_*.py'

정적 검증은 git diff --check, 소스 내용 보존 및 경로 제한 대조를 포함한다.
기존 운영자용 quiet 명령은 docker compose --env-file .env config --quiet 이다.
이번 agent 실행에서는 실제 .env 대신 /dev/null과 dummy 환경으로 구성만 확인한다.

Plugin loader 전후 측정은 같은 이미지/진입점, 새 Python 프로세스에서 반복한다.
프로젝트 파일 탐색/실행과 중복 모듈 개수를 주 기준으로 보고하며 시간은 참고값이다.
tests bootstrap 없는 전체 DagBag와 spawn 자식 import를 별도로 확인해 테스트의
경로 보정이 실제 배포 문제를 숨기지 않게 한다. 세부 독립 테스트 전략은 test workflow에서
실제 diff를 보고 확정하며 구현 설명을 정답으로 취급하지 않는다.

## 전달·배포·되돌리기

패키지 이동과 해당 경로를 읽는 구성 변경을 함께 전달한다.
운영 반영 승인 후 scheduler, DAG processor, API server를 같은 revision과
components mount로 재생성해야 한다. 소스만 실시간 교체하지 않는다.
재생성 전 진행 중 task 처리와 유지보수 시점은 배포 담당과 별도로 확정한다.
Rollback은 패키지 위치와 Compose/CI 설정을 함께 되돌리는 PR 단위이며
데이터 삭제나 DB rollback을 요구하지 않는다. 이번 작업에서는 운영 배포하지 않는다.

## Inspect 인계 후보

실행 패키지 경로 및 같은 revision 서비스 재생성 안내의 장기 문서 영향은
inspect가 mate-docs 정책에 따라 판정한다. 여기서 갱신 여부를 확정하지 않는다.
