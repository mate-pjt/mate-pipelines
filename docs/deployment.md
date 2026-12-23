# 운영 Airflow 이미지

## 현재 단계와 책임

운영 이미지를 격리 검증한 뒤 main에서 게시하고, 활성화된 전용 runner에 digest만 전달한다.
기존 DAG schedule, task graph, window, retry, pagination, idempotency와 개발용
`docker-compose.yaml`은 바꾸지 않는다. VM 서비스·전용 runner·metadata DB·인증·안전한 교체는
인프라 저장소가 담당한다.

운영 Airflow는 **prod Backend만** 연결한다. 이미지 안에는 Backend 주소나 ingestion token, 나라장터 key를
넣지 않는다. 실행 설정은 인프라가 제공하며, 설정 검사는 실제 endpoint가 운영 환경인지 증명하는 연결 검사를
대신하지 않는다. Backend가 Airflow API token을 갱신하는 연동도 별도 확인이 필요하다.

## 이미지 구성

- 기반: `apache/airflow:3.2.1-python3.13`, multi-platform index digest
  `sha256:069285a766069fc32c6c3a6d6dafc3838936d8b9e71e9e2184126d96b2b8452a`.
- Airflow 3.2.1, standard provider 1.12.3, FAB provider 3.6.1, Postgres provider 6.6.3,
  psycopg2-binary 2.9.11을 기반 이미지에서 확인한다. build에서 추가 설치하지 않으며 `pip check`도 실행한다.
- `packaged`: root 소유의 읽기 전용 `/opt/mate/{dags,components,config,plugins}`와 runtime guard.
  수집 코드(`dags`, `components`)는 항상 마지막 레이어 하나에만 둔다.
- `verification`: 같은 packaged layer에 테스트·개발 구성·문서만 추가한다. 운영 배포 대상이 아니다.
- `runtime`: packaged layer만 사용하는 최종/default target. tests·개발 Compose·`.env.example`·CI 파일 없음.

쓰기 가능한 기본 `AIRFLOW_HOME=/opt/airflow`와 실행 코드 경로를 분리했다. 로그, metadata DB,
Fernet key, JWT signing key, 인증 설정의 수명은 인프라가 관리한다. 코드를 host에서 bind mount하지 않는다.
`PYTHONPATH`에는 `/opt/mate/components`, `/opt/mate/config`, 기반 이미지의 Python 3.13 site-packages를 유지한다.
일반 Python 모듈은 components에만 두고 plugins는 Airflow plugin 전용 경계로 유지한다.

### 코드만 바꾸기 위한 릴리스 폴더

`config/release_bundle.py`는 배포가 만든 릴리스 폴더를 Airflow의 코드 버전으로 읽는다. 이미지에 들어 있지만,
인프라 저장소가 Airflow bundle 설정으로 켜기 전에는 쓰지 않고 지금처럼 `/opt/mate/dags`를 읽는다.

- 릴리스 폴더 하나는 이미지의 `/opt/mate/dags`와 `/opt/mate/components` 내용을 한곳에 합친 것이다.
  `dags/.airflowignore`가 그 안의 `mate_pipelines` 패키지를 DAG 파일로 읽지 않게 한다.
- `current` 링크는 새 실행이 쓸 릴리스를 가리킨다. 이미 시작한 실행은 재시도까지 처음 릴리스를 쓴다.
  그래서 고친 코드는 새 실행부터 적용되고, 도는 실행이 쓰는 릴리스 폴더는 지우면 안 된다.
- 이 방식을 켤 때는 `PYTHONPATH`에서 `/opt/mate/components`를 뺀다. 남겨 두면 릴리스 폴더보다 먼저 읽혀
  새 코드가 적용되지 않는다. Airflow의 오래된 버전 자동 정리(`stale_bundle_cleanup_interval`)도 0으로 끈다.

`.dockerignore`는 정확한 파일 목록만 허용한다. 새 실행 코드/검증 파일은 이 목록도 갱신해야 한다.
디렉터리 전체 예외는 `.env`와 오래된 bytecode까지 보낼 수 있어 사용하지 않는다. 실제 `.env`, logs,
metadata DB, `.git`과 로컬 Python cache는 build context에서 제외한다.

## 기동 계약

`dumb-init → runtime guard → 공식 /entrypoint → airflow`의 exec 연결을 유지한다. 인자가 없으면
`version`만 실행하고 종료하므로 scheduler나 수집이 시작되지 않는다.

| 명시할 설정 | 역할 |
| --- | --- |
| `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` | Backend 업무 DB와 분리한 PostgreSQL metadata DB. 개발 기본 계정 조합/SQLite 거절 |
| `AIRFLOW__API_AUTH__JWT_SECRET` | 32자 이상의 명시적 API signing secret |
| `AIRFLOW__CORE__FERNET_KEY` | 유효한 Fernet key. 변경/유지는 metadata 수명과 함께 관리 |
| `AIRFLOW__CORE__AUTH_MANAGER` | 인프라에서 선정한 운영 Auth Manager. SimpleAuth/all-admins 거절 |
| `MATE_BACKEND_BASE_URL`, `MATE_BACKEND_INGESTION_TOKEN` | 서비스 기동 시 필요한 명시적 prod Backend 연결 설정 |
| `AIRFLOW__CORE__EXECUTION_API_SERVER_URL` | scheduler/task가 사용하는 내부 execution API 주소 |

현재 guard는 위 항목의 명시적 환경변수 주입을 받는다. 같은 키의 `_CMD`/`_SECRET` override는 검사와
실제 적용 값이 달라지지 않도록 거절한다. secret manager/file 사용 시 인프라가 접근 제한 아래 값을 해석해
주입해야 하며, 원문을 shell trace·로그·저장소에 남기지 않는다. 나라장터 key와 각 수집 옵션도 runtime 소유다.

LocalExecutor, example DAG 비활성화, 새 DAG 초기 paused 상태를 유지한다. scheduler에만 기존
`airflow_local_settings.py`의 `spawn` 정책을 적용하고 API server/dag-processor/admin 명령에는 적용하지 않는다.

`_AIRFLOW_DB_MIGRATE`, `_AIRFLOW_DB_UPGRADE`, `_AIRFLOW_WWW_USER_CREATE`, `_PIP_ADDITIONAL_REQUIREMENTS`는
비어 있지 않으면 거절한다. 공식 entrypoint에서는 문자열 `false`도 자동 작업을 일으킬 수 있기 때문이다.
metadata 변경은 인프라의 승인된 one-shot `db migrate` 명령으로 실행하고 종료 코드를 그대로 확인한다.
이미지 build 또는 서비스 기동의 부수효과로 migration/사용자 생성/패키지 설치를 수행하지 않는다.

## 로컬 격리 검증

다음은 이미지 패키징 검증이지 registry 게시나 운영 배포 명령이 아니다. build의 `RUN` 네트워크는 차단한다.
처음에는 고정 기반 이미지가 registry에서 다운로드될 수 있다. 운영과 같은 CPU 검증에는 `--platform linux/amd64`를
추가한다. Apple Silicon의 native arm64 결과를 운영 amd64 실행 결과라고 기록하지 않는다.

```bash
docker build --network=none --target verification -t mate-pipelines:verification .
docker build --network=none --target runtime -t mate-pipelines:runtime .
```

전체 QC는 verification target에서만 수행한다. host volume 없이 일회성 SQLite metadata DB를 tmpfs에 만들고
network none으로 외부 원천/Backend 접근을 차단한다. 이 QC에만 entrypoint를 override하며 운영 guard를 느슨하게
하는 별도 bypass 변수는 없다.

```bash
docker run --rm --pull never --network none --read-only \
  --tmpfs /tmp:rw,nosuid,size=1g --cap-drop ALL --security-opt no-new-privileges \
  -e AIRFLOW_HOME=/tmp/airflow \
  -e AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=sqlite:////tmp/airflow/airflow.db \
  -e MATE_RUNTIME_IMAGE_QC=1 \
  -e MATE_BACKEND_BASE_URL=http://backend.test \
  -e MATE_BACKEND_INGESTION_TOKEN=test-token \
  --entrypoint /bin/bash mate-pipelines:verification -euc \
  'airflow db migrate && python -m unittest discover -s tests -p "test_*.py" -q'
```

여기서 `backend.test`와 `test-token`은 접속하지 않는 합성 fixture다. 운영에서 test Backend를 사용한다는 의미가
아니다. 종료하면 컨테이너와 tmpfs DB는 제거된다. 실제 운영 DB, 개발 Compose volume은 건드리지 않는다.

## GitHub Actions 전달 계약

모든 PR과 main push에서 CI가 실행된다. PR은 GitHub-hosted runner에서만 실행하며 게시·VM 권한이 없다.
`ops/ci/verify_image.sh`는 linux/amd64의 verification/runtime target을 빌드한 뒤 격리 metadata DB에서
전체 unittest/DAG QC와 최종 runtime 권한·파일 검사를 수행한다. 모든 단계가 성공해야 다음으로 넘어간다.

원본 `mate-pjt/mate-pipelines` main push에서만 검증한 commit의 명시된 Git blob을 artifact로 전달한다.
게시 job은 같은 commit/run/검증 attempt, artifact ID, 파일 집합·해시·내용을 재확인한 뒤 GHCR에 게시한다.
이미지의 deployment identity는 재사용 tag가 아니라 publisher가 반환한 immutable digest다.
workflow action과 builder도 고정하며 packages:write는 게시 job에만 둔다.

- 이미지: `ghcr.io/mate-pjt/mate-pipelines@sha256:<64 lowercase hex>`
- 기본 off인 저장소 변수: `MATE_PIPELINES_DEPLOY_ENABLED`가 정확히 `true`일 때만 CD 진입
- 전용 runner label: `mate-pipelines-deploy`
- 유일한 배포 명령: `sudo -n -- /usr/local/sbin/mate-deploy-pipelines <digest-ref>`

배포 job은 checkout/build/Docker 직접 접근을 하지 않는다. 진행 중인 배포를 새 push로 취소하지 않고
고정 그룹으로 직렬화하며, 배포 명령의 실패 코드를 보존한다. DAG unpause/실제 원천 수집은 실행하지 않는다.
배포 변수가 꺼진 상태에서도 main image 게시까지는 수행한다. 검증 실패 시 게시와 배포 모두 시작되지 않는다.

## 배포 전 남은 gate

운영 Auth Manager/계정, metadata DB 백업과 migration, log/key 보존, 전용 runner 권한, 실제 prod Backend 연동,
서비스 health와 중단/복구는 MAT-244에서 확인한다. 진행 중인 수집을 강제 종료하지 않고 안전한 idle이 아니면
배포를 보류한다. 새 DAG가 paused라는 사실만으로 API trigger 유입이나 기존 run 중단이 안전하다고 판단하지 않는다.
현재 이미지 검증만으로 DAG를 unpause하거나 실제 수집을 활성화하지 않는다.
