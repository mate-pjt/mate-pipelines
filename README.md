# mate-pipelines

Mate 서비스의 Airflow 데이터 파이프라인 저장소다.

## 초기 범위

- 나라장터 입찰공고 원본 payload를 수집한다.
- 수집한 raw JSON batch를 `mate-backend` 내부 수집 API로 전달한다.
- orchestration, retry, backfill 책임을 Spring Boot API 서버 밖에서 관리한다.

## Codex 하네스

이 저장소는 파이프라인 작업 전용 Codex 하네스를 사용한다.

```bash
.agents/bin/workflow design
.agents/bin/workflow implement
.agents/bin/workflow test
.agents/bin/workflow review
.agents/bin/workflow inspect
```

이 하네스는 `mate-backend`와 의도적으로 다르다. Airflow DAG 안전성, retry/idempotency, source payload 보존, backend ingestion 경계, pipeline test를 중심으로 작업을 제어한다.

## Airflow 학습 모드

Airflow는 면접과 실제 운영을 위한 학습 대상이기도 하다. Airflow를 공부하거나 설명할 때는 [docs/study-method.md](docs/study-method.md)를 따른다.

학습 모드에서는 assistant가 아키텍처, 내부 동작, 명령어, 예상 결과, Mate 프로젝트 적용 방식, 면접 답변 포인트를 설명한다. 사용자는 설치, 설정, Airflow UI 확인, DAG trigger, 로컬 명령 실행을 직접 수행한다.

## 로컬 Airflow

운영용 이미지 패키징과 기동 설정은 [docs/deployment.md](docs/deployment.md)를 참고한다.
운영 이미지는 DAG·components·config·plugins를 같은 revision으로 포함하며, 아래 개발 Compose와 분리한다.
운영 대상은 prod Backend뿐이고, 이미지 검증이 실제 수집이나 VM 배포를 활성화하지 않는다.

로컬 Airflow는 Docker Compose로 실행한다. 이 구성은 로컬 학습과 개발용이며 운영용 구성이 아니다.

로컬 stack은 다음 서비스로 구성된다.

- `airflow-postgres`: Airflow metadata DB. Mate 서비스 DB와 역할이 다르다.
- `airflow-init`: Airflow DB migration과 로컬 폴더 권한 설정을 위한 1회성 초기화 서비스다.
- `airflow-api-server`: `localhost:8081`로 노출되는 Airflow UI/API 서버다.
- `airflow-scheduler`: DAG run과 task 실행을 스케줄링한다.
- `airflow-dag-processor`: `dags/` 아래 DAG 파일을 파싱한다.

### 1. 로컬 환경 파일 생성

```bash
cp .env.example .env
```

이 명령은 로컬 개발용 기본값을 `.env`로 복사한다. `.env.example`은 템플릿이고, 실제 로컬 설정값은 `.env`에 넣는다.

### 2. Compose 설정 검증

```bash
docker compose --env-file .env config --quiet
```

컨테이너를 띄우기 전에 `docker-compose.yaml`과 `.env`가 정상적으로 해석되는지 확인한다.

### 3. Airflow 시작

```bash
docker compose --env-file .env up
```

Airflow UI는 다음 주소에서 확인한다.

```text
http://localhost:8081
```

이 로컬 구성의 Airflow 3는 기본적으로 Simple auth manager를 사용한다. 컨테이너가 시작될 때 API server 로그에 로컬 admin password가 출력된다.

로컬 admin 로그인 정보를 확인하려면 API server 로그를 본다.

```bash
docker compose --env-file .env logs airflow-api-server
```

`admin` 사용자 password를 안내하는 로그를 찾으면 된다. 이 password는 로컬 개발 전용이다.

### 4. Airflow 중지

```bash
docker compose --env-file .env down
```

컨테이너는 중지하지만 Airflow metadata DB volume은 유지한다.

로컬 Airflow metadata DB까지 삭제하려면 다음 명령을 사용한다.

```bash
docker compose --env-file .env down --volumes
```

`--volumes`는 로컬 Airflow 상태를 의도적으로 초기화할 때만 사용한다.

## 나라장터 입찰공고 로컬 실행 Runbook

나라장터 입찰공고의 주요 수집 경로는 다음 DAG로 구성된다.

- `nara_bid_backfill_sync`: 과거/전체 데이터 수집용 수동 backfill DAG.
- `nara_bid_notice_enrichment_sync`: 공사·물품·용역의 등록·변경 공고 전체 페이지와 후속 보강 정보를 수집하는 30분 운영 DAG.
- `nara_bid_notice_license_limit_target_sync`: Backend가 선정한 공고의 면허제한 정보를 보충하는 target DAG.
- `nara_bid_notice_purchase_item_manual`: Backend가 접수한 관리자 요청으로 물품·용역 구매품목을 즉시 재수집하는 수동 DAG.

`.env` 설정, backend 실행 전제, Airflow DAG 확인, 수동 DAG 실행 예시, 자주 나는 오류는 [docs/nara-local-runbook.md](docs/nara-local-runbook.md)에 자세히 정리되어 있다.
