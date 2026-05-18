# Mate Pipelines Study Method

이 문서는 Airflow와 데이터 파이프라인을 공부할 때 사용하는 학습 방식이다. 목표는 단순히 명령어를 따라 치는 것이 아니라, 사용자가 직접 구조를 이해하고 스스로 설명할 수 있게 만드는 것이다.

## 1. 기본 원칙

새 개념은 항상 다음 순서로 학습한다.

```text
1. 전체 그림
2. 구성요소 위치
3. 낮은 수준의 동작 원리
4. 코드 레벨 예시
5. 우리 프로젝트 적용 방식
6. 면접 답변 포인트
7. 이해 확인 질문
```

## 2. 설명 방식

### 전체 그림 먼저

말로만 설명하지 않는다. Airflow, Worker, Executor, Broker, Metadata DB처럼 구성요소가 여러 개인 주제는 먼저 도식화한다.

예:

```mermaid
flowchart LR
    Scheduler["Airflow Scheduler"] --> Executor["Executor"]
    Executor --> Worker["Worker"]
    Worker --> DB[("Metadata DB")]
```

### 사람 말 설명

영어 용어나 함수명만 나열하지 않는다. 반드시 괄호나 설명을 붙인다.

예:

```text
LocalExecutor
- Airflow task를 같은 서버/컨테이너 환경에서 실행하는 방식
- Redis나 RabbitMQ 같은 외부 broker를 쓰지 않는다
```

### 코드 레벨 예시

개념이 추상적이면 반드시 간단한 코드로 바꿔서 본다.

예:

```python
@task
def fetch_nara_bid_list():
    ...
```

이 코드는 Airflow Worker가 실행하는 task 함수이지, 사용자가 직접 작성하는 worker loop가 아니다.

### 낮은 수준의 원리

필요하면 OS, 네트워크, queue, socket, blocking I/O까지 내려가서 설명한다.

예:

```text
Worker가 broker message를 기다릴 때 CPU를 계속 쓰는 busy waiting이 아니다.
socket read 또는 broker client의 blocking call에서 대기하고,
데이터가 도착하면 커널이 해당 thread를 runnable 상태로 깨운다.
```

## 3. Airflow 학습 규칙

Airflow는 다음 질문에 답할 수 있을 때 다음 단계로 넘어간다.

- 이 구성요소가 왜 필요한가?
- 이 구성요소는 어떤 프로세스/컨테이너/DB에 존재하는가?
- 내가 직접 작성하는 코드와 Airflow가 내부적으로 해주는 일은 무엇이 다른가?
- 이 구조가 우리 서비스의 나라장터 수집 흐름에서 어디에 쓰이는가?
- 면접에서 물어보면 한 문단으로 설명할 수 있는가?

## 4. 우리 프로젝트 기준 학습 범위

### 1단계. 로컬 Airflow 실행

- Docker Compose로 Airflow 실행
- `webserver`, `scheduler`, `metadata DB` 역할 이해
- `dags`, `logs`, `plugins`, `config` mount 이해

### 2단계. DAG와 Task

- DAG는 전체 작업 흐름
- Task는 DAG 안의 한 단계
- Task Instance는 특정 실행 회차의 task
- Worker/Executor가 실제로 실행하는 단위는 Task Instance

### 3단계. Executor

- LocalExecutor
- CeleryExecutor
- Worker
- Redis/RabbitMQ broker
- Queue, blocking I/O, polling, subscribe/push 차이

### 4단계. 운영 기능

- schedule
- retry
- timeout
- backfill
- clear
- manual run
- task log
- metadata DB

### 5단계. Mate 서비스 연결

- 나라장터 API 호출
- 원본 JSON batch 생성
- Spring internal API 호출
- requestKey로 idempotency 보장
- 실패/재시도/중복 처리 이해

### 6단계. 후속 확장

- 공고 상세 수집
- 기초금액/면허/참가가능지역 보강
- 첨부파일 metadata 수집
- 텍스트 추출
- AI 자격조건 파싱
- CeleryExecutor 또는 별도 worker 확장

## 5. 이해 확인 방식

각 중요한 주제 뒤에는 3~5개의 질문을 던진다. 사용자가 답하면, 답변을 기준으로 부족한 부분을 다시 설명한다.

예:

```text
1. Scheduler와 Executor는 역할이 어떻게 다른가?
2. Worker가 실행하는 단위는 DAG인가 Task Instance인가?
3. Redis의 BLPOP이 busy waiting이 아닌 이유는 무엇인가?
```

## 6. 금지하는 학습 방식

- 명령어만 던지고 넘어가지 않는다.
- 공식 예제 코드를 복사만 하지 않는다.
- 용어를 정의하지 않고 사용하지 않는다.
- 그림 없이 복잡한 아키텍처를 설명하지 않는다.
- 사용자가 이해했는지 확인하지 않고 다음 단계로 넘어가지 않는다.

## 7. 진행 약속

Airflow는 사용자가 직접 실행한다. Assistant는 대신 설치하거나 대신 실행하지 않고, 다음 역할을 맡는다.

- 명령어의 의미 설명
- 예상 결과 설명
- 오류 원인 진단
- 다음 단계 안내
- 우리 서비스 적용 방식 연결
- 면접 답변 형태로 정리

사용자가 직접 맡는 것:

- Airflow 설치/초기화 명령 실행
- Docker Compose 실행
- Airflow UI 접속과 화면 확인
- DAG 수동 실행
- task log 확인
- DB 저장 결과 확인
- 오류 로그 공유

Assistant가 대신 하지 않는 것:

- 사용자의 명시적 요청 없이 Airflow를 대신 설치하지 않는다.
- 사용자의 명시적 요청 없이 DAG를 대신 실행하지 않는다.
- 사용자의 명시적 요청 없이 로컬 Airflow 설정을 대신 변경하지 않는다.

## 8. Mate 진행 방식

Airflow 학습과 Mate 파이프라인 구현은 다음 순서로 연결한다.

```text
1. 개념 이해
2. 로우 레벨 동작 원리 이해
3. 작은 예시 코드 이해
4. 사용자가 직접 로컬에서 실행
5. 실행 결과와 로그를 함께 해석
6. Mate 나라장터 수집 흐름에 적용
7. 면접 답변으로 정리
```

구현 에이전트가 코드를 작성하더라도, 학습 세션에서는 사용자가 직접 실행하고 설명할 수 있어야 한다. 목표는 "돌아가는 DAG"뿐 아니라 "왜 그렇게 돌아가는지 설명 가능한 상태"다.
