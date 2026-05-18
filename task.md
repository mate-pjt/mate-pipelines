# 나라장터 입찰공고 파이프라인 구현 작업표

원본 설계안: `implementation_plan.md`
설계 승인: `nara-bid-source-plan`
구현 조각 승인: `nara-implementation-slices`

이 문서는 내가 대신 구현하기 위한 목록이 아니다. 사용자가 직접 코드를 치면서 구현할 수 있도록, 각 조각의 목표와 순서, 확인 지점을 정리한 작업표다.

## Slice 1. 로컬 Airflow 실행 뼈대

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

## Slice 2. DAG 뼈대

- 유형: AFK
- 선행 조건: Slice 1
- 목표: 외부 API 호출 없이 import 가능한 `daily_nara_bid_sync` DAG 뼈대를 만든다.
- 확인 가능해지는 것:
  - DAG 파일이 정상 import된다.
  - Airflow UI에 DAG가 보인다.
  - 기대한 task ID와 의존성 구조가 보인다.
- 주로 건드릴 파일:
  - `dags/daily_nara_bid_sync.py`
- 테스트 workflow에 넘길 확인 포인트:
  - DAG import test.
  - DAG shape test.
  - module import 시점에 네트워크 호출이 없다는 확인.

## Slice 3. 조회 기간과 요청 키 모듈

- 유형: AFK
- 선행 조건: Slice 2
- 목표: KST 기준 조회 기간과 안정적인 `requestKey`를 만드는 순수 Python 함수를 추가한다.
- 확인 가능해지는 것:
  - 같은 logical date, operation, page, row count는 같은 `requestKey`를 만든다.
  - 날짜나 page가 달라지면 다른 `requestKey`가 만들어진다.
- 주로 건드릴 파일:
  - `plugins/mate_pipelines/nara/window.py`
  - `plugins/mate_pipelines/nara/keys.py`
  - 필요한 package `__init__.py`
- 테스트 workflow에 넘길 확인 포인트:
  - 조회 기간 formatting test.
  - 안정적인 request key test.
  - page/date 변경 시 key가 달라지는지 확인.

## Slice 4. 나라장터 API client

- 유형: AFK
- 선행 조건: Slice 3
- 목표: 나라장터 공사 입찰공고 목록 API를 한 page 호출하는 작은 client를 만든다.
- 확인 가능해지는 것:
  - client가 명시적인 request parameter를 만든다.
  - client가 명시적인 timeout을 사용한다.
  - 재시도 가능한 실패가 예외로 드러난다.
  - 원본 JSON 응답이 보존된다.
- 주로 건드릴 파일:
  - `plugins/mate_pipelines/nara/client.py`
  - 필요하면 공통 config 모듈
- 테스트 workflow에 넘길 확인 포인트:
  - 성공 응답 mock test.
  - timeout mock test.
  - API error response mock test.
  - 빈 page 처리 확인.

## Slice 5. Backend ingestion client

- 유형: AFK
- 선행 조건: Slice 3
- 목표: raw payload batch를 `mate-backend` internal ingestion API로 보내는 client를 만든다.
- 확인 가능해지는 것:
  - accepted 응답과 duplicate 응답을 성공으로 처리한다.
  - backend rejection과 timeout은 task failure로 드러난다.
- 주로 건드릴 파일:
  - `plugins/mate_pipelines/backend/client.py`
  - 필요하면 공통 config 모듈
- 테스트 workflow에 넘길 확인 포인트:
  - accepted response test.
  - duplicate response test.
  - backend `4xx`/`5xx` 동작 확인.
  - timeout test.

## Slice 6. 최소 end-to-end DAG 연결

- 유형: HITL
- 선행 조건: Slice 2, Slice 3, Slice 4, Slice 5
- 목표: 조회 기간, 나라장터 client, payload wrapping, backend ingestion을 DAG에 연결한다.
- 확인 가능해지는 것:
  - 수동 DAG run으로 작은 날짜/page 범위를 수집하고 raw payload를 backend로 넘길 수 있다.
  - backend 실패가 Airflow task 실패로 명확히 드러난다.
- 주로 건드릴 파일:
  - `dags/daily_nara_bid_sync.py`
  - `plugins/mate_pipelines/nara/*`
  - `plugins/mate_pipelines/backend/*`
- 테스트 workflow에 넘길 확인 포인트:
  - DAG task dependency test.
  - mocked end-to-end task function test.
  - backend failure propagation test.

## Slice 7. 로컬 실행 runbook

- 유형: HITL
- 선행 조건: Slice 6
- 목표: backend 실행, Airflow 실행, manual DAG trigger, DB 확인 과정을 사용자가 직접 따라할 수 있게 문서화한다.
- 확인 가능해지는 것:
  - 사용자가 문서만 보고 각 명령의 의미를 이해하면서 실행할 수 있다.
  - 자주 나는 로컬 설정 오류를 1차로 점검할 수 있다.
- 주로 건드릴 파일:
  - `README.md`
  - `docs/study-method.md` 또는 별도 runbook 문서
- 테스트 workflow에 넘길 확인 포인트:
  - 깨끗한 환경에서 setup walkthrough.
  - 흔한 오류 checklist.
