# MAT-203 통합 수집 실패 종료 설계

status: approved
readiness: ready
active_track: MAT-203-operation-finalization
linear_issue: MAT-203
repository: mate-pipelines
parent_issue: none
workflow: design
phase: approved
baseline: d87fd67e6fd2bd77fc40106e8b47257007d0f94b
branch: codex/MAT-203-operation-finalization

## 범위 원천과 승인 경계

실행 계약의 원천은 [MAT-203](https://linear.app/mate-pjt/issue/MAT-203)이다.
goal, done_when, non_goals, allowed_files, risk_checks, validation_commands,
dependency는 이 문서에 별도의 범위 원천으로 복제하지 않는다.
사용자는 Backend 변경 없는 연결 보완, 독립 형제 수집 유지, 제한된 실패 통지
재시도와 복구 후 통지 task 단독 재실행 정책을 승인했다.
사용자는 Linear에 반영한 최종 계약 대조표를 확인하고 구현 단계 인계를 승인했다.
이 승인은 구현 단계의 전체 전략·각 coding step 승인 또는 배포 승인을 대체하지 않는다.
이 문서는 issue 전용 설계 산출물이며 진행 이력은 Linear에 기록한다.

## 데이터 흐름과 책임

기존 공고 목록 수집 완료 뒤 면허제한·참가가능지역·구매품목을 실행하는 DAG를
유지한다. 공고별 페이지와 독립 형제 수집의 병렬성은 유지한다.
나라장터 호출, 원문 전달, Backend 정규화와 저장은 기존 경계를 그대로 사용한다.

각 operation의 필수 수집/전달/완료대기/완료 task가 끝난 뒤 최종 상태를 관찰하고
정상 종료, 직접 실패, 선행 실패로 인한 미실행, 판정 불가를 구분한다.
실제 실패가 확인된 operation만 기존 Backend failure API로 보고한다.
미확인 상태는 성공으로 추정하지 않고 진단 가능한 Airflow 실패로 남긴다.

- DAG/flow: 필수 노드와 finalizer 의존 관계, retry, trigger rule, 결과 assertion.
- operation_finalization.py 후보: operation별 판정과 안전한 종료 통지의 재사용 코드.
  명시적 operation 정의만 다루며 범용 workflow 엔진을 만들지 않는다.
- 기존 Backend client: 요청/응답 검증과 HTTP 오류 분류를 재사용한다.
- Backend: terminal 보존, 멱등 종료, 의존 후속 항목과 Run 상태 확정을 소유한다.

## Task 설계 방향

수집 결과 판정 → 필요 시 실패 통지 → 수집 결과 assertion을 논리적으로 분리한다.
실패 통지 성공은 수집 성공이 아니다. 성공한 all_done leaf가 원래 실패를 숨기는
구조를 허용하지 않는다. 정확한 task ID와 노드 조합은 implement 전략에서 제시한다.

공고 종료 관찰/통지 노드가 자식 finalizer보다 먼저 끝나게 연결한다. 공고 실패로
자식이 실행되지 않은 경우 자식을 직접 실패 원인으로 보고하지 않는다.
Backend predecessor 규칙에 어긋나는 자식 failure 호출을 방지한다.
독립적인 면허 실패가 지역·구매품목 수집에 새 의존 관계를 만들지 않는다.

필수 mapped instance의 실패는 일부 성공 또는 zero-length mapping의 skip에
가려지지 않아야 한다. Airflow 3.2.1 task-state 조회의 실제 반환 형태와 map index
보존 여부를 implement에서 확인하고 상태 관찰 방법을 선택한다.
모든 skip을 실패 또는 정상으로 일괄 간주하지 않는다.
구매품목의 기존 finalizer도 선행 실패 시나리오에서 함께 대조한다.

## 외부·Backend 계약

기존 endpoint:

```text
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/{operation}/failure
```

안전한 요청 예시(실제 환경값/원문 아님, 오류 코드 명칭은 implement에서 확정):

```json
{"errorCode":"PIPELINE_OPERATION_FAILED","errorMessage":"Required collection task failed"}
```

응답 예시(형태 설명용, runStatus는 형제 작업 상태에 따라 달라짐):

```json
{
  "collectionRunId": 123,
  "operation": "LICENSE_LIMIT",
  "operationStatus": "FAILED",
  "runStatus": "RUNNING",
  "duplicate": false,
  "skippedOperations": [],
  "abortedOperations": []
}
```

Pipelines가 Backend 결과를 재계산하지 않는다. terminal 요청은 duplicate=true와
기존 결과를 반환할 수 있으므로 operationStatus=FAILED만 허용한다고 가정하지 않는다.
NaraCollectionRunOperationSequence상 공고만 면허·지역·구매품목의 직접 선행이다.
기초금액·개찰 결과는 이번 통합 DAG 밖에서 기존 동작을 유지한다.
Backend의 ABORTED 기록은 진행 중인 프로세스나 HTTP 호출을 강제로 취소한다는 뜻이
아니다. 이미 접수된 데이터의 삭제나 상태 강제 초기화는 하지 않는다.

## Retry·부분 실패·복구

기존 수집 schedule/window/Pool/retry/requestKey는 변경하지 않는다.
신규 통지 task에는 유한 retry와 timeout을 명시한다. 횟수와 지연은 implement
전략 승인 항목으로 제시한다. 기존 execute_remote_call의 retryable 분류를 재사용한다.
무한 재시도나 통지 중 나라장터 재호출은 금지한다.

통지 성공과 수집 실패 assertion을 구분하여, 의도적인 assertion 실패 때문에
통지 task 자체가 다시 실패하는 형태를 피한다. 최종 DagRun은 실제 수집 실패를 나타낸다.
Backend가 완료를 기록하고 complete 응답만 유실한 경우에도 완료 결과를 보존하고
Airflow 수송 오류와 Backend 확정 결과를 따로 설명한다.

통지 재시도 소진 후 Backend 복구 시 동일 DagRun의 통지 task만 선택해 재실행한다.
원문 수집 또는 전체 upstream/downstream clear를 복구 절차로 안내하지 않는다.
최종 수집 결과는 실패로 유지될 수 있다. 통지 성공은 해당 task와 Backend로 확인한다.
필요한 XCom/식별자는 통지 복구가 끝날 때까지 보존되어야 한다.

Run 생성 전 실패 또는 생성 응답 유실/XCom 부재로 Run ID를 확보하지 못한 경우에는
종료 통지를 보장할 수 없다. ID 추측·새 Run 생성을 하지 않고 기존 생성 요청의
멱등성과 안전한 진단 근거를 확인하도록 남긴다. 상시 sweeper는 별도다.
Airflow 전체 중단과 장기간 Backend 장애에서 즉시 terminal 수렴은 보장하지 않는다.

## 내부 coding steps (구현 전 전략 승인 필요)

1. failure-classification: 필수/선택/mapped/선행 실패 상태 판정과 표 기반 단위 검증.
2. failure-notification-wiring: 공고·면허·지역 종료 연결, 구매품목 선행 종료 정합성,
   bounded 통지 retry와 독립 최종 결과 assertion.
3. failure-recovery-validation: Airflow 3.2.1 상태 전이, 통지 유실·회복, 중복·경합,
   정상 empty·형제 독립성 검증 및 self-audit 인계.

각 step 상세 전략을 합의하고 focused validation 뒤 다음 step으로 넘어간다.
Backend 변경이 필요하다는 증거가 나오면 범위를 몰래 넓히지 않고 별도 논의한다.

## 검증과 conventions 대조

설정 정적 검증이 필요할 때에는 `docker compose --env-file .env config --quiet`를 사용해 해석된 환경값을 출력하지 않는다.

모듈/명령은 Linear 계약을 따른다. unit fixture만으로 실제 DagRun 상태나 Backend
원자성까지 검증됐다고 하지 않는다. 실제 Airflow 3.2.1 격리 환경에서 leaf 상태,
mapped 실패, zero-length skip, finalizer 재실행을 확인한다.
기존 Backend 연동 검증은 test workflow에서 환경과 권한을 확인한 뒤 수행한다.
참조 Backend repository의 임의 build/test/DB 초기화는 하지 않는다.

| 경계 | 설계 대조 | 근거 / 구현 검증 요구 |
| --- | --- | --- |
| Backend 소유권 | PASS (정적) | client.py failure 함수와 Backend failOperation/Sequence 재사용 |
| DAG import / 책임 | 설계 적합, 실행 검증 대기 | finalization 모듈 top-level I/O 금지, DAG QC |
| retry / 멱등 / 부분 성공 | 설계 적합, 실행 검증 대기 | 같은 Run/operation, terminal 보존·응답 유실 |
| silent failure | 기존 결함, 구현 검증 대기 | all_done 성공으로 실패가 가려지지 않는 leaf 증거 |
| secret / resource | 설계 적합, 실행 검증 대기 | 기존 안전한 로그/클라이언트, 유한 retry |
| standalone merge / rollback | 설계 적합 | 기존 API 호환, 다른 repo/배포 변경 없음 |

실행 증거가 없는 행은 구현 PASS가 아니다. Inspect는 격리 metadata DB 기반
전체 unittest/DAG QC를 수행한다. 운영 metadata DB migrate/삭제는 금지한다.
롤백은 해당 코드 변경을 되돌리는 PR과 정상 배포 절차로 수행하며 데이터를 삭제하지 않는다.

## 후속 인계

- plugin 패키지 분리·import 비용 개선은 독립 후속 설계/PR이다.
- MAT-203에서 이미지/환경변수/API 계약은 변경하지 않는다.
- 장기 runtime 문서의 실패 전파·수동 통지 복구 갱신 필요성은 Inspect가 판정한다.
- commit/push/PR/배포는 별도 승인 전 수행하지 않는다.
