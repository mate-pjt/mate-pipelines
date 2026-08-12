# MAT-68 공고 개찰·낙찰 결과 원문 수집

```yaml
active_track: MAT-68-bid-result-collection
linear_issue: MAT-68
repository: mate-pipelines
workflow: implement
status: approved
readiness: ready
depends_on:
  - MAT-67
approved_scope:
  - scheduled-bid-result-sync
  - manual-bid-result-backfill
  - shared-result-collection-runtime
  - preliminary-price-detail-history
```

## 0. 현재 승인된 결정

### 0.1 정기 운영

- `nara_bid_result_sync`를 기존 30분 공고 수집 DAG와 분리한다.
- 기본 schedule은 5분 주기다.
- Backend가 `nextCheckAt`을 기준으로 원자적으로 선택하고 Run별로 확정한 due
  target만 처리한다.
- 대상이 없으면 나라장터 결과 API를 호출하지 않고 정상 종료한다.
- 대상별 개찰·낙찰 원문은 Backend의 Source Payload와 공통 Processing Job
  경계를 통해 저장·처리한다.

### 0.2 과거 데이터와 대규모 누락 복구

- `nara_bid_result_backfill`을 별도의 수동 DAG로 둔다.
- 운영자가 날짜 범위를 지정하며 상시 schedule과 Airflow `catchup`은 사용하지
  않는다.
- Window와 pagination으로 결과를 발견한다.
- 전체 투찰업체 순위처럼 공고번호 기반 호출이 필요한 데이터는 발견 결과를
  bounded target 작업으로 변환한다.
- 긴 범위는 최근 기간부터 작은 구간으로 나누어 단계적으로 실행한다.

### 0.3 공통화

- 두 DAG는 대상 발견 방식만 다르게 유지한다.
- 나라장터 client, 원문 envelope, requestKey, Backend 전송, readiness/complete,
  오류 분류와 구조화 로그를 재사용한다.
- 정기 수집과 Backfill이 서로 다른 Backend 저장 체계를 만들지 않는다.
- 원문 JSON은 XCom에 저장하지 않는다.
- 모든 나라장터 HTTP Task는 공용 `nara_api` Pool을 사용한다.

### 0.4 Backend 처리 단위와 재확인

- Collection Run operation은 `BID_RESULT` 하나만 사용한다.
- 하나의 operation과 공통 Processing Job payload type은 모두 `BID_RESULT`를 사용한다.
  실제 원천 호출과 처리 분기는 Source Payload의 `sourceOperation`으로 다음 책임을
  구분한다.
  - 개찰 결과 요약
  - 참여업체 전체 순위
  - 최종 낙찰자
  - 유찰 상세
  - 재입찰 상세
  - 복수예비가격 상세
- 최종 낙찰자 API의 정상 0건은 Job 실패가 아니다.
- 개찰 결과가 처리됐지만 최종 낙찰자가 아직 없으면 Backend가 공고 결과 상태를
  `AWARD_PENDING`으로 저장하고 `nextCheckAt`을 계산한다.
- 현재 Run은 이번 확인에서 접수된 원문 Job이 모두 terminal이면 완료한다. 최종낙찰
  공개까지 같은 Run과 Sensor를 무기한 유지하지 않는다.
- 다음 `nara_bid_result_sync` 실행에서 `nextCheckAt`이 된 공고를 새 Run의 target으로
  다시 선택한다.
- 실제 HTTP 실패나 원천 응답 계약 위반만 해당 원천 Job 또는 target 호출 실패로
  처리한다.

### 0.5 target Task와 재확인 정책

- 정기 Snapshot target은 Mate 공고 한 행을 기준으로 한다.
- Airflow는 공고 target마다 `sync_bid_result_target` mapped Task 하나를 실행한다.
- 해당 Task 안에서 개찰 요약을 먼저 조회하고, 발견한 결과에 필요한 순위·최종낙찰·
  유찰·재입찰 API를 순서대로 호출한다.
- 업무 유형별 복수예비가격 API는 입찰분류나 재입찰번호를 요청 조건으로 받지 않으므로
  결과 실행마다 호출하지 않는다. 공고 target에서 한 번 호출하고 모든 page를 수집한 뒤
  Backend가 각 결과 실행에 연결한다.
- Airflow Task가 하나여도 Backend Processing Job은 원천 종류별로 분리된다.
- 나라장터 원문은 호출 직후 Backend에 전달하며 routing을 위해 원문 JSON을 XCom에
  넣지 않는다.

업무 결과와 자동 재확인 수명은 서로 다른 상태로 관리한다.

```text
resultStatus
= NOT_PUBLISHED | OPENED | AWARD_PENDING | AWARDED | UNSUCCESSFUL | REBID

recheckStatus
= ACTIVE | EXHAUSTED | COMPLETED
```

`EXHAUSTED`는 나라장터 호출 실패나 업무 실패가 아니다. 정해진 기간 동안 자동
확인을 마쳤지만 결과가 공개되지 않은 운영 상태다.

#### 개찰 결과 미공개

| 개찰 예정시각 기준 경과 | 다음 확인 간격 |
|---|---|
| 첫 확인 | 10분 후 |
| 10분 이후부터 2시간까지 | 10분 |
| 2시간 초과부터 3일까지 | 1시간 |
| 4일차부터 7일까지 | 6시간 |
| 8일차부터 30일까지 | 1일 |
| 30일 초과 | `EXHAUSTED`, `nextCheckAt=null` |

#### 개찰 완료 후 최종낙찰 대기

- `resultStatus=AWARD_PENDING`, `recheckStatus=ACTIVE`로 유지한다.
- 실제 개찰일 기준 하루 간격으로 최종낙찰자 API를 확인한다.
- 실제 개찰일 기준 최대 90일까지 확인한다.
- 90일 이후에도 최종낙찰자가 없으면
  `resultStatus=AWARD_PENDING`, `recheckStatus=EXHAUSTED`,
  `nextCheckAt=null`로 종료한다.

#### 즉시 또는 새 일정 종료·재개

- 최종낙찰 완료는 `AWARDED + COMPLETED`로 자동 재확인을 종료한다.
- 공고 취소는 자동 재확인을 종료한다.
- 유찰 확정은 해당 결과 실행을 종료한다.
- 재입찰이면 나라장터가 제공한 새 개찰시각을 기준으로 10분 후 첫 확인을 예약하고
  같은 공고 target의 새 실행 결과를 확인한다.
- 재확인 구간과 간격은 코드 상수가 아니라 Backend 설정값으로 관리한다. Pipeline은
  계산하지 않고 Backend가 반환한 due target만 실행한다.

### 0.6 복수 입찰분류와 재입찰 이력

2026-08-11 공식 `ScsbidInfoService` 직접 호출에서 한 공고·차수에 여러
`bidClsfcNo`가 존재하고 각 분류의 상태와 1순위 업체가 서로 다른 사례를 확인했다.

```text
R26BK01645359 / ord=001
-> bidClsfcNo 4, 5, 6, 7, 8
-> 분류마다 참가업체 수와 1순위 업체가 다름

R26BK01649062 / ord=000
-> bidClsfcNo 1..46
-> 일부 분류는 개찰완료, 일부 분류는 유찰
```

따라서 Pipeline은 공고 요약 응답에서 결과 한 건만 선택하지 않는다.

- Snapshot target은 Mate 공고 한 행인 `bidNoticeId` 기준을 유지한다.
- 하나의 target에서 현재 공고차수와 일치하는 모든 `bidClsfcNo`를 발견한다.
- 결과 실행의 자연 식별자는 다음 네 값이다.

```text
bidNtceNo + bidNtceOrd + bidClsfcNo + rbidNo
```

- 같은 입찰분류의 과거 `rbidNo` 원문과 세부 결과도 버리지 않고 수집한다.
- Backend는 과거 재입찰 회차를 보존한다.
- 사용자 기본 조회는 입찰분류별 가장 최신 `rbidNo` 결과를 모두 반환한다.
- 동일 공고 안에서 분류별 상태가 다를 수 있으므로 Pipeline이 공고 전체를 하나의
  결과 상태로 축약하지 않는다.
- 최종낙찰자 응답도 여러 입찰분류 결과를 포함할 수 있으므로 모든 item을 원문으로
  보존하고 Backend가 실행 식별자별로 정규화한다.

Backend 저장과 공개 조회 계약은 다음으로 확정한다.

```text
Backend 저장 단위
= bid_notice_id + bid_clsfc_no + rbid_no

원천 결과 식별 단위
= bidNtceNo + bidNtceOrd + bidClsfcNo + rbidNo
```

- 공고 전체에서 대표 결과 한 건으로 평탄화하지 않는다.
- 공고 목록은 기존처럼 공고 한 건을 한 행으로 유지한다.
- 기본 공개 API는 입찰분류별 가장 최신 `rbidNo` 결과를 `results` 배열로 반환한다.
- 이전 `rbidNo`는 보존하되 기본 응답에서 제외하고 후속 이력 조회로 확장할 수 있게
  한다.
- 입찰분류가 하나이면 Frontend가 기존 단일 결과처럼 표현할 수 있다.
- 입찰분류가 여러 개이면 Frontend가 결과 요약 목록과 선택 UI로 확장할 수 있다.
- Backend API는 단일 카드나 탭 같은 UI 표현을 강제하지 않는다.
- 전체 참여업체 순위는 공고 전체가 아니라 선택한 `bidResultId` 또는 그에 대응하는
  입찰분류·재입찰 회차에 종속된다.

경쟁 서비스 관찰에서는 대표 한 건으로 평탄화하거나 같은 공고를 목록에 여러 번
반복하는 표현이 확인됐다. Mate는 공고 탐색 목록의 중복을 만들지 않으면서 결과
손실도 피하기 위해 `공고 목록 1건 + 상세 results 배열`을 사용한다.

### 0.7 복수예비가격 상세 축적

복수예비가격 상세는 MAT-67·68에 포함한다. 현재 MVP 화면에는 노출하지 않지만 향후
AI 입찰금액 추천과 분석에 필요한 과거 데이터를 지금부터 축적하기 위한 결정이다.

공식 API 한 행의 자연 식별자는 다음 다섯 값이다.

```text
bidNtceNo + bidNtceOrd + bidClsfcNo + rbidNo + compnoRsrvtnPrceSno
```

Backend에서는 앞의 네 값으로 식별한 `bidResultId` 아래에
`compnoRsrvtnPrceSno`별 가격 행을 저장한다. 정규화 대상은 다음과 같다.

- `plnprc`: 예정가격
- `bssamt`: 기초금액
- `totRsrvtnPrceNum`: 해당 결과 실행의 총 예비가격 건수
- `compnoRsrvtnPrceSno`: 복수예비가격 순번
- `bsisPlnprc`: 해당 순번의 기초예정가격
- `drwtYn`, `drwtNum`: 추첨 여부와 추첨 횟수
- `bidwinrSlctnAplBssCntnts`: 낙찰자 선정 적용 업무 내용
- `rlOpengDt`: 실제 개찰일시
- `bssamtBssUpNum`: 기초금액 기준 상위 건수
- `compnoRsrvtnPrceMkngDt`: 복수예비가격 작성일시
- `inptDt`: 나라장터 입력일시
- `PrearngPrcePurcnstcst`: 예정가격 중 순공사원가. 공식 필드명을 원문에서는
  그대로 보존하고 Backend 정규화 모델에서 일관된 이름으로 변환한다.

2026-08-11 공식 API 실측 결과는 다음과 같다.

```text
R26BK01645359 / ord=001
-> 개찰 결과 5개 분류
-> 예비가격 75행 = 5개 실행 x 15개 순번

R26BK01649062 / ord=000
-> 개찰 결과 46개 분류: 개찰완료 33, 유찰 13
-> 예비가격 495행 = 개찰완료 33개 실행 x 15개 순번
-> 유찰 13개 실행에는 예비가격 행이 없음

R25BK00922094
-> resultCode=00, totalCount=0, items=[]
```

따라서 정상 0건과 특정 결과 실행의 예비가격 미존재는 기술 실패가 아니다. Pipeline은
정상 0건 응답도 Backend에 원문으로 전달한다. Backend는 개찰 상태와 함께 해석하여
아직 미공개인지, 해당 실행에 적용되지 않는지를 판단한다.

공식 요청 명세의 공고번호 조회는 `bidNtceNo`만 필수이고 `bidClsfcNo`, `rbidNo`로
좁힐 수 없다. 문서 URI 예시의 `bidNtceOrd`를 실제 요청에 넣어도 다른 차수 값이
그대로 반환되는 것을 확인했으므로 차수 필터로 신뢰하지 않는다. Pipeline과 Backend는
응답의 `bidNtceOrd`를 Mate target과 다시 대조하고 다른 차수 원문을 해당 target에
잘못 연결하지 않는다.

한 실행의 전체 목록은 다음 계약으로 적용한다.

- `totRsrvtnPrceNum`은 0부터 15까지 허용한다.
- 목록이 존재하면 `(실행 식별자, compnoRsrvtnPrceSno)`가 중복되지 않아야 한다.
- 같은 실행의 공통 금액·일시 필드는 행 사이에서 모순되지 않아야 한다.
- `inptDt`를 실행별 원천 버전으로 사용한다.
- 더 최신인 완전한 목록만 기존 활성 목록을 전체 교체한다.
- 같은 버전·같은 정규화 목록은 멱등 성공이다.
- 같은 버전인데 내용이 다르면 배열 순서로 선택하지 않고 원천 계약 오류로 처리한다.
- 과거 버전과 정상 0건은 이미 저장된 완전한 목록을 삭제하지 않는다.

예비가격 응답은 한 공고에서 수백 행이 될 수 있으므로 page 하나를 곧바로 전체
목록으로 간주하지 않는다. Pipeline은 한 target 안에서 첫 page의 `totalCount`로 모든
page를 수집하고 page별 원문을 저장한다. Backend는 같은 Run·target·원천 유형의
예상 page가 모두 도착하고 Processing Job이 terminal인 경우에만 실행별 목록을
조립하여 원자적으로 교체한다. 중간 page가 누락되거나 실패하면 이번 snapshot은
적용하지 않고 이전 완전한 목록을 유지한다.

정기 재확인과 수동 Backfill은 같은 예비가격 원문 접수, parser와 finalizer를 사용한다.
수집을 시작하는 방식만 다르고 별도의 분석용 저장 체계는 만들지 않는다.

### 0.8 부모 공고 누락과 복구 순서

결과 원문은 Mate에 부모 공고가 있는지와 관계없이 먼저 Backend Source Payload로
보존한다. Pipeline은 나라장터 결과 item을 보고 임시 공고를 생성하거나, 부모 공고가
없다는 이유로 item을 조용히 제외하지 않는다.

Backend 처리 계약은 다음과 같다.

- `bidNtceNo + bidNtceOrd`에 대응하는 활성 `bid_notice`가 존재하는 item만 결과를
  정규화하여 저장한다.
- 부모 공고가 없는 item은 `BID_NOTICE_NOT_FOUND` 실패 행으로 원문 item과 함께
  보존한다.
- 한 원문 page에서 정상 item과 부모 누락 item이 섞이면 Processing Job은
  `PARTIALLY_PROCESSED`다.
- 모든 item의 부모 공고가 없으면 Processing Job은 `FAILED`다.
- 해당 실패 건수는 `BID_RESULT` operation과 Collection Run의
  `PARTIALLY_FAILED` 또는 `FAILED` 결과에 반영한다.

운영 복구 순서는 다음으로 고정한다.

```text
결과 Backfill에서 BID_NOTICE_NOT_FOUND 확인
-> 같은 공고번호·차수 범위의 공고 목록 Backfill 실행
-> 부모 bid_notice 저장 완료 확인
-> 처음과 동일한 결과 Backfill 범위를 다시 실행
-> 새 Run의 원문과 Job으로 멱등 정규화 복구
```

이전 실패 원문을 Pipeline이 직접 수정하거나 재사용하지 않는다. requestKey 멱등 범위는
Collection Run을 포함하므로 동일 날짜 범위를 새 Backfill Run으로 재실행할 수 있고,
Backend의 결과 자연키·최신성 조건이 이미 저장된 정상 결과의 중복 반영을 막는다.

## 1. 목적과 비목표

### 1.1 목적

- Mate에 저장된 공고가 개찰 예정 시각을 지난 뒤 실제 개찰 결과가 공개됐는지
  지속해서 확인한다.
- 개찰 1순위와 전체 투찰업체 순위 원문을 수집한다.
- 최종 낙찰자는 개찰 결과와 별도로 확인한다.
- 유찰과 재입찰 결과 원문 및 사유·새 일정 정보를 수집한다.
- 개찰 결과와 연결되는 복수예비가격·추첨 결과를 장기 분석 데이터로 축적한다.
- 지연 공개된 결과를 놓치지 않으면서 이미 최종 결과가 확정된 공고는 자동 확인
  대상에서 제외한다.
- 과거 공고와 누락 기간을 운영자가 통제 가능한 범위로 복구할 수 있게 한다.

### 1.2 비목표

- Backend DB schema, 정규화 모델, 상태 전이와 사용자 조회 API 구현
- 공고 상세 Frontend 구현
- 계약 체결 결과 수집
- 낙찰가 예측과 추천 점수 변경
- AI 추천 모델 학습·추론과 추천 점수 계산
- 복수예비가격 사용자 화면과 별도 분석 공개 API
- 외자와 누리장터 민간 입찰 결과 수집
- Airflow metadata DB에서 업무 상태를 직접 관리

## 2. 공식 나라장터 데이터 계약

공식 서비스는 `ScsbidInfoService`이며 Base URL은 다음과 같다.

```text
https://apis.data.go.kr/1230000/as/ScsbidInfoService
```

공식 명세 기준으로 Mate가 사용하는 operation 후보는 다음과 같다.

| 목적 | 물품 | 공사 | 용역 |
|---|---|---|---|
| 개찰 결과 요약과 현재 구분 | `getOpengResultListInfoThng` | `getOpengResultListInfoCnstwk` | `getOpengResultListInfoServc` |
| 최종 낙찰자 | `getScsbidListSttusThng` | `getScsbidListSttusCnstwk` | `getScsbidListSttusServc` |
| 복수예비가격 상세 | `getOpengResultListInfoThngPreparPcDetail` | `getOpengResultListInfoCnstwkPreparPcDetail` | `getOpengResultListInfoServcPreparPcDetail` |

업무 유형과 무관하게 공통으로 사용하는 세부 operation은 다음과 같다.

| 목적 | operation |
|---|---|
| 전체 투찰업체와 개찰순위 | `getOpengResultListInfoOpengCompt` |
| 유찰 사유 | `getOpengResultListInfoFailing` |
| 재입찰 사유와 새 일정 | `getOpengResultListInfoRebid` |

개찰 요약은 `progrsDivCdNm`으로 `개찰완료`, `유찰`, `재입찰`을 구분하고
`opengCorpInfo`에 1순위 요약을 제공한다. 전체 순위는 공고번호·공고차수·입찰분류
번호·재입찰번호를 이용하는 별도 operation에서 조회한다. 최종낙찰자 operation은
최종 업체·금액·낙찰률·최종낙찰일을 별도로 제공한다.

공식 API는 실시간 갱신으로 설명되지만 이는 나라장터에 등록된 결과를 즉시 제공한다는
뜻이다. 개찰과 최종낙찰이 같은 시각에 등록된다는 계약은 아니다. 실제 공식 API
대조 사례에서는 개찰 결과가 `2025-07-01 11:08:48`, 최종낙찰 결과가
`2025-07-04 09:23:03`에 등록되어 약 3일 차이가 있었다.

복수예비가격 상세 operation은 `inqryDiv=1` 입력일시 Window 또는
`inqryDiv=2` 공고번호로 조회한다. 공고번호 조회는 입찰분류·재입찰 회차를 요청에서
좁힐 수 없으며 응답 item의 `bidNtceOrd`, `bidClsfcNo`, `rbidNo`,
`compnoRsrvtnPrceSno`로 분리해야 한다. 한 공고의 여러 결과 실행과 최대 15개
가격 행이 같은 pagination에 섞일 수 있다.

## 3. 현재 Pipeline과의 정합성

### 3.1 재사용할 구조

기초금액 자동 재확인은 다음 구조를 이미 사용한다.

```text
Backend가 due target 선택
-> Collection Run과 immutable target snapshot 원자적 생성
-> Backend가 확정한 target을 dynamic task mapping으로 실행
-> 성공 원문 또는 최종 외부 호출 실패 보고
-> target 결과 도착과 Processing Job terminal 상태를 각각 readiness로 검산
-> complete 또는 failure 확정
```

구매품목은 Window로 먼저 수집한 뒤 snapshot 중 미도착 target을 조회하여 단건 API로
보완한다. MAT-68 Backfill의 `Window 발견 -> bounded 단건 상세 수집`은 이 구조와
가장 가깝다.

### 3.2 그대로 복사할 수 없는 부분

- 개찰 결과와 최종낙찰 결과의 공개 시점이 다르다.
- 한 공고번호에서 여러 입찰분류번호와 재입찰번호가 발견될 수 있다.
- 실제 한 공고에서 입찰분류가 46개까지 확인되어 결과 하나만 고르면 데이터가
  손실된다.
- `재입찰`은 새 일정 뒤에 다시 결과를 확인해야 하므로 단순 terminal 성공이 아니다.
- 개찰완료 후 전체 순위는 확보됐지만 최종 낙찰자가 아직 없는 중간 상태가 존재한다.
- 예비가격 상세는 공고번호 조회 한 번에 여러 분류·재입찰 회차와 최대 15개 가격 행을
  함께 반환하며, 유찰 실행처럼 정상적으로 행이 없는 경우도 있다.
- 예비가격 page 하나만 처리하고 활성 목록을 교체하면 뒤 page의 가격이 유실될 수 있다.
- 정기 수집은 Backend target 기반이고 Backfill은 날짜 Window 기반이다.

## 4. 전체 데이터 흐름

### 4.1 정기 재확인

```text
5분 schedule
-> Backend가 nextCheckAt <= now인 공고를 제한된 수만큼 선택
-> Run과 target snapshot 생성
-> target 0건이면 나라장터 호출 없이 종료
-> target별 업무 유형에 맞는 개찰 요약 조회
-> 현재 공고차수의 모든 입찰분류·재입찰 실행 발견
-> 각 결과 구분과 실행 식별자에 따라 세부 결과 조회
-> 최종낙찰 여부 별도 조회
-> 업무 유형별 복수예비가격 전체 page 조회
-> 각 원문을 Backend에 멱등 전달
-> 최종낙찰 정상 0건도 원문으로 전달하고 AWARD_PENDING으로 처리
-> 외부 호출 최종 실패는 target 결과로 Backend에 보고
-> readiness 대기
-> 이번 Run의 Job만 terminal이면 complete 또는 failure 확정
-> AWARD_PENDING은 Backend nextCheckAt을 통해 다음 Run에서 재확인
```

### 4.2 수동 Backfill

```text
운영자가 최근 날짜 범위 입력
-> 업무 유형별 결과 Window 조회
-> 첫 page 원문 전달 후 pagination 확장
-> 결과에서 Mate 공고와 연결 가능한 대상 발견
-> 전체 순위·유찰·재입찰·최종낙찰·복수예비가격 상세 대상 생성
-> bounded dynamic task mapping으로 단건 상세 조회
-> 정기 재확인과 같은 원문 ingest 경로로 전달
-> 부모 공고 누락 item도 원문 접수하며 Backend 실패 집계 유지
-> readiness 대기
-> complete 또는 failure 확정
```

## 5. DAG 경계

### 5.1 `nara_bid_result_sync`

- 기본 5분 schedule
- `catchup=False`
- 정기 공고 수집 DAG와 별도 `max_active_runs` 경계 사용
- Backend가 선택한 due target 외에는 호출하지 않음
- 결과 공개 지연과 Backend `nextCheckAt` 정책을 따름

### 5.2 `nara_bid_result_backfill`

- `schedule=None`
- `catchup=False`
- 운영자가 시작·종료 시각과 필요 시 업무 유형을 입력
- 한 DagRun의 날짜 범위는 최대 1일로 제한
- 상세 target은 한 DagRun에서 최대 100건으로 제한
- 최근 기간부터 실행하고 긴 과거 범위는 여러 DagRun으로 나눔
- 정상 운영 순서는 같은 공고번호·차수를 확보할 수 있는 공고 목록 Backfill 완료 후
  Result Backfill 실행이다. Pipeline은 이를 데이터 사전 필터로 강제하지 않고,
  Backend 실패 결과와 운영 Runbook으로 누락을 발견·복구한다.

## 6. Airflow와 Backend 책임

| 책임 | Airflow | Backend |
|---|---|---|
| 정기 schedule과 수동 Backfill 실행 | 담당 | 담당하지 않음 |
| 정기 due target 선택 | 담당하지 않음 | `nextCheckAt` 기준으로 원자적 선택 |
| Backfill 날짜 Window 결정 | 담당 | Run과 operation 계약 제공 |
| 나라장터 호출·pagination·단건 상세 확장 | 담당 | 담당하지 않음 |
| 원문 JSON 보존 | 전달 | Source Payload로 저장 |
| 부모 공고 존재 여부 | 사전 필터링하지 않음 | item별 연결 검증과 실패 행 저장 |
| 결과 상태·최신성·정규화 | 판단하지 않음 | 담당 |
| 다음 확인 시각과 재확인 종료 | 따름 | 담당 |
| target 결과 도착과 Job 상태 검산 | readiness 호출 | authoritative 집계와 complete 재검사 |

Airflow는 `progrsDivCdNm`을 상세 operation 선택에 필요한 라우팅 신호로만 사용한다.
최종 도메인 상태와 최신성은 Backend가 원문을 해석하여 결정한다.
Airflow는 여러 입찰분류의 상태를 하나의 공고 상태로 집계하지 않는다.

## 7. Backend 내부 API 계약

Pipeline은 다음 MAT-67의 확정 HTTP 경계와 DTO 계약을 그대로 사용한다.

- 정기 결과 재확인 Run과 immutable target snapshot 원자적 생성
- Backfill Collection Run 생성
- `BID_RESULT` operation 아래 결과 종류별 원문 Source Payload 접수
- 같은 Run·target의 복수예비가격 page 집합을 완전성 검증 후 조립하는 계약
- target별 최종 나라장터 호출 실패 보고
- 부모 공고 누락 item의 `BID_NOTICE_NOT_FOUND` 실패 저장과 혼재 page 집계
- operation readiness 조회
- operation complete와 failure 확정

공통 Processing Job payload type은 `BID_RESULT` 하나다. 개찰 요약, 참여업체 순위,
최종 낙찰, 유찰 상세, 재입찰 상세, 복수예비가격 상세는 Source Payload의
`sourceOperation`으로 구분한다. Pipeline은 MAT-67이 정의한 enum 문자열을 그대로
사용하며 별도의 유사 enum을 만들지 않는다.

```text
POST /internal/v1/nara/bid-result-recheck-runs
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/BID_RESULT/detail-targets
GET  /internal/v1/nara/collection-runs/{collectionRunId}/operations/BID_RESULT/unresolved-targets
POST /internal/v1/nara/bid-result-source-payloads
POST /internal/v1/nara/bid-result-targets/{targetId}/failures
GET  /internal/v1/nara/collection-runs/{collectionRunId}/operations/BID_RESULT/readiness
POST /internal/v1/nara/collection-runs/{collectionRunId}/operations/BID_RESULT/complete
```

필드명, 멱등 응답과 오류 계약도 MAT-67 계획을 단일 원천으로 삼는다.

정기 target 응답에는 최소한 다음 호출 식별 정보가 필요하다.

- `collectionRunId`
- target 식별자와 canonical requestKey
- `bidNoticeId`
- `businessType`
- `bidNtceNo`
- `bidNtceOrd`

입찰분류번호와 재입찰번호는 Snapshot target 식별자가 아니다. 공고 target의 개찰
요약 응답에서 발견되는 결과 실행 식별자로 원문 requestKey와 Backend 정규화에
사용한다. 발견된 실행을 배열 순서나 공고 단위 최신 한 건으로 축약하지 않는다.

## 8. 멱등성, 재시도와 자원 제한

- 같은 논리 호출은 collection mode와 source operation, 공고 식별자, page 정보를
  포함한 canonical requestKey를 사용한다.
- 결과 상세 원문의 requestKey에는 `bidClsfcNo`, `rbidNo`, source operation과
  `pageNo`를 포함해 같은 공고의 여러 실행을 구분한다.
- 복수예비가격 API는 분류·재입찰 단위로 요청할 수 없으므로 requestKey를
  `Run target + 업무별 예비가격 operation + 공고번호 + pageNo + numOfRows`로
  구성한다. 응답 row의 분류·재입찰·순번은 Backend 정규화 식별자이며 HTTP 요청
  식별자인 것처럼 가장하지 않는다.
- 복수예비가격의 첫 page와 나머지 page는 같은 logical collection key를 공유한다.
  각 page의 `totalCount`, `numOfRows`, `pageNo`를 보존하고 예상 page 범위를 벗어나거나
  page 사이 `totalCount`가 달라지면 현재 target을 실패시킨다.
- Direct target은 첫 page의 유효한 `totalCount`로 `targetPageCount`를 확정한 뒤에만
  원문을 접수할 수 있다. 첫 page의 page 수 검증 자체가 실패하면 Backend에 안전한
  target 실패 evidence만 남기고, 임의의 `targetPageCount=1`로 원문을 저장하지 않는다.
  따라서 이 경우 깨진 첫 page 원문을 Backend에 보존할 수 없는 점은 현재 Backend
  접수 계약의 잔여 위험으로 남긴다.
- 일부 page가 이미 저장된 뒤 수집이 실패해도 Backend는 완전한 page 집합이 아니면
  기존 활성 예비가격 목록을 교체하지 않는다. 다음 정기 Run이나 Backfill은 새로운
  Run 범위의 requestKey로 다시 완전한 snapshot을 수집한다.
- 원문은 나라장터 조회와 Backend 접수를 같은 Task 안에서 수행하고 XCom에 넣지 않는다.
- HTTP timeout, 429와 일시적인 5xx는 기존 공통 오류 분류와 Airflow retry를 사용한다.
- 인증·잘못된 요청·응답 계약 오류는 즉시 실패한다.
- 정상 0건은 기술 실패와 구분하여 Backend target 결과로 전달한다.
- 부모 공고가 없는 결과 item도 원문 접수 전에 제외하지 않는다. Backend의
  `BID_NOTICE_NOT_FOUND`는 나라장터 HTTP 실패가 아니라 원문 처리 결과다.
- 부모 누락으로 부분 또는 전체 실패한 Backfill은 공고 목록 Backfill을 먼저 완료한 뒤
  같은 입력 범위를 새 Result Backfill Run으로 재실행한다.
- 최종낙찰 정상 0건은 현재 Run의 실패나 Sensor 대기 사유가 아니다. Backend가
  `AWARD_PENDING`과 다음 `nextCheckAt`을 저장하고 현재 Job을 정상 종료한다.
- 최종 외부 호출 실패는 원문이 없는 target 결과로 Backend에 보고한다.
- 모든 나라장터 호출은 `nara_api` Pool을 사용한다.
- 정기 재확인 target에는 수동 복구와 정기 Window보다 낮거나 같은 우선순위를
  부여하되, 신규 결과가 오래 밀리지 않도록 별도 priority를 명시한다.
- 정기와 Backfill target 수에는 상한을 두어 한 DagRun이 Pool을 독점하지 않게 한다.

## 9. 설정 후보

설정 이름은 구현 시 현재 저장소 naming과 대조해 확정한다.

- 정기 DAG schedule
- 정기 Run 최대 target 수: 기본 100건
- Backfill 최대 날짜 범위: 1일
- Backfill 최대 상세 target 수: 100건
- Backfill과 복수예비가격 page 크기: 기본 999건
- 나라장터 timeout
- readiness poke interval과 timeout
- 공용 `nara_api` Pool과 priority weight
- 업무 유형별 개찰 요약·최종낙찰 endpoint
- 업무 유형별 복수예비가격 상세 endpoint와 page 크기
- 공통 개찰완료·유찰·재입찰 endpoint

결과별 재확인 간격과 최대 확인 기간은 MAT-67 Backend 설정이다. Pipeline 환경
변수로 중복 정의하지 않는다.

서비스 키와 Backend 인증 token은 기존 환경 변수 경계를 재사용하며 로그와 XCom에
노출하지 않는다.

## 10. 남은 제품 결정과 구현 선행조건

Pipeline 자체에 추가로 사용자에게 확인할 제품 결정은 없다. 참여업체·낙찰자 공개
범위와 공고기관 담당자·나라장터 URL 계약은 MAT-67에서 확정됐다. Pipeline은 원문
JSON 전체를 기존 방식대로 전달하므로 별도 가공이나 필드 투영을 하지 않는다.

다음 항목은 제품 질문이 아니라 MAT-67과 코드 수준에서 맞출 기술 선행조건이다.

- 원문 접수·target·readiness·complete endpoint와 DTO는 MAT-67의 최종 HTTP 계약을
  그대로 사용한다.
- 복수예비가격 logical collection key, page 완전성 표시와 원자적 전체 목록 교체는
  MAT-67의 Source Payload·Job·finalizer 경계와 맞춰 확정한다.
- 정확한 환경 변수명, module 경계와 Task ID는 현재 Pipeline naming과 import graph를
  대조해 정한다.

이 항목들은 승인된 업무 동작을 바꾸지 않으므로 추가 제품 승인 질문으로 올리지 않는다.

## 11. 구현 검증 경계

구현 workflow에서는 다음 실행 가능성만 확인한다.

- Python compile
- Airflow 3.2.1 전체 DAG import error 0
- DAG metadata와 dependency graph 확인
- Docker Compose 설정 해석
- 기존 Pipeline 회귀 실행
- `git diff --check`
- `.agents/bin/workflow check`

구체적인 테스트 시나리오와 테스트 매트릭스는 이 설계 문서에서 미리 지정하지 않는다.

## 12. 참고 근거

- Linear MAT-68, MAT-67
- 조달청 `나라장터 낙찰정보서비스` 공식 OpenAPI
- `docs/조달청_OpenAPI참고자료_나라장터_낙찰정보서비스_1.1.docx`
- 2026-08-11 공식 API 실측 사례 `R26BK01645359-001`,
  `R26BK01649062-000`, `R25BK00922094`
- 디마툴즈와 비드프로의 복수 입찰분류 공개 화면 비교
- 현재 `mate-base-amount-recheck` DAG
- 현재 구매품목 target snapshot과 unresolved target 보완 흐름
- Mate Source Payload와 공통 Processing Job 계약
