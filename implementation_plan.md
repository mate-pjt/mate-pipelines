# 나라장터 공고 면허제한 원본 수집 파이프라인 설계안

status: approved
active_track: MAT-8-nara-bid-notice-license-limit-source-collection
linear_issue: MAT-8
parent_issue: MAT-16
repo: mate-pipelines
phase: ready-for-implementation

## 0. 이번 Track의 목적

이번 track의 목표는 이미 backend에 저장된 공고를 기준으로 나라장터 면허제한 API를 호출하고, 응답 원문을 backend ingest API로 전달하는 것이다.

전체 흐름은 다음과 같다.

```text
Airflow
-> backend에서 면허제한 수집 대상 공고 목록 조회
-> 나라장터 getBidPblancListInfoLicenseLimit 호출
-> 응답 원문 JSON 확보
-> backend internal ingest API 호출
-> backend가 원본 저장/정규화/색인 생성
```

pipelines는 도메인 정규화를 하지 않는다.

pipelines의 책임은 다음이다.

```text
수집 대상 선정
나라장터 API 호출
request metadata 구성
원문 payload 전달
retry/backfill/운영 로그 제공
```

## 1. 도메인 기준

면허제한은 공고가 요구하는 업종/면허 조건이다.

나라장터 operation:

```text
getBidPblancListInfoLicenseLimit
```

대표 필드:

| 필드 | 의미 |
|---|---|
| `bidNtceNo` | 입찰공고번호 |
| `bidNtceOrd` | 입찰공고차수 |
| `lmtGrpNo` | 제한그룹번호 |
| `lmtSno` | 제한순번 |
| `lcnsLmtNm` | 면허제한명 |
| `permsnIndstrytyList` | 허용업종목록 |
| `indstrytyMfrcFldList` | 주력업종분야목록 |
| `rgstDt` | 등록일시 |
| `bsnsDivNm` | 업무구분명 |

정확한 해석은 backend와 docs가 담당한다.

pipelines는 이 필드들을 파싱해서 DB에 넣지 않고, 원문 JSON 그대로 backend로 보낸다.

## 2. 이번 Track에서 하는 것

- 면허제한 수집 DAG 추가
- backend에서 수집 대상 공고 목록 조회
- 공고별 면허제한 API 호출
- serviceKey 제외 request metadata 구성
- 안정적인 requestKey 생성
- backend ingest API 호출
- Airflow retry/backfill 가능 구조 구성
- 샘플 실행 결과 문서와 맞는지 검증

## 3. 이번 Track에서 하지 않는 것

- Airflow가 `bid_notice_license_limit_groups` 같은 도메인 테이블을 직접 수정하지 않는다.
- Airflow가 업종 마스터와 매핑하지 않는다.
- Airflow가 `bid_notice_industries`를 직접 만들지 않는다.
- 참가가능지역/기초금액 수집은 이번 track에서 하지 않는다.
- 첨부파일/AI 파싱은 이번 track에서 하지 않는다.

## 4. Backend 계약

backend ingest API는 다음 endpoint를 기준으로 한다.

```http
POST /internal/v1/nara/bid-notice-license-limits/source-payloads/ingest
```

요청 body:

```json
{
  "source": "NARA",
  "operation": "getBidPblancListInfoLicenseLimit",
  "requestKey": "NARA:getBidPblancListInfoLicenseLimit:bidNtceNo=R25BK00937461:bidNtceOrd=000",
  "requestParams": {
    "inqryDiv": "2",
    "bidNtceNo": "R25BK00937461",
    "bidNtceOrd": "000",
    "pageNo": 1,
    "numOfRows": 100,
    "type": "json"
  },
  "payloadJson": {
    "response": {
      "header": {},
      "body": {}
    }
  },
  "fetchedAt": "2026-07-05T09:57:29+09:00"
}
```

주의:

- `ServiceKey`는 절대 requestParams, 로그, XCom에 남기지 않는다.
- `payloadJson`에는 나라장터 응답 원문을 그대로 넣는다.
- backend가 원본 저장과 정규화를 모두 담당한다.

## 5. DAG 설계

### 5.1 DAG 이름

추천 이름:

```text
nara_bid_notice_license_limit_sync
```

초기 운영 방식:

```text
manual trigger 가능
daily schedule 가능
catchup=False
```

초기에는 공고 목록 수집 이후 실행한다.

```text
공고 목록 원본 수집/정규화
-> 면허제한 수집
```

### 5.2 Task 구성

```text
build_license_limit_collection_plan
fetch_target_bid_notices_from_backend
collect_license_limit
build_license_limit_source_payload
post_license_limit_source_payload_to_backend
```

### 5.3 `build_license_limit_collection_plan`

수집 실행 기준을 만든다.

입력:

```text
Airflow params
- limit
- business_type
- from_bid_close_date
- to_bid_close_date
- retry_failed_only
```

초기 기본값:

```json
{
  "limit": 100,
  "businessType": "공사",
  "retryFailedOnly": false
}
```

### 5.4 `fetch_target_bid_notices_from_backend`

backend에서 면허제한 수집 대상 공고를 가져온다.

사용 endpoint:

```http
GET /internal/v1/nara/bid-notices/license-limit-collection-targets
```

응답 예시:

```json
{
  "data": {
    "items": [
      {
        "bidNoticeId": 1,
        "bidNtceNo": "R25BK00937461",
        "bidNtceOrd": "000",
        "businessType": "공사"
      }
    ]
  }
}
```

이 endpoint는 backend MAT-24에서 제공한다.

Airflow params로 고정 샘플 목록을 받는 방식은 운영 경로가 아니다. 필요하면 local debug 전용으로만 둔다.

### 5.5 `collect_license_limit`

나라장터 면허제한 API를 호출한다.

요청:

```text
operation: getBidPblancListInfoLicenseLimit
inqryDiv: 2
bidNtceNo
bidNtceOrd
pageNo: 1
numOfRows: 100
type: json
```

면허제한은 공고별 row 수가 많지 않으므로 1차에서는 `numOfRows=100`으로 충분하다.

다만 totalCount가 numOfRows보다 크면 pagination을 수행한다.

오류 처리:

```text
HTTP 오류 -> task failure
timeout -> task retry
나라장터 resultCode != 00 -> task failure
응답은 정상인데 items 없음 -> 빈 원본 payload도 backend로 전달
```

items가 없는 것도 의미 있는 상태다.

```text
이 공고에는 구조화된 면허제한이 없을 수 있다.
```

따라서 빈 응답도 backend에 보내서 “조회 완료” 상태를 남기는 편이 좋다.

### 5.6 `build_license_limit_source_payload`

backend ingest 요청 body를 만든다.

`requestKey` 정책:

```text
NARA:getBidPblancListInfoLicenseLimit:bidNtceNo={bidNtceNo}:bidNtceOrd={bidNtceOrd}:page={pageNo}:rows={numOfRows}
```

초기에는 공고별 1 page만 생각해도 되지만, pagination을 고려해 page/rows를 포함한다.

### 5.7 `post_license_limit_source_payload_to_backend`

backend ingest API를 호출한다.

성공 기준:

```text
2xx response
isSuccess = true
```

backend가 `PARTIALLY_PROCESSED`를 반환해도 Airflow task는 성공으로 볼 수 있다.

이유:

```text
부분 실패는 backend 도메인 처리 결과이지, Airflow 수집 실패가 아니다.
Airflow는 원문을 정상 전달했다면 역할을 다했다.
```

## 6. 구현 Slice 권장

기능 구현 agent가 실제 slice는 다시 잡아도 되지만, 추천 순서는 다음이다.

### Slice 1. API client와 샘플 호출

- 나라장터 면허제한 endpoint client 추가
- `bidNtceNo + bidNtceOrd` 단건 호출
- 응답 원문 반환

검증:

- `R25BK00937461`
- `R25BK00934857`
- `R25BK00934017`

### Slice 2. source payload builder

- requestKey 생성
- requestParams에서 serviceKey 제거
- fetchedAt KST/UTC 정책 기존 패턴에 맞춤

검증:

- requestKey deterministic test
- serviceKey 미포함 test

### Slice 3. backend posting task

- backend internal ingest 호출
- 2xx/실패 처리
- timeout/retry 설정

검증:

- mock backend success
- mock backend failure

### Slice 4. DAG 연결

- `nara_bid_notice_license_limit_sync`
- task dependency 구성
- local Airflow에서 manual trigger 가능하게 구성

검증:

- DAG import 성공
- 샘플 params로 dry run 또는 task 단위 실행

## 7. 구현자가 먼저 확인할 파일

최소 확인 파일:

```text
mate-docs/docs/domain/bid-notice-license-limit.md
mate-docs/docs/architecture/data-pipeline-airflow.md
outputs/nara-sample-flow/nara_sample_flow_20260705_095729.md
```

pipelines 안에서는 기존 패턴을 먼저 찾는다.

```text
industry master sync DAG
Nara API client
backend ingest client
service key masking
requestKey builder
Airflow config/env 사용 방식
```

## 8. 설계상 확정

- 면허제한 수집은 Airflow가 한다.
- Airflow는 원문 JSON을 backend로 보낸다.
- 정규화는 backend가 한다.
- 빈 면허제한 응답도 backend로 전달한다.
- 부분 실패는 backend 처리 결과이므로 Airflow task 실패로 보지 않는다.
- 공고별 면허제한 수집은 공고 목록 정규화 이후 실행한다.

## 9. 구현 중 확인할 점

구현 중 확인할 점은 다음이다.

- 면허제한이 이미 수집된 공고를 backend target API에서 어떻게 제외할지
- failed/partial payload 재수집 대상을 어떤 기준으로 다시 노출할지

위 두 기준은 backend target API의 query parameter와 응답 정책에 맞춘다. pipelines는 자체 DB 조회나 자체 완료 판단을 만들지 않는다.
