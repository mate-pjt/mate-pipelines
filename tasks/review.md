# Pipelines 리뷰 작업표

status: draft
track: nara-bid-source-backfill-incremental

이 문서는 `mate-pipelines` review workflow가 관리한다.

## 사용 원칙

- 리뷰 workflow는 변경 파일을 먼저 확인한다.
- Airflow DAG import safety, retry/idempotency, secret logging, backend contract, 운영 안정성 관점으로 본다.
- 발견사항은 심각도, 파일 위치, 수정 여부를 함께 기록한다.

## 현재 리뷰 대기

- backend ingestion API와 E2E 연결 후 review workflow에서 갱신한다.
