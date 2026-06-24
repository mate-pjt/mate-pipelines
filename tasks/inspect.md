# Pipelines 최종 점검 작업표

status: draft
track: nara-bid-source-backfill-incremental

이 문서는 `mate-pipelines` inspect workflow가 관리한다.

## 사용 원칙

- DAG import, Airflow compose config, 문서/runbook, 커밋 전 QC 기준과 현재 점검 대기 항목을 확인한다.
- inspect 실행 결과는 이 파일에 누적하지 않고 final response로 보고한다.
- QC gate 실패 시 diagnose workflow로 넘긴다.
- 커밋 메시지는 사용자 승인 전에는 실행하지 않는다.

## 현재 점검 대기

- backend와 로컬 E2E 검증 후 inspect workflow에서 갱신한다.
