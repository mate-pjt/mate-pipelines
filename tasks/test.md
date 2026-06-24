# Pipelines 테스트 작업표

status: draft
track: nara-bid-source-backfill-incremental

이 문서는 `mate-pipelines` test workflow가 관리한다. 구현 작업표는 `tasks/implement.md`에 둔다.

## 사용 원칙

- 테스트 workflow는 먼저 DAG/pipeline 테스트 매트릭스를 제안하고 사용자 승인을 받는다.
- 승인된 테스트 slice만 이 문서에 기록한다.
- 구현 workflow의 test handoff는 이 문서로 이어진다.
- DAG import, task dependency, client mock, backend failure propagation을 논리적 slice로 검증한다.

## 현재 대기 중인 테스트 항목

- 기존 완료 slice에 대한 테스트 매트릭스가 필요하면 test workflow에서 갱신한다.
