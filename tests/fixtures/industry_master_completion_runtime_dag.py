"""실제 업종 flow와 Task runner를 실행하며 테스트에서 원천·Backend 경계만 합성한다."""
from datetime import timedelta

import pendulum
from airflow.sdk import DAG

from mate_pipelines.industry_master.sync_flow import build_sync_flow

with DAG(
    "mat262_industry_completion_runtime", schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False,
    default_args={"retries": 0},
    params={"snapshot_date": "2026-10-07", "page_no": 1, "num_of_rows": 2},
) as runtime_dag:
    build_sync_flow()

# 검증의 실제 재시도/대기만 짧게 한다. 그래프·trigger rule·성공 조건은 생산 코드를 쓴다.
for node in runtime_dag.tasks:
    if hasattr(node, "partial_kwargs"):
        node.partial_kwargs.update(retries=0, retry_delay=timedelta(0))
    else:
        node.retries = 1 if node.task_id == "complete_industry_sync_run" else 0
        node.retry_delay = timedelta(0)
    if node.task_id in {"wait_for_industry_sync_readiness", "complete_industry_sync_run"}:
        node.poke_interval = 0.01
        node.timeout = 30
