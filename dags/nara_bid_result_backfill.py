import pendulum

from airflow.sdk import DAG
from mate_pipelines.bid_result.backfill_flow import build_bid_result_backfill_flow


KST = "Asia/Seoul"


with DAG(
    dag_id="mate-bid-result-backfill",
    description="Collect a bounded BID_RESULT Window and its detail targets.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "mate-pipelines", "retries": 0},
    params={
        "window_start": "",
        "window_end": "",
    },
    tags=["mate", "nara", "bid-notice", "bid-result", "backfill"],
) as dag:
    build_bid_result_backfill_flow()
