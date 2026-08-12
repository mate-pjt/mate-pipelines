import pendulum

from airflow.sdk import DAG
from mate_pipelines.bid_result.recheck_flow import build_bid_result_recheck_flow


KST = "Asia/Seoul"
DEFAULT_LIMIT = 100


with DAG(
    dag_id="mate-bid-result-sync",
    description="Recheck due bid notices and collect opening and award results.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "mate-pipelines", "retries": 0},
    params={"limit": DEFAULT_LIMIT},
    tags=["mate", "nara", "bid-notice", "bid-result", "recheck"],
) as dag:
    build_bid_result_recheck_flow()
