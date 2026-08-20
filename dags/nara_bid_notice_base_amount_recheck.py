import pendulum

from airflow.sdk import DAG
from mate_pipelines.base_amount.recheck_flow import build_recheck_flow


KST = "Asia/Seoul"
DEFAULT_LIMIT = 100
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


with DAG(
    dag_id="mate-base-amount-recheck",
    description="Recheck business-typed base amounts and construction A-values.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="2-59/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"limit": DEFAULT_LIMIT},
    tags=["mate", "nara", "bid-notice", "base-amount", "recheck"],
) as dag:
    build_recheck_flow()
