import pendulum

from airflow.sdk import DAG
from mate_pipelines.base_amount.manual_flow import build_manual_flow


KST = "Asia/Seoul"
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


with DAG(
    dag_id="mate-base-amount-manual",
    description="Process manual base-amount and A-value collection requests.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="4-59/5 * * * *",
    catchup=False,
    max_active_runs=4,
    default_args=DEFAULT_ARGS,
    tags=["mate", "nara", "bid-notice", "base-amount", "manual"],
) as dag:
    build_manual_flow()
