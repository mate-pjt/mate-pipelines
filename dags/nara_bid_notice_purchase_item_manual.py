import pendulum

from airflow.sdk import DAG
from mate_pipelines.purchase_item.manual_flow import build_manual_flow


KST = "Asia/Seoul"
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


with DAG(
    dag_id="nara_bid_notice_purchase_item_manual",
    description="Process one claimed purchase-item manual recollection request.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule=None,
    catchup=False,
    max_active_runs=4,
    default_args=DEFAULT_ARGS,
    tags=["mate", "nara", "bid-notice", "purchase-item", "manual"],
) as dag:
    build_manual_flow()
