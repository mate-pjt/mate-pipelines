import pendulum

from airflow.sdk import DAG
from mate_pipelines.license_limit.target_flow import build_target_flow


KST = "Asia/Seoul"
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


with DAG(
    dag_id="nara_bid_notice_license_limit_target_sync",
    description="Collect Nara bid notice license-limit raw payloads and send them to mate-backend.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="40 3 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "mode": "RECENT",
        "business_type": "공사",
        "limit": 100,
        "include_failed": False,
        "only_open": "",
        "from_bid_notice_date": "",
        "to_bid_notice_date": "",
        "num_of_rows": "",
    },
    tags=["mate", "nara", "bid-notice", "license-limit"],
) as dag:
    build_target_flow()
