import pendulum

from airflow.sdk import DAG
from mate_pipelines.industry_master.sync_flow import build_sync_flow


KST = "Asia/Seoul"
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


with DAG(
    dag_id="nara_industry_master_sync",
    description="Collect Nara industry master raw pages and send them to mate-backend.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="20 3 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "snapshot_date": "",
        "page_no": 1,
        "num_of_rows": "",
    },
    tags=["mate", "nara", "industry-master"],
) as dag:
    build_sync_flow()
