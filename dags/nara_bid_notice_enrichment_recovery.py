import pendulum
from airflow.sdk import DAG
from mate_pipelines.bid_notice_enrichment.recovery import build_recovery_flow

KST = "Asia/Seoul"
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


with DAG(
    dag_id="nara_bid_notice_enrichment_recovery",
    description="Re-collect failed 30-minute bid-notice enrichment windows once as BACKFILL runs.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    # 증분 수집이 시작하는 매시 00분·30분과 겹치지 않게 17분에 돈다.
    schedule="17 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["mate", "nara", "bid-notice", "enrichment", "recovery"],
) as dag:
    build_recovery_flow()
