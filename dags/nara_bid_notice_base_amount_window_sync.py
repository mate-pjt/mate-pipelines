import pendulum

from airflow.sdk import DAG
from mate_pipelines.base_amount.window_flow import build_window_flow


KST = "Asia/Seoul"
DEFAULT_WINDOW_MINUTES = 5
DEFAULT_OVERLAP_MINUTES = 5
DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


with DAG(
    dag_id="mate-base-amount-window",
    description="Collect construction base amounts from Nara in five-minute windows.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "window_minutes": DEFAULT_WINDOW_MINUTES,
        "overlap_minutes": DEFAULT_OVERLAP_MINUTES,
        "window_start": "",
        "window_end": "",
        "num_of_rows": "",
    },
    tags=["mate", "nara", "bid-notice", "base-amount"],
) as dag:
    build_window_flow()
