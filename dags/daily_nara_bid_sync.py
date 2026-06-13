import pendulum

from airflow.sdk import DAG, task


DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}

with DAG(
    dag_id="daily_nara_bid_sync",
    description="Collect Nara bid notice source payloads and hand them to mate-backend.",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Seoul"),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags={"mate", "nara", "bid-notice"},
) as dag:
    @task(task_id="build_query_window")
    def build_query_window() -> dict[str, str]:
        return {
            "inqryBgnDt": "202601010000",
            "inqryEndDt": "202601012359",
            "windowDate": "2026-01-01",
        }

    @task(task_id="collect_bid_notice_list")
    def collect_bid_notice_list(query_window: dict[str, str]) -> dict[str, object]:
        return {
            "queryWindow": query_window,
            "pageNo": 1,
            "numOfRows": 100,
            "items": [],
        }

    @task(task_id="post_source_payload_to_backend")
    def post_source_payload_to_backend(page_payload: dict[str, object]) -> dict[str, object]:
        return {
            "accepted": True,
            "pageNo": page_payload["pageNo"],
            "itemCount": len(page_payload["items"]),
        }

    query_window = build_query_window()
    page_payload = collect_bid_notice_list(query_window)
    post_source_payload_to_backend(page_payload)