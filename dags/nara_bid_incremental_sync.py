import pendulum

from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.nara.client import INCREMENTAL_INQRY_DIVS
from mate_pipelines.nara.window import build_incremental_window


KST = "Asia/Seoul"
DEFAULT_WINDOW_MINUTES = 30
DEFAULT_OVERLAP_MINUTES = 0

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


# 이 DAG는 서비스 운영 중 계속 도는 증분 수집용 DAG다.
# 30분마다 실행되며, 각 실행은 직전 30분 window를 담당한다.
# Slice 6에서는 외부 API 호출 없이 "이번 실행이 어떤 window와 조회구분을 처리할지"만 만든다.
with DAG(
    dag_id="nara_bid_incremental_sync",
    description="Build 30-minute incremental windows for Nara bid notice source payload collection.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/30 * * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "window_minutes": DEFAULT_WINDOW_MINUTES,
        "overlap_minutes": DEFAULT_OVERLAP_MINUTES,
    },
    tags=["mate", "nara", "bid-notice", "incremental"],
) as dag:
    @task(task_id="build_incremental_query_window")
    def build_incremental_query_window() -> dict[str, str]:
        # logical_date는 Airflow가 각 DAG run에 부여하는 기준 시각이다.
        # 예: 10:30 실행 run이면 logical_date를 기준으로 10:00~10:29 window를 만든다.
        context = get_current_context()
        params = context["params"]
        logical_date = context["logical_date"]

        return build_incremental_window(
            logical_date=logical_date,
            window_minutes=params["window_minutes"],
            overlap_minutes=params["overlap_minutes"],
        )

    @task(task_id="build_incremental_collection_plan")
    def build_incremental_collection_plan(query_window: dict[str, str]) -> dict[str, object]:
        # 운영 증분 수집은 신규 공고와 수정 공고를 모두 봐야 한다.
        # 그래서 같은 30분 window에 대해 inqryDiv=1(등록일시), inqryDiv=3(변경일시)를 모두 계획한다.
        return {
            "collectionMode": query_window["collectionMode"],
            "queryWindow": query_window,
            "inqryDivs": [inqry_div.value for inqry_div in INCREMENTAL_INQRY_DIVS],
            "readyForCollection": True,
        }

    incremental_query_window = build_incremental_query_window()
    build_incremental_collection_plan(incremental_query_window)
