import pendulum

from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.nara.window import build_daily_windows


KST = "Asia/Seoul"

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


# 이 DAG는 과거/전체 데이터를 채우기 위한 수동 실행용 DAG다.
# 예를 들어 2024-01-01부터 오늘까지의 공고 원본을 하루 단위로 다시 수집할 때 사용한다.
# Slice 6에서는 외부 API를 아직 호출하지 않고, "어떤 window들을 처리할지"만 계산하는 구조를 만든다.
with DAG(
    dag_id="nara_bid_backfill_sync",
    description="Build manual backfill windows for Nara bid notice source payload collection.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "start_date": "2024-01-01",
        "end_date": "2024-01-01",
    },
    tags=["mate", "nara", "bid-notice", "backfill"],
) as dag:
    @task(task_id="build_backfill_window_plan")
    def build_backfill_window_plan() -> dict[str, object]:
        # Airflow UI에서 수동 실행할 때 입력한 params를 읽는다.
        # start_date/end_date는 "어느 날짜부터 어느 날짜까지 다시 수집할지"를 뜻한다.
        context = get_current_context()
        params = context["params"]
        start_date = params["start_date"]
        end_date = params["end_date"]

        # build_daily_windows는 날짜 범위를 나라장터 조회용 하루 window 목록으로 바꾼다.
        # 실제 API 호출은 다음 slice에서 이 window들을 page 단위 task로 연결하면서 붙인다.
        windows = build_daily_windows(start_date=start_date, end_date=end_date)

        return {
            "collectionMode": "BACKFILL",
            "startDate": start_date,
            "endDate": end_date,
            "windowCount": len(windows),
            "firstWindow": windows[0] if windows else None,
            "lastWindow": windows[-1] if windows else None,
        }

    @task(task_id="summarize_backfill_plan")
    def summarize_backfill_plan(window_plan: dict[str, object]) -> dict[str, object]:
        # 지금 단계에서는 backend 전송 대신 plan summary만 반환한다.
        # 이렇게 하면 Airflow UI에서 backfill DAG의 입력/출력 흐름을 안전하게 확인할 수 있다.
        return {
            "collectionMode": window_plan["collectionMode"],
            "windowCount": window_plan["windowCount"],
            "readyForCollection": True,
        }

    backfill_window_plan = build_backfill_window_plan()
    summarize_backfill_plan(backfill_window_plan)
