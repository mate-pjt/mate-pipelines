import pendulum

from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.backend.client import post_source_payload_to_backend
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.client import INCREMENTAL_INQRY_DIVS
from mate_pipelines.nara.payloads import (
    BID_NOTICE_LIST_ENDPOINT_PATH,
    DEFAULT_BID_NOTICE_LIST_URL,
    collect_bid_notice_source_payload,
)
from mate_pipelines.nara.window import build_incremental_window
from mate_pipelines.runtime_config import (
    get_env,
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)


KST = "Asia/Seoul"
DEFAULT_WINDOW_MINUTES = 30
DEFAULT_OVERLAP_MINUTES = 0
DEFAULT_NUM_OF_ROWS = 100
DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


# 이 DAG는 서비스 운영 중 계속 도는 증분 수집용 DAG다.
# 30분마다 실행되며, 각 실행은 직전 30분 window를 담당한다.
# 현재 최소 구현은 등록일시 기준과 변경일시 기준 page 1을 각각 수집해서 backend로 넘긴다.
# 이후 pagination을 붙이면 각 조회구분별로 page 계획을 확장할 수 있다.
with DAG(
    dag_id="nara_bid_incremental_sync",
    description="Collect 30-minute incremental Nara bid notice pages and send them to mate-backend.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/30 * * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "window_minutes": DEFAULT_WINDOW_MINUTES,
        "overlap_minutes": DEFAULT_OVERLAP_MINUTES,
        "page_no": DEFAULT_PAGE_NO,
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
            window_minutes=int(params["window_minutes"]),
            overlap_minutes=int(params["overlap_minutes"]),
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

    @task(
        task_id="collect_registered_bid_notice_page",
        **build_nara_http_task_kwargs(),
    )
    def collect_registered_bid_notice_page(collection_plan: dict[str, object]) -> dict[str, object]:
        # inqryDiv=1은 "등록일시 기준" 조회다. 새로 등록된 공고를 따라가기 위해 사용한다.
        return collect_incremental_bid_notice_page(
            collection_plan=collection_plan,
            inqry_div=INCREMENTAL_INQRY_DIVS[0].value,
        )

    @task(
        task_id="collect_changed_bid_notice_page",
        **build_nara_http_task_kwargs(),
    )
    def collect_changed_bid_notice_page(collection_plan: dict[str, object]) -> dict[str, object]:
        # inqryDiv=3은 "변경일시 기준" 조회다. 이미 등록된 뒤 수정된 공고를 따라가기 위해 사용한다.
        return collect_incremental_bid_notice_page(
            collection_plan=collection_plan,
            inqry_div=INCREMENTAL_INQRY_DIVS[1].value,
        )

    def collect_incremental_bid_notice_page(
        collection_plan: dict[str, object],
        inqry_div: str,
    ) -> dict[str, object]:
        # 등록일시/변경일시 수집 task가 공유하는 실제 수집 로직이다.
        # @task가 붙지 않은 일반 함수라서 Airflow task로 보이지 않고, 위의 두 task 안에서만 실행된다.
        context = get_current_context()
        params = context["params"]
        query_window = collection_plan["queryWindow"]
        if not isinstance(query_window, dict):
            raise ValueError("Incremental collection plan does not contain queryWindow")

        return collect_bid_notice_source_payload(
            nara_base_url=get_env("NARA_BID_NOTICE_LIST_URL", DEFAULT_BID_NOTICE_LIST_URL),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            query_window=query_window,
            page_no=int(params["page_no"]),
            num_of_rows=get_env_int("NARA_NUM_OF_ROWS", DEFAULT_NUM_OF_ROWS),
            inqry_div=inqry_div,
            timeout_seconds=get_env_int("NARA_HTTP_TIMEOUT_SECONDS", DEFAULT_TIMEOUT_SECONDS),
        )

    @task(task_id="post_registered_source_payload_to_backend")
    def post_registered_source_payload(source_payload: dict[str, object]) -> dict[str, object]:
        return post_incremental_source_payload(source_payload)

    @task(task_id="post_changed_source_payload_to_backend")
    def post_changed_source_payload(source_payload: dict[str, object]) -> dict[str, object]:
        return post_incremental_source_payload(source_payload)

    def post_incremental_source_payload(source_payload: dict[str, object]) -> dict[str, object]:
        # backend 전송 로직도 두 조회구분 task가 공유한다.
        # token은 선택값이며, 설정되어 있을 때만 Authorization header로 들어간다.
        endpoint_url = join_url(
            get_required_env("MATE_BACKEND_BASE_URL"),
            BID_NOTICE_LIST_ENDPOINT_PATH,
        )

        return post_source_payload_to_backend(
            endpoint_url=endpoint_url,
            request_payload=source_payload,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        )

    incremental_query_window = build_incremental_query_window()
    incremental_collection_plan = build_incremental_collection_plan(incremental_query_window)
    registered_source_payload = collect_registered_bid_notice_page(incremental_collection_plan)
    changed_source_payload = collect_changed_bid_notice_page(incremental_collection_plan)

    post_registered_source_payload(registered_source_payload)
    post_changed_source_payload(changed_source_payload)
