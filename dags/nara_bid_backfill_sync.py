import pendulum
from datetime import timedelta

from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.backend.client import post_source_payload_to_backend
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.bid_notice_sources import CONSTRUCTION_BID_NOTICE_SOURCE
from mate_pipelines.nara.client import InqryDiv
from mate_pipelines.nara.payloads import (
    BID_NOTICE_LIST_ENDPOINT_PATH,
    collect_bid_notice_source_payload,
)
from mate_pipelines.nara.window import build_daily_windows
from mate_pipelines.runtime_config import (
    get_env,
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)


KST = "Asia/Seoul"
DEFAULT_NUM_OF_ROWS = 100
DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


# 이 DAG는 과거/전체 데이터를 채우기 위한 수동 실행용 DAG다.
# 예를 들어 2024-01-01부터 오늘까지의 공고 원본을 하루 단위로 다시 수집할 때 사용한다.
# 기존 수동 경로는 첫 번째 하루 window의 page 1만 수집한다.
# 명시적인 bound 경로만 서버에 고정된 계획과 시도 소유권으로 전체 페이지를 진행한다.
with DAG(
    dag_id="nara_bid_backfill_sync",
    description="Collect a legacy manual page or an explicitly enabled server-bound range attempt.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "start_date": "2024-01-01",
        "end_date": "2024-01-01",
        "page_no": DEFAULT_PAGE_NO,
        "inqry_div": InqryDiv.REGISTERED_AT.value,
    },
    tags=["mate", "nara", "bid-notice", "backfill"],
) as dag:
    @task.branch(task_id="select_backfill_execution", retries=0)
    def select_backfill_execution() -> str:
        """예약된 실행은 정확한 세 ID와 opt-in을 요구하고 기존 수동 입력은 legacy로 보낸다."""
        from mate_pipelines.backfill.bound_bootstrap import bound_identity
        from mate_pipelines.backfill.bound_contract import require

        context = get_current_context()
        run = context["dag_run"]
        identity = bound_identity(run.conf or {}, run.run_id)
        if identity is None:
            return "build_backfill_window_plan"
        require(get_env("NARA_RANGE_BACKFILL_ENABLED", "false") == "true")
        return "execute_bound_attempt"

    @task(task_id="execute_bound_attempt", **build_nara_http_task_kwargs(
        retries=0, execution_timeout=timedelta(seconds=1830)))
    def execute_bound_attempt_task() -> dict:
        """동일 서버 시도만 실행하고 원문·비밀값 대신 작은 종료 사실만 XCom에 남긴다."""
        from mate_pipelines.backfill.bound_execution import execute_bound_attempt
        from mate_pipelines.backfill.bound_runtime_config import load_bound_runtime

        context = get_current_context()
        run = context["dag_run"]
        runtime = load_bound_runtime()
        return execute_bound_attempt(conf=run.conf or {}, dag_run_id=run.run_id, runtime=runtime,
            enabled=get_env("NARA_RANGE_BACKFILL_ENABLED", "false") == "true")

    @task(task_id="build_backfill_window_plan")
    def build_backfill_window_plan() -> dict[str, object]:
        # Airflow UI에서 수동 실행할 때 입력한 params를 읽는다.
        # start_date/end_date는 "어느 날짜부터 어느 날짜까지 다시 수집할지"를 뜻한다.
        context = get_current_context()
        params = context["params"]
        start_date = params["start_date"]
        end_date = params["end_date"]

        # build_daily_windows는 날짜 범위를 나라장터 조회용 하루 window 목록으로 바꾼다.
        # 최소 연결 단계에서는 첫 번째 window만 선택하고, 이후 slice에서 여러 날짜 fan-out으로 확장한다.
        windows = build_daily_windows(start_date=start_date, end_date=end_date)

        return {
            "collectionMode": "BACKFILL",
            "startDate": start_date,
            "endDate": end_date,
            "windowCount": len(windows),
            "firstWindow": windows[0] if windows else None,
            "lastWindow": windows[-1] if windows else None,
        }

    @task(task_id="select_backfill_window")
    def select_backfill_window(window_plan: dict[str, object]) -> dict[str, str]:
        # 현재는 전체 날짜 범위 중 첫 번째 하루만 실제 수집한다.
        # 여러 날짜를 한 번에 처리하는 dynamic task mapping은 pagination과 함께 다음 단계에서 확장한다.
        first_window = window_plan["firstWindow"]
        if not isinstance(first_window, dict):
            raise ValueError("Backfill window plan does not contain a first window")

        return first_window

    @task(
        task_id="collect_bid_notice_page",
        **build_nara_http_task_kwargs(),
    )
    def collect_bid_notice_page(query_window: dict[str, str]) -> dict[str, object]:
        # 나라장터 service key는 비밀값이므로 XCom으로 넘기지 않고 task 실행 중 환경변수에서 직접 읽는다.
        # 이 task의 반환값은 backend로 보낼 source payload request body다.
        context = get_current_context()
        params = context["params"]

        return collect_bid_notice_source_payload(
            nara_base_url=get_env(
                CONSTRUCTION_BID_NOTICE_SOURCE.url_env_name,
                CONSTRUCTION_BID_NOTICE_SOURCE.default_url,
            ),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            query_window=query_window,
            page_no=int(params["page_no"]),
            num_of_rows=get_env_int("NARA_NUM_OF_ROWS", DEFAULT_NUM_OF_ROWS),
            inqry_div=InqryDiv(params["inqry_div"]),
            timeout_seconds=get_env_int("NARA_HTTP_TIMEOUT_SECONDS", DEFAULT_TIMEOUT_SECONDS),
            source_operation=CONSTRUCTION_BID_NOTICE_SOURCE.source_operation,
        )

    @task(task_id="post_source_payload_to_backend")
    def post_source_payload(source_payload: dict[str, object]) -> dict[str, object]:
        # backend token도 선택적 비밀값이므로 task 내부에서만 읽고 로그/XCom으로 반환하지 않는다.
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

    execution_branch = select_backfill_execution()
    bound_execution = execute_bound_attempt_task()
    backfill_window_plan = build_backfill_window_plan()
    execution_branch >> [bound_execution, backfill_window_plan]
    backfill_window = select_backfill_window(backfill_window_plan)
    source_payload = collect_bid_notice_page(backfill_window)
    post_source_payload(source_payload)
