import logging

import pendulum

from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.backend.client import post_source_payload_to_backend
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.industry_payloads import (
    DEFAULT_INDUSTRY_MASTER_NUM_OF_ROWS,
    DEFAULT_INDUSTRY_MASTER_URL,
    INDUSTRY_MASTER_ENDPOINT_PATH,
    build_remaining_industry_master_page_plans,
    collect_industry_master_source_payload,
)
from mate_pipelines.runtime_config import (
    get_env,
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)


KST = "Asia/Seoul"
DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10
MAX_INDUSTRY_MASTER_NUM_OF_ROWS = 999
LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


def _snapshot_date_from_params(params: dict[str, object], logical_date) -> str:
    snapshot_date = params.get("snapshot_date")
    if isinstance(snapshot_date, str) and snapshot_date.strip():
        return pendulum.parse(snapshot_date.strip(), tz=KST).to_date_string()

    return logical_date.in_timezone(KST).to_date_string()


def _page_no_from_params(params: dict[str, object]) -> int:
    try:
        page_no = int(params["page_no"])
    except (TypeError, ValueError) as exc:
        raise ValueError(f"page_no must be an integer: {params.get('page_no')}") from exc

    if page_no < 1:
        raise ValueError(f"page_no must be greater than or equal to 1: {page_no}")

    return page_no


def _num_of_rows_from_params(params: dict[str, object]) -> int:
    num_of_rows = params.get("num_of_rows")
    if isinstance(num_of_rows, str) and not num_of_rows.strip():
        resolved_num_of_rows = get_env_int(
            "NARA_INDUSTRY_MASTER_NUM_OF_ROWS",
            DEFAULT_INDUSTRY_MASTER_NUM_OF_ROWS,
        )
    else:
        try:
            resolved_num_of_rows = int(num_of_rows)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"num_of_rows must be an integer: {num_of_rows}") from exc

    if not 1 <= resolved_num_of_rows <= MAX_INDUSTRY_MASTER_NUM_OF_ROWS:
        raise ValueError(
            "num_of_rows must be between 1 and "
            f"{MAX_INDUSTRY_MASTER_NUM_OF_ROWS}: {resolved_num_of_rows}"
        )

    return resolved_num_of_rows


def _industry_item_count(source_payload: dict[str, object]) -> int | None:
    payload_json = source_payload.get("payloadJson")
    if not isinstance(payload_json, dict):
        return None

    response = payload_json.get("response")
    if not isinstance(response, dict):
        return None

    body = response.get("body")
    if not isinstance(body, dict):
        return None

    items = body.get("items")
    if isinstance(items, list):
        return len(items)
    if isinstance(items, dict):
        item = items.get("item")
        if isinstance(item, list):
            return len(item)
        if item is not None:
            return 1

    return None


# 이 DAG는 나라장터 업종 마스터 원문을 수집하는 snapshot DAG다.
# 업종 마스터는 공고보다 변경 빈도가 낮아서 매일 한 번 확인하고, 로컬에서는 수동 실행으로 검증한다.
# 첫 page에서 totalCount를 확인하고, 나머지 page는 동적 task mapping으로 page별 수집/전송한다.
with DAG(
    dag_id="nara_industry_master_sync",
    description="Collect Nara industry master raw pages and send them to mate-backend.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="20 3 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "snapshot_date": "",
        "page_no": DEFAULT_PAGE_NO,
        "num_of_rows": "",
    },
    tags=["mate", "nara", "industry-master"],
) as dag:
    @task(task_id="build_industry_collection_plan")
    def build_industry_collection_plan() -> dict[str, object]:
        # logical_date는 Airflow가 DAG run에 부여한 기준 시각이다.
        # snapshot_date가 비어 있으면 logical_date의 KST 날짜를 snapshot 기준일로 사용한다.
        context = get_current_context()
        params = context["params"]
        logical_date = context["logical_date"]

        return {
            "snapshotDate": _snapshot_date_from_params(params, logical_date),
            "pageNo": _page_no_from_params(params),
            "numOfRows": _num_of_rows_from_params(params),
        }

    @task(
        task_id="collect_first_industry_master_page",
        **build_nara_http_task_kwargs(),
    )
    def collect_first_industry_master_page(collection_plan: dict[str, object]) -> dict[str, object]:
        # service key는 비밀값이므로 XCom으로 넘기지 않고 task 실행 중 환경변수에서 읽는다.
        return collect_industry_master_source_payload(
            nara_base_url=get_env(
                "NARA_INDUSTRY_MASTER_URL",
                DEFAULT_INDUSTRY_MASTER_URL,
            ),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            snapshot_date=str(collection_plan["snapshotDate"]),
            page_no=int(collection_plan["pageNo"]),
            num_of_rows=int(collection_plan["numOfRows"]),
            timeout_seconds=get_env_int(
                "NARA_INDUSTRY_MASTER_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
        )

    @task(task_id="build_remaining_industry_page_plans")
    def build_remaining_industry_page_plans(
        collection_plan: dict[str, object],
        first_source_payload: dict[str, object],
    ) -> list[dict[str, object]]:
        # 첫 page 원문에서 totalCount를 읽어 page 2부터 마지막 page까지의 수집 계획을 만든다.
        # totalCount는 나라장터가 매번 내려주는 값이므로 업종 수가 바뀌어도 자동으로 반영된다.
        return build_remaining_industry_master_page_plans(
            collection_plan=collection_plan,
            first_source_payload=first_source_payload,
        )

    @task(
        task_id="collect_remaining_industry_master_page",
        **build_nara_http_task_kwargs(),
    )
    def collect_remaining_industry_master_page(collection_plan: dict[str, object]) -> dict[str, object]:
        return collect_industry_master_source_payload(
            nara_base_url=get_env(
                "NARA_INDUSTRY_MASTER_URL",
                DEFAULT_INDUSTRY_MASTER_URL,
            ),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            snapshot_date=str(collection_plan["snapshotDate"]),
            page_no=int(collection_plan["pageNo"]),
            num_of_rows=int(collection_plan["numOfRows"]),
            timeout_seconds=get_env_int(
                "NARA_INDUSTRY_MASTER_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
        )

    @task(task_id="post_first_industry_source_payload_to_backend")
    def post_first_industry_source_payload(source_payload: dict[str, object]) -> dict[str, object]:
        return post_industry_source_payload(source_payload)

    @task(task_id="post_remaining_industry_source_payload_to_backend")
    def post_remaining_industry_source_payload(source_payload: dict[str, object]) -> dict[str, object]:
        return post_industry_source_payload(source_payload)

    def post_industry_source_payload(source_payload: dict[str, object]) -> dict[str, object]:
        # backend token은 선택적 비밀값이며, 설정되어 있을 때만 Authorization header로 들어간다.
        endpoint_url = join_url(
            get_required_env("MATE_BACKEND_BASE_URL"),
            INDUSTRY_MASTER_ENDPOINT_PATH,
        )

        response_payload = post_source_payload_to_backend(
            endpoint_url=endpoint_url,
            request_payload=source_payload,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        )
        request_params = source_payload.get("requestParams", {})
        if not isinstance(request_params, dict):
            request_params = {}

        LOGGER.info(
            "industry_source_payload_posted",
            extra={
                "request_key": source_payload.get("requestKey"),
                "operation": source_payload.get("operation"),
                "page_no": request_params.get("pageNo"),
                "item_count": _industry_item_count(source_payload),
                "backend_status": response_payload.get("status"),
                "backend_duplicate": response_payload.get("duplicate"),
            },
        )

        return response_payload

    industry_collection_plan = build_industry_collection_plan()
    first_industry_source_payload = collect_first_industry_master_page(industry_collection_plan)
    post_first_industry_source_payload(first_industry_source_payload)

    remaining_industry_page_plans = build_remaining_industry_page_plans(
        industry_collection_plan,
        first_industry_source_payload,
    )
    remaining_industry_source_payloads = collect_remaining_industry_master_page.expand(
        collection_plan=remaining_industry_page_plans,
    )
    post_remaining_industry_source_payload.expand(
        source_payload=remaining_industry_source_payloads,
    )
