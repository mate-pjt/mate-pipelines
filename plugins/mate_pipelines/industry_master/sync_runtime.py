import logging

import pendulum

from mate_pipelines.backend.client import post_source_payload_to_backend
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
DEFAULT_TIMEOUT_SECONDS = 10
MAX_INDUSTRY_MASTER_NUM_OF_ROWS = 999
LOGGER = logging.getLogger(__name__)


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


def build_collection_plan(
    *,
    params: dict[str, object],
    logical_date,
) -> dict[str, object]:
    return {
        "snapshotDate": _snapshot_date_from_params(params, logical_date),
        "pageNo": _page_no_from_params(params),
        "numOfRows": _num_of_rows_from_params(params),
    }


def collect_industry_master_page(
    collection_plan: dict[str, object],
) -> dict[str, object]:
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


def build_remaining_page_plans(
    collection_plan: dict[str, object],
    first_source_payload: dict[str, object],
) -> list[dict[str, object]]:
    return build_remaining_industry_master_page_plans(
        collection_plan=collection_plan,
        first_source_payload=first_source_payload,
    )


def post_industry_source_payload(
    source_payload: dict[str, object],
) -> dict[str, object]:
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
