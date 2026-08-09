import logging

from mate_pipelines.backend.client import (
    fetch_license_limit_collection_targets,
    post_source_payload_to_backend,
)
from mate_pipelines.nara.license_limit_payloads import (
    DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS,
    DEFAULT_LICENSE_LIMIT_URL,
    LICENSE_LIMIT_ENDPOINT_PATH,
    build_remaining_license_limit_page_plans,
    collect_license_limit_source_payload,
)
from mate_pipelines.runtime_config import (
    get_env,
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)


DEFAULT_TIMEOUT_SECONDS = 10
LICENSE_LIMIT_TARGET_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notices/license-limit-collection-targets"
)
LOGGER = logging.getLogger(__name__)


def _optional_param(params: dict[str, object], name: str) -> str | None:
    value = params.get(name)
    if isinstance(value, str) and value.strip():
        return value
    return None


def _optional_bool_param(params: dict[str, object], name: str) -> bool | None:
    value = params.get(name)
    if value in (None, ""):
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        normalized = value.strip().lower()
        if normalized in ("true", "1", "yes", "y"):
            return True
        if normalized in ("false", "0", "no", "n"):
            return False
        raise ValueError(f"{name} must be a boolean value")
    if isinstance(value, int):
        if value in (0, 1):
            return bool(value)
        raise ValueError(f"{name} must be a boolean value")
    if isinstance(value, float):
        if value in (0.0, 1.0):
            return bool(value)
        raise ValueError(f"{name} must be a boolean value")
    raise ValueError(f"{name} must be a boolean value")


def _required_bool_param(params: dict[str, object], name: str) -> bool:
    return bool(_optional_bool_param(params, name))


def _required_positive_int_param(params: dict[str, object], name: str) -> int:
    value = int(params[name])
    if value < 1:
        raise ValueError(f"{name} must be greater than or equal to 1")
    return value


def _license_limit_num_of_rows_from_params(params: dict[str, object]) -> int:
    value = params.get("num_of_rows")
    if isinstance(value, str) and not value.strip():
        resolved_num_of_rows = get_env_int(
            "NARA_LICENSE_LIMIT_NUM_OF_ROWS",
            DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS,
        )
    else:
        resolved_num_of_rows = int(value)
    if resolved_num_of_rows < 1:
        raise ValueError("num_of_rows must be greater than or equal to 1")
    return resolved_num_of_rows


def build_license_limit_collection_plan(
    params: dict[str, object],
) -> dict[str, object]:
    return {
        "mode": str(params["mode"]),
        "businessType": _optional_param(params, "business_type"),
        "limit": _required_positive_int_param(params, "limit"),
        "includeFailed": _required_bool_param(params, "include_failed"),
        "onlyOpen": _optional_bool_param(params, "only_open"),
        "fromBidNoticeDate": _optional_param(params, "from_bid_notice_date"),
        "toBidNoticeDate": _optional_param(params, "to_bid_notice_date"),
        "numOfRows": _license_limit_num_of_rows_from_params(params),
    }


def fetch_license_limit_targets(
    collection_plan: dict[str, object],
) -> list[dict[str, object]]:
    endpoint_url = join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        LICENSE_LIMIT_TARGET_ENDPOINT_PATH,
    )
    return fetch_license_limit_collection_targets(
        endpoint_url=endpoint_url,
        limit=int(collection_plan["limit"]),
        business_type=collection_plan["businessType"],
        mode=str(collection_plan["mode"]),
        include_failed=bool(collection_plan["includeFailed"]),
        only_open=collection_plan["onlyOpen"],
        from_bid_notice_date=collection_plan["fromBidNoticeDate"],
        to_bid_notice_date=collection_plan["toBidNoticeDate"],
        timeout_seconds=get_env_int(
            "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
            DEFAULT_TIMEOUT_SECONDS,
        ),
        auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
    )


def build_license_limit_target_plans(
    target_bid_notices: list[dict[str, object]],
    collection_plan: dict[str, object],
) -> list[dict[str, object]]:
    return [
        {
            "bidNtceNo": target_bid_notice.get("bidNtceNo"),
            "bidNtceOrd": target_bid_notice.get("bidNtceOrd"),
            "pageNo": 1,
            "numOfRows": collection_plan["numOfRows"],
        }
        for target_bid_notice in target_bid_notices
    ]


def collect_license_limit_source_payload_for_plan(
    target_plan: dict[str, object],
) -> dict[str, object]:
    bid_ntce_no = target_plan.get("bidNtceNo")
    bid_ntce_ord = target_plan.get("bidNtceOrd")
    if not isinstance(bid_ntce_no, str) or not bid_ntce_no:
        raise ValueError("License-limit target does not contain bidNtceNo")
    if not isinstance(bid_ntce_ord, str) or not bid_ntce_ord:
        raise ValueError("License-limit target does not contain bidNtceOrd")
    return collect_license_limit_source_payload(
        nara_base_url=get_env("NARA_LICENSE_LIMIT_URL", DEFAULT_LICENSE_LIMIT_URL),
        service_key=get_required_env("NARA_SERVICE_KEY"),
        bid_ntce_no=bid_ntce_no,
        bid_ntce_ord=bid_ntce_ord,
        page_no=int(target_plan["pageNo"]),
        num_of_rows=int(target_plan["numOfRows"]),
        timeout_seconds=get_env_int(
            "NARA_LICENSE_LIMIT_HTTP_TIMEOUT_SECONDS",
            DEFAULT_TIMEOUT_SECONDS,
        ),
    )


def post_license_limit_source_payload_to_backend(
    source_payload: dict[str, object],
) -> dict[str, object]:
    endpoint_url = join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        LICENSE_LIMIT_ENDPOINT_PATH,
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
    request_params = source_payload.get("requestParams")
    if not isinstance(request_params, dict):
        request_params = {}
    LOGGER.info(
        "Posted license-limit source payload to backend "
        "requestKey=%s bidNtceNo=%s bidNtceOrd=%s pageNo=%s status=%s duplicate=%s",
        source_payload.get("requestKey"),
        source_payload.get("bidNtceNo"),
        source_payload.get("bidNtceOrd"),
        request_params.get("pageNo"),
        response_payload.get("status"),
        response_payload.get("duplicate"),
    )
    return response_payload


def build_remaining_page_plans(
    first_source_payloads: list[dict[str, object]],
) -> list[dict[str, object]]:
    return build_remaining_license_limit_page_plans(first_source_payloads)
