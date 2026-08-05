import logging

import pendulum

from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.backend.client import (
    fetch_license_limit_collection_targets,
    post_source_payload_to_backend,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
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


KST = "Asia/Seoul"
DEFAULT_TARGET_LIMIT = 100
DEFAULT_TIMEOUT_SECONDS = 10
LOGGER = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}

LICENSE_LIMIT_TARGET_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notices/license-limit-collection-targets"
)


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
    optional_value = _optional_bool_param(params, name)
    return bool(optional_value)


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


# 이 DAG는 backend가 선정한 공고 목록을 기준으로 나라장터 면허제한 원문을 수집한다.
# Airflow는 면허제한을 해석하지 않고, 공고별 원문 JSON을 backend ingest API로 전달한다.
with DAG(
    dag_id="nara_bid_notice_license_limit_target_sync",
    description="Collect Nara bid notice license-limit raw payloads and send them to mate-backend.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="40 3 * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "mode": "RECENT",
        "business_type": "공사",
        "limit": DEFAULT_TARGET_LIMIT,
        "include_failed": False,
        "only_open": "",
        "from_bid_notice_date": "",
        "to_bid_notice_date": "",
        "num_of_rows": "",
    },
    tags=["mate", "nara", "bid-notice", "license-limit"],
) as dag:
    @task(task_id="build_license_limit_collection_plan")
    def build_license_limit_collection_plan() -> dict[str, object]:
        # 이번 실행에서 어떤 공고들을 대상으로 삼을지 backend target API에 전달할 조건을 만든다.
        context = get_current_context()
        params = context["params"]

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

    @task(task_id="fetch_license_limit_collection_targets")
    def fetch_license_limit_targets(collection_plan: dict[str, object]) -> list[dict[str, object]]:
        # backend가 이미 저장된 공고 중 면허제한 수집이 필요한 대상을 골라준다.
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

    @task(task_id="build_license_limit_target_plans")
    def build_license_limit_target_plans(
        target_bid_notices: list[dict[str, object]],
        collection_plan: dict[str, object],
    ) -> list[dict[str, object]]:
        # backend가 준 대상 공고마다 나라장터 호출에 필요한 실행 조건을 붙인다.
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

    @task(
        task_id="collect_first_license_limit_source_payload",
        **build_nara_http_task_kwargs(),
    )
    def collect_first_license_limit_source_payload(
        target_plan: dict[str, object],
    ) -> dict[str, object]:
        # 공고 하나의 면허제한 첫 page를 나라장터에서 가져와 backend ingest body로 감싼다.
        return collect_license_limit_source_payload_for_plan(target_plan)

    @task(
        task_id="collect_remaining_license_limit_source_payload",
        **build_nara_http_task_kwargs(),
    )
    def collect_remaining_license_limit_source_payload(
        target_plan: dict[str, object],
    ) -> dict[str, object]:
        # 첫 page 응답에서 추가 page가 필요하다고 확인된 공고의 나머지 page를 수집한다.
        return collect_license_limit_source_payload_for_plan(target_plan)

    def post_license_limit_source_payload_to_backend(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        # backend는 원문 저장, 정규화, 공고-업종 색인 생성을 담당한다.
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

    @task(task_id="post_first_license_limit_source_payload_to_backend")
    def post_first_license_limit_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return post_license_limit_source_payload_to_backend(source_payload)

    @task(task_id="post_remaining_license_limit_source_payload_to_backend")
    def post_remaining_license_limit_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return post_license_limit_source_payload_to_backend(source_payload)

    @task(task_id="build_remaining_license_limit_page_plans")
    def build_remaining_license_limit_page_plans_task(
        first_source_payloads: list[dict[str, object]],
    ) -> list[dict[str, object]]:
        # 공고별 첫 page 응답의 totalCount를 보고 page 2 이상이 필요한 공고만 추가 계획을 만든다.
        return build_remaining_license_limit_page_plans(first_source_payloads)

    license_limit_collection_plan = build_license_limit_collection_plan()
    target_bid_notices = fetch_license_limit_targets(license_limit_collection_plan)
    license_limit_target_plans = build_license_limit_target_plans(
        target_bid_notices,
        license_limit_collection_plan,
    )
    license_limit_source_payloads = collect_first_license_limit_source_payload.expand(
        target_plan=license_limit_target_plans,
    )
    post_first_license_limit_source_payload.expand(
        source_payload=license_limit_source_payloads
    )

    remaining_license_limit_page_plans = build_remaining_license_limit_page_plans_task(
        license_limit_source_payloads,
    )
    remaining_license_limit_source_payloads = (
        collect_remaining_license_limit_source_payload.expand(
            target_plan=remaining_license_limit_page_plans,
        )
    )
    post_remaining_license_limit_source_payload.expand(
        source_payload=remaining_license_limit_source_payloads
    )
