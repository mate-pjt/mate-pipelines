import pendulum

from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend.base_amount_client import (
    complete_base_amount_collection_operation,
)
from mate_pipelines.backend.client import (
    create_collection_run,
    fail_collection_operation,
    fetch_collection_operation_readiness,
    post_source_payload_to_backend,
)
from mate_pipelines.base_amount.shared_runtime import (
    backend_status_context,
    collection_run_operation_url,
)
from mate_pipelines.nara.base_amount_payloads import (
    BASE_AMOUNT_COLLECTION_OPERATION,
    BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH,
    DEFAULT_BASE_AMOUNT_NUM_OF_ROWS,
    BaseAmountPayloadError,
    build_remaining_base_amount_window_page_plans,
    collect_base_amount_window_source_payload,
    get_base_amount_source_config,
    get_base_amount_total_count,
)
from mate_pipelines.nara.client import count_nara_response_items
from mate_pipelines.nara.window import build_incremental_window
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
)
from mate_pipelines.runtime_config import (
    get_env,
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)
from mate_pipelines.task_execution import execute_remote_call


KST = "Asia/Seoul"
DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10
COLLECTION_RUN_ENDPOINT_PATH = "/internal/v1/nara/collection-runs"
FAILURE_ERROR_CODE = "PIPELINE_TASK_FAILED"
FAILURE_ERROR_MESSAGE = "A required base-amount WINDOW task failed"
LOGGER = get_pipeline_logger(__name__)


def _collection_run_key(
    query_window: dict[str, str],
    business_type: str,
) -> str:
    """공사 legacy key를 보존하고 신규 업무만 typed key로 분리한다."""

    config = get_base_amount_source_config(business_type)
    key_parts = ["NARA", "BASE_AMOUNT"]
    if config.business_type != "CONSTRUCTION":
        key_parts.append(config.business_type)
    key_parts.extend(
        (
            str(query_window["collectionMode"]),
            str(query_window["inqryBgnDt"]),
            str(query_window["inqryEndDt"]),
        )
    )
    return ":".join(key_parts)


def _manual_query_window(window_start: str, window_end: str) -> dict[str, str]:
    start = pendulum.parse(window_start, tz=KST).in_timezone(KST)
    end = pendulum.parse(window_end, tz=KST).in_timezone(KST)
    if end < start:
        raise ValueError("window_end must be greater than or equal to window_start")

    return {
        "collectionMode": "BACKFILL",
        "inqryBgnDt": start.format("YYYYMMDDHHmm"),
        "inqryEndDt": end.format("YYYYMMDDHHmm"),
        "windowStart": start.to_iso8601_string(),
        "windowEnd": end.to_iso8601_string(),
    }


def _optional_str_param(params: dict[str, object], name: str) -> str | None:
    value = params.get(name)
    if isinstance(value, str) and value.strip():
        return value.strip()

    return None


def _strict_int_param(
    params: dict[str, object],
    name: str,
    *,
    minimum: int,
) -> int:
    value = params.get(name)
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer greater than or equal to {minimum}")
    if isinstance(value, int):
        resolved_value = value
    elif isinstance(value, str):
        normalized_value = value.strip()
        if not normalized_value.isascii() or not normalized_value.isdecimal():
            raise ValueError(
                f"{name} must be an integer greater than or equal to {minimum}"
            )
        resolved_value = int(normalized_value)
    else:
        raise ValueError(f"{name} must be an integer greater than or equal to {minimum}")

    if resolved_value < minimum:
        raise ValueError(f"{name} must be greater than or equal to {minimum}")

    return resolved_value


def _positive_int_param_or_env(
    params: dict[str, object],
    name: str,
    env_name: str,
    default: int,
) -> int:
    value = params.get(name)
    if value is None or (isinstance(value, str) and not value.strip()):
        resolved_value = get_env_int(env_name, default)
        if resolved_value < 1:
            raise ValueError(f"{env_name} must be greater than or equal to 1")
        return resolved_value

    return _strict_int_param(params, name, minimum=1)


def build_window_collection_context(
    params: dict[str, object],
    logical_date: pendulum.DateTime,
) -> dict[str, object]:
    """스케줄·backfill 입력에서 세 업무가 공유할 결정적 WINDOW를 만든다."""

    window_start = _optional_str_param(params, "window_start")
    window_end = _optional_str_param(params, "window_end")

    if window_start or window_end:
        if not window_start or not window_end:
            raise ValueError("window_start and window_end must be provided together")
        query_window = _manual_query_window(window_start, window_end)
    else:
        query_window = build_incremental_window(
            logical_date=logical_date,
            window_minutes=_strict_int_param(
                params,
                "window_minutes",
                minimum=1,
            ),
            overlap_minutes=_strict_int_param(
                params,
                "overlap_minutes",
                minimum=0,
            ),
        )

    return {
        "queryWindow": query_window,
        "numOfRows": _positive_int_param_or_env(
            params,
            "num_of_rows",
            "NARA_BASE_AMOUNT_NUM_OF_ROWS",
            DEFAULT_BASE_AMOUNT_NUM_OF_ROWS,
        ),
    }


def build_business_window_collection_context(
    collection_window: dict[str, object],
    business_type: str,
) -> dict[str, object]:
    """공유 WINDOW를 업무별 독립 Collection Run context로 확장한다."""

    query_window = collection_window.get("queryWindow")
    if not isinstance(query_window, dict):
        raise ValueError("collection_window does not contain queryWindow object")
    config = get_base_amount_source_config(business_type)
    return {
        **collection_window,
        "businessType": config.business_type,
        "collectionRunKey": _collection_run_key(
            query_window,
            config.business_type,
        ),
    }


def create_window_collection_run(
    collection_window: dict[str, object],
) -> dict[str, object]:
    """검증된 업무별 key로 독립 Backend Collection Run을 멱등 생성한다."""

    query_window = collection_window.get("queryWindow")
    if not isinstance(query_window, dict):
        raise ValueError("collection_window does not contain queryWindow object")

    business_type = get_base_amount_source_config(
        collection_window.get("businessType")
    ).business_type
    run_payload = execute_remote_call(
        action=lambda: create_collection_run(
            endpoint_url=join_url(
                get_required_env("MATE_BACKEND_BASE_URL"),
                COLLECTION_RUN_ENDPOINT_PATH,
            ),
            collection_run_key=str(collection_window["collectionRunKey"]),
            collection_mode=str(query_window["collectionMode"]),
            window_start=str(query_window["windowStart"]),
            window_end=str(query_window["windowEnd"]),
            operations=[BASE_AMOUNT_COLLECTION_OPERATION],
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_RUN_CREATED,
        success_message="collection_run_created",
        context=PipelineLogContext(
            remote_system="MATE_BACKEND",
            business_type=business_type,
        ),
        success_context_builder=lambda response: PipelineLogContext(
            collection_run_id=int(response["collectionRunId"]),
            business_type=business_type,
        ),
    )

    return {
        **collection_window,
        "collectionRunId": int(run_payload["collectionRunId"]),
    }


def build_first_window_page_plan(
    collection_context: dict[str, object],
) -> dict[str, object]:
    """업무 유형과 Run ID를 유지한 첫 페이지 수집 plan을 만든다."""

    return {
        "queryWindow": collection_context["queryWindow"],
        "pageNo": DEFAULT_PAGE_NO,
        "numOfRows": collection_context["numOfRows"],
        "collectionRunId": collection_context["collectionRunId"],
        "collectionOperation": BASE_AMOUNT_COLLECTION_OPERATION,
        "businessType": collection_context["businessType"],
    }


def _source_payload_log_context(
    source_payload: dict[str, object],
    *,
    remote_system: str,
) -> PipelineLogContext:
    """원문·비밀값 없이 업무와 안전한 source 식별자만 로그 context로 만든다."""

    request_params = source_payload.get("requestParams")
    if not isinstance(request_params, dict):
        request_params = {}

    collection_run_id = source_payload.get("collectionRunId")
    request_key = source_payload.get("requestKey")
    page_no = request_params.get("pageNo")
    return PipelineLogContext(
        operation=BASE_AMOUNT_COLLECTION_OPERATION,
        remote_system=remote_system,
        business_type=(
            source_payload.get("businessType")
            if isinstance(source_payload.get("businessType"), str)
            else None
        ),
        collection_run_id=(
            collection_run_id
            if isinstance(collection_run_id, int)
            and not isinstance(collection_run_id, bool)
            else None
        ),
        request_key=request_key if isinstance(request_key, str) else None,
        page_no=(
            page_no
            if isinstance(page_no, int) and not isinstance(page_no, bool)
            else None
        ),
    )


def _collected_page_log_context(
    source_payload: dict[str, object],
) -> PipelineLogContext:
    payload = source_payload.get("payload")
    request_key = source_payload.get("requestKey")
    return PipelineLogContext(
        request_key=request_key if isinstance(request_key, str) else None,
        item_count=(
            count_nara_response_items(payload)
            if isinstance(payload, dict)
            else None
        ),
    )


def _readiness_log_context(
    readiness_payload: dict[str, object],
) -> PipelineLogContext:
    pending_payload_count = int(readiness_payload["pendingPayloadCount"])
    failed_payload_count = int(readiness_payload["failedPayloadCount"])
    ready_to_complete = readiness_payload["readyToComplete"] is True
    if failed_payload_count > 0 or (
        pending_payload_count == 0 and not ready_to_complete
    ):
        status = "FAILED"
    elif pending_payload_count > 0:
        status = "WAITING"
    else:
        status = "READY"

    return PipelineLogContext(
        status=status,
        source_payload_count=int(readiness_payload["sourcePayloadCount"]),
        pending_payload_count=pending_payload_count,
        processed_payload_count=int(readiness_payload["processedPayloadCount"]),
        partially_processed_payload_count=int(
            readiness_payload["partiallyProcessedPayloadCount"]
        ),
        failed_payload_count=failed_payload_count,
        item_count=int(readiness_payload["itemCount"]),
        failed_item_count=int(readiness_payload["failedItemCount"]),
    )


def _post_source_payload(source_payload: dict[str, object]) -> None:
    execute_remote_call(
        action=lambda: post_source_payload_to_backend(
            endpoint_url=join_url(
                get_required_env("MATE_BACKEND_BASE_URL"),
                BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH,
            ),
            request_payload=source_payload,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
        success_message="source_payload_accepted",
        context=_source_payload_log_context(
            source_payload,
            remote_system="MATE_BACKEND",
        ),
        success_context_builder=backend_status_context,
    )


def sync_window_page(
    collection_plan: dict[str, object],
) -> dict[str, object]:
    """업무별 WINDOW 원문 한 페이지를 수집·전달하고 제어값만 반환한다."""

    query_window = collection_plan.get("queryWindow")
    if not isinstance(query_window, dict):
        raise AirflowFailException(
            "Base-amount collection plan does not contain queryWindow object"
        )

    try:
        source_config = get_base_amount_source_config(
            collection_plan.get("businessType")
        )
    except BaseAmountPayloadError as error:
        raise AirflowFailException(
            "Base-amount collection plan businessType is invalid"
        ) from error

    source_payload = execute_remote_call(
        action=lambda: collect_base_amount_window_source_payload(
            nara_base_url=get_env(
                source_config.url_env_name,
                source_config.default_url,
            ),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            query_window=query_window,
            page_no=int(collection_plan["pageNo"]),
            num_of_rows=int(collection_plan["numOfRows"]),
            timeout_seconds=get_env_int(
                "NARA_BASE_AMOUNT_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            collection_run_id=int(collection_plan["collectionRunId"]),
            business_type=source_config.business_type,
            collection_operation=str(collection_plan["collectionOperation"]),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
        success_message="source_page_collected",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="NARA",
            business_type=source_config.business_type,
            collection_run_id=int(collection_plan["collectionRunId"]),
            page_no=int(collection_plan["pageNo"]),
        ),
        success_context_builder=_collected_page_log_context,
    )
    payload = source_payload.get("payload")
    if not isinstance(payload, dict):
        raise AirflowFailException(
            "Nara base-amount response does not contain payload object"
        )

    _post_source_payload(source_payload)

    try:
        total_count = get_base_amount_total_count(payload)
    except BaseAmountPayloadError as error:
        raise AirflowFailException(
            "Nara base-amount response contract is invalid"
        ) from error

    return {
        "pageNo": int(collection_plan["pageNo"]),
        "totalCount": total_count,
    }


def build_remaining_window_page_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    try:
        return build_remaining_base_amount_window_page_plans(
            collection_plan,
            first_page_result,
        )
    except BaseAmountPayloadError as error:
        raise AirflowFailException("Base-amount pagination plan is invalid") from error


def fetch_window_readiness(collection_run_id: int) -> dict[str, object]:
    return execute_remote_call(
        action=lambda: fetch_collection_operation_readiness(
            endpoint_url=collection_run_operation_url(
                collection_run_id,
                "readiness",
            ),
            collection_run_id=collection_run_id,
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.PROCESSING_READINESS_CHECKED,
        success_message="processing_readiness_checked",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=_readiness_log_context,
    )


def complete_window_operation(collection_run_id: int) -> None:
    execute_remote_call(
        action=lambda: complete_base_amount_collection_operation(
            endpoint_url=collection_run_operation_url(
                collection_run_id,
                "complete",
            ),
            collection_run_id=collection_run_id,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_OPERATION_COMPLETED,
        success_message="collection_operation_completed",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=backend_status_context,
    )


def fail_window_operation(collection_run_id: int) -> None:
    execute_remote_call(
        action=lambda: fail_collection_operation(
            endpoint_url=collection_run_operation_url(
                collection_run_id,
                "failure",
            ),
            collection_run_id=collection_run_id,
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            error_code=FAILURE_ERROR_CODE,
            error_message=FAILURE_ERROR_MESSAGE,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_OPERATION_FAILED,
        success_message="collection_operation_failed",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=backend_status_context,
    )
