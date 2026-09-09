from typing import Any

from mate_pipelines.backend.client import post_source_payload_to_backend
from mate_pipelines.bid_notice_enrichment.page_lifecycle import SourcePayload
from mate_pipelines.nara.client import InqryDiv, count_nara_response_items
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
)
from mate_pipelines.runtime_config import (
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)
from mate_pipelines.task_execution import execute_remote_call


def source_payload_log_context(
    source_payload: SourcePayload,
    *,
    operation: str,
    remote_system: str,
    business_type: str | None = None,
) -> PipelineLogContext:
    request_params = source_payload.get("requestParams")
    if not isinstance(request_params, dict):
        request_params = {}

    request_key = source_payload.get("requestKey")
    collection_run_id = source_payload.get("collectionRunId")
    page_no = request_params.get("pageNo")
    try:
        query_type = InqryDiv(str(request_params.get("inqryDiv"))).name
    except ValueError:
        query_type = None

    return PipelineLogContext(
        operation=operation,
        remote_system=remote_system,
        collection_run_id=(
            collection_run_id
            if isinstance(collection_run_id, int)
            and not isinstance(collection_run_id, bool)
            else None
        ),
        request_key=request_key if isinstance(request_key, str) else None,
        business_type=business_type,
        query_type=query_type,
        page_no=(
            page_no
            if isinstance(page_no, int) and not isinstance(page_no, bool)
            else None
        ),
    )


def collected_page_log_context(source_payload: SourcePayload) -> PipelineLogContext:
    payload_json = source_payload.get("payloadJson")
    item_count = (
        count_nara_response_items(payload_json)
        if isinstance(payload_json, dict)
        else None
    )
    request_key = source_payload.get("requestKey")
    return PipelineLogContext(
        request_key=request_key if isinstance(request_key, str) else None,
        item_count=item_count,
    )


def backend_response_log_context(
    response_payload: dict[str, object],
) -> PipelineLogContext:
    status = response_payload.get(
        "status",
        response_payload.get("operationStatus", response_payload.get("runStatus")),
    )
    return PipelineLogContext(status=status if isinstance(status, str) else None)


def deliver_source_payload(
    source_payload: SourcePayload,
    *,
    endpoint_path: str,
    operation: str,
    logger: Any,
    default_timeout_seconds: int,
    business_type: str | None = None,
) -> dict[str, object]:
    endpoint_url = join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        endpoint_path,
    )
    return execute_remote_call(
        action=lambda: post_source_payload_to_backend(
            endpoint_url=endpoint_url,
            request_payload=source_payload,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                default_timeout_seconds,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=logger,
        success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
        success_message="source_payload_accepted",
        context=source_payload_log_context(
            source_payload,
            operation=operation,
            remote_system="MATE_BACKEND",
            business_type=business_type,
        ),
        success_context_builder=backend_response_log_context,
    )
