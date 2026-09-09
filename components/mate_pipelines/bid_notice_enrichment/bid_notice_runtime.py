from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend.client import complete_collection_operation
from mate_pipelines.bid_notice_enrichment.page_lifecycle import (
    PagePayloadError,
    sync_paginated_page,
)
from mate_pipelines.bid_notice_enrichment.source_payload_runtime import (
    backend_response_log_context,
    collected_page_log_context,
    deliver_source_payload,
)
from mate_pipelines.nara.bid_notice_collection import (
    BidNoticePayloadError,
    collect_bid_notice_page_source_payload,
    get_bid_notice_page_total_count,
)
from mate_pipelines.nara.bid_notice_sources import (
    get_bid_notice_source_config,
)
from mate_pipelines.nara.client import InqryDiv
from mate_pipelines.nara.payloads import BID_NOTICE_LIST_ENDPOINT_PATH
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


DEFAULT_TIMEOUT_SECONDS = 10
BID_NOTICE_COLLECTION_OPERATION = "BID_NOTICE_LIST"
LOGGER = get_pipeline_logger(__name__)


def collect_bid_notice_page(
    collection_plan: dict[str, object],
) -> dict[str, object]:
    source_config = get_bid_notice_source_config(
        str(collection_plan["businessType"])
    )
    return execute_remote_call(
        action=lambda: collect_bid_notice_page_source_payload(
            collection_plan,
            source_config=source_config,
            nara_base_url=get_env(
                source_config.url_env_name,
                source_config.default_url,
            ),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            timeout_seconds=get_env_int(
                "NARA_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
        success_message="source_page_collected",
        context=PipelineLogContext(
            operation=BID_NOTICE_COLLECTION_OPERATION,
            remote_system="NARA",
            collection_run_id=int(collection_plan["collectionRunId"]),
            business_type=source_config.business_type.value,
            query_type=InqryDiv(str(collection_plan["inqryDiv"])).name,
            page_no=int(collection_plan["pageNo"]),
        ),
        success_context_builder=collected_page_log_context,
    )


def _post_source_payload(
    endpoint_path: str,
    source_payload: dict[str, object],
    operation: str,
    *,
    business_type: str,
) -> dict[str, object]:
    return deliver_source_payload(
        source_payload,
        endpoint_path=endpoint_path,
        operation=operation,
        logger=LOGGER,
        default_timeout_seconds=DEFAULT_TIMEOUT_SECONDS,
        business_type=business_type,
    )


def sync_bid_notice_page(
    collection_plan: dict[str, object],
) -> dict[str, int]:
    business_type = get_bid_notice_source_config(
        str(collection_plan["businessType"])
    ).business_type.value
    try:
        return sync_paginated_page(
            collection_plan,
            collect_source_payload=collect_bid_notice_page,
            deliver_source_payload=lambda source_payload: _post_source_payload(
                BID_NOTICE_LIST_ENDPOINT_PATH,
                source_payload,
                BID_NOTICE_COLLECTION_OPERATION,
                business_type=business_type,
            ),
            get_total_count=get_bid_notice_page_total_count,
        )
    except PagePayloadError as error:
        raise AirflowFailException(
            "Nara bid notice response does not contain payloadJson object"
        ) from error
    except BidNoticePayloadError as error:
        raise AirflowFailException(
            "Nara bid notice response contract is invalid"
        ) from error


def _collection_run_operation_complete_url(collection_run_id: int) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{BID_NOTICE_COLLECTION_OPERATION}/complete"
        ),
    )


def complete_bid_notice_operation(
    collection_context: dict[str, object],
) -> dict[str, object]:
    collection_run_id = int(collection_context["collectionRunId"])
    return execute_remote_call(
        action=lambda: complete_collection_operation(
            endpoint_url=_collection_run_operation_complete_url(collection_run_id),
            collection_run_id=collection_run_id,
            operation=BID_NOTICE_COLLECTION_OPERATION,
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
            operation=BID_NOTICE_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=backend_response_log_context,
    )
