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
from mate_pipelines.nara.license_limit_collection import (
    LicenseLimitPayloadError,
    collect_license_limit_window_source_payload,
    get_license_limit_page_total_count,
)
from mate_pipelines.nara.license_limit_payloads import (
    DEFAULT_LICENSE_LIMIT_URL,
    LICENSE_LIMIT_ENDPOINT_PATH,
)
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
LICENSE_LIMIT_COLLECTION_OPERATION = "LICENSE_LIMIT"
LOGGER = get_pipeline_logger(__name__)


def collect_license_limit_window_page(
    collection_plan: dict[str, object],
) -> dict[str, object]:
    query_window = collection_plan["queryWindow"]
    if not isinstance(query_window, dict):
        raise ValueError("license-limit collection plan does not contain queryWindow")

    return execute_remote_call(
        action=lambda: collect_license_limit_window_source_payload(
            nara_base_url=get_env(
                "NARA_LICENSE_LIMIT_URL",
                DEFAULT_LICENSE_LIMIT_URL,
            ),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            query_window=query_window,
            page_no=int(collection_plan["pageNo"]),
            num_of_rows=int(collection_plan["numOfRows"]),
            timeout_seconds=get_env_int(
                "NARA_LICENSE_LIMIT_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            collection_run_id=int(collection_plan["collectionRunId"]),
            collection_operation=str(collection_plan["collectionOperation"]),
            inqry_div=str(collection_plan["inqryDiv"]),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
        success_message="source_page_collected",
        context=PipelineLogContext(
            operation=LICENSE_LIMIT_COLLECTION_OPERATION,
            remote_system="NARA",
            collection_run_id=int(collection_plan["collectionRunId"]),
            page_no=int(collection_plan["pageNo"]),
        ),
        success_context_builder=collected_page_log_context,
    )


def _post_source_payload(
    endpoint_path: str,
    source_payload: dict[str, object],
    operation: str,
) -> dict[str, object]:
    return deliver_source_payload(
        source_payload,
        endpoint_path=endpoint_path,
        operation=operation,
        logger=LOGGER,
        default_timeout_seconds=DEFAULT_TIMEOUT_SECONDS,
    )


def sync_license_limit_window_page(
    collection_plan: dict[str, object],
) -> dict[str, int]:
    try:
        return sync_paginated_page(
            collection_plan,
            collect_source_payload=collect_license_limit_window_page,
            deliver_source_payload=lambda source_payload: _post_source_payload(
                LICENSE_LIMIT_ENDPOINT_PATH,
                source_payload,
                LICENSE_LIMIT_COLLECTION_OPERATION,
            ),
            get_total_count=get_license_limit_page_total_count,
        )
    except PagePayloadError as error:
        raise AirflowFailException(
            "Nara license-limit response does not contain payloadJson object"
        ) from error
    except LicenseLimitPayloadError as error:
        raise AirflowFailException(
            "Nara license-limit response contract is invalid"
        ) from error


def _collection_run_operation_complete_url(collection_run_id: int) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{LICENSE_LIMIT_COLLECTION_OPERATION}/complete"
        ),
    )


def complete_license_limit_operation_runtime(
    collection_context: dict[str, object],
) -> dict[str, object]:
    collection_run_id = int(collection_context["collectionRunId"])
    return execute_remote_call(
        action=lambda: complete_collection_operation(
            endpoint_url=_collection_run_operation_complete_url(collection_run_id),
            collection_run_id=collection_run_id,
            operation=LICENSE_LIMIT_COLLECTION_OPERATION,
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
            operation=LICENSE_LIMIT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=backend_response_log_context,
    )
