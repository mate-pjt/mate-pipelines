from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.backend.purchase_item_client import (
    PURCHASE_ITEM_MANUAL_SUCCESS_STATUSES,
    PURCHASE_ITEM_MANUAL_TERMINAL_STATUSES,
    claim_purchase_item_manual_request,
    complete_purchase_item_manual_request,
    fail_purchase_item_manual_request,
    fetch_purchase_item_readiness,
    is_purchase_item_manual_ownership_conflict,
)
from mate_pipelines.nara.purchase_item_payloads import (
    DEFAULT_PURCHASE_ITEM_NUM_OF_ROWS,
    PURCHASE_ITEM_COLLECTION_OPERATION,
    get_purchase_item_source_config,
)
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
    log_pipeline_event,
)
from mate_pipelines.purchase_item_automatic import (
    sync_unresolved_purchase_item_target,
)
from mate_pipelines.runtime_config import (
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)
from mate_pipelines.task_execution import execute_remote_call

DEFAULT_TIMEOUT_SECONDS = 10
MANUAL_REQUESTS_ENDPOINT_PATH = (
    "/internal/v1/nara/purchase-item-collection-requests"
)
MANUAL_FAILURE_ERROR_CODE = "PURCHASE_ITEM_MANUAL_PIPELINE_FAILED"
MANUAL_FAILURE_ERROR_MESSAGE = (
    "A required purchase-item manual collection task failed"
)
LOGGER = get_pipeline_logger(__name__)


def _backend_url(path: str) -> str:
    return join_url(get_required_env("MATE_BACKEND_BASE_URL"), path)


def _manual_request_url(request_id: int, suffix: str) -> str:
    return _backend_url(f"{MANUAL_REQUESTS_ENDPOINT_PATH}/{request_id}/{suffix}")


def _readiness_url(collection_run_id: int) -> str:
    return _backend_url(
        f"/internal/v1/nara/collection-runs/{collection_run_id}"
        f"/operations/{PURCHASE_ITEM_COLLECTION_OPERATION}/readiness"
    )


def _positive_int(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise AirflowFailException(f"{field_name} must be a positive integer")
    return value


def _positive_env_int(name: str, default: int) -> int:
    try:
        value = get_env_int(name, default)
    except ValueError:
        raise AirflowFailException(f"{name} must be a positive integer") from None
    if value < 1:
        raise AirflowFailException(f"{name} must be a positive integer")
    return value


def _manual_context(
    claim_context: dict[str, object],
    *,
    remote_system: str | None = None,
) -> PipelineLogContext:
    return PipelineLogContext(
        operation=PURCHASE_ITEM_COLLECTION_OPERATION,
        remote_system=remote_system,
        collection_run_id=(
            int(claim_context["collectionRunId"])
            if claim_context.get("claimed") is True
            else None
        ),
        manual_request_id=int(claim_context["requestId"]),
        target_id=(
            int(claim_context["collectionTargetId"])
            if claim_context.get("claimed") is True
            else None
        ),
        business_type=(
            str(claim_context["businessType"])
            if claim_context.get("claimed") is True
            else None
        ),
        request_key=(
            str(claim_context["directRequestKey"])
            if claim_context.get("claimed") is True
            else None
        ),
    )


def _terminal_status_context(response: dict[str, object]) -> PipelineLogContext:
    status = response.get("status")
    return PipelineLogContext(status=status if isinstance(status, str) else None)


def resolve_manual_request_conf(conf: object) -> dict[str, int]:
    if not isinstance(conf, dict):
        raise AirflowFailException("DAG Run conf is required")
    for field_name in ("requestId", "triggerGeneration"):
        if field_name not in conf:
            raise AirflowFailException(f"DAG Run conf.{field_name} is required")
    return {
        "requestId": _positive_int(conf["requestId"], "requestId"),
        "triggerGeneration": _positive_int(
            conf["triggerGeneration"], "triggerGeneration"
        ),
    }


def claim_manual_request(manual_conf: dict[str, int]) -> dict[str, object]:
    request_id = manual_conf["requestId"]
    trigger_generation = manual_conf["triggerGeneration"]
    claim_context = execute_remote_call(
        action=lambda: claim_purchase_item_manual_request(
            endpoint_url=_manual_request_url(request_id, "claim"),
            request_id=request_id,
            trigger_generation=trigger_generation,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.MANUAL_REQUEST_CLAIMED,
        success_message="purchase_item_manual_request_claimed",
        context=PipelineLogContext(
            remote_system="MATE_BACKEND",
            manual_request_id=request_id,
        ),
        success_context_builder=lambda response: PipelineLogContext(
            status="CLAIMED" if response["claimed"] is True else "NOT_CLAIMED",
            collection_run_id=(
                int(response["collectionRunId"])
                if response["claimed"] is True
                else None
            ),
        ),
    )
    if claim_context["claimed"] is True:
        config = get_purchase_item_source_config(str(claim_context["businessType"]))
        if claim_context["sourceOperation"] != config.source_operation:
            raise AirflowFailException(
                "Backend purchase-item manual sourceOperation is inconsistent"
            )
    return claim_context


def collect_and_post_direct_pages(claim_context: dict[str, object]) -> None:
    if claim_context["claimed"] is not True:
        return
    target = {
        "targetId": int(claim_context["collectionTargetId"]),
        "bidNoticeId": int(claim_context["bidNoticeId"]),
        "bidNtceNo": str(claim_context["bidNtceNo"]),
        "bidNtceOrd": str(claim_context["bidNtceOrd"]),
        "businessType": str(claim_context["businessType"]),
        "directRequestKey": str(claim_context["directRequestKey"]),
    }
    collection_context = {
        "collectionRunId": int(claim_context["collectionRunId"]),
        "collectionMode": str(claim_context["collectionMode"]),
        "purchaseItemNumOfRows": _positive_env_int(
            "NARA_PURCHASE_ITEM_NUM_OF_ROWS",
            DEFAULT_PURCHASE_ITEM_NUM_OF_ROWS,
        ),
    }
    sync_unresolved_purchase_item_target(
        target,
        collection_context,
        logger=LOGGER,
        manual_collection_request_id=int(claim_context["requestId"]),
        manual_processing_token=str(claim_context["processingToken"]),
    )


def is_purchase_item_ready(claim_context: dict[str, object]) -> bool:
    if claim_context["claimed"] is not True:
        return True
    collection_run_id = int(claim_context["collectionRunId"])
    readiness = execute_remote_call(
        action=lambda: fetch_purchase_item_readiness(
            endpoint_url=_readiness_url(collection_run_id),
            collection_run_id=collection_run_id,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.PROCESSING_READINESS_CHECKED,
        success_message="purchase_item_manual_readiness_checked",
        context=_manual_context(claim_context, remote_system="MATE_BACKEND"),
        success_context_builder=lambda response: PipelineLogContext(
            status="READY" if response["readyToComplete"] is True else "WAITING",
            pending_payload_count=int(response["pendingPayloadCount"]),
            failed_payload_count=int(response["failedPayloadCount"]),
            missing_target_count=int(response["targetSummary"]["missingTargetCount"]),
        ),
    )
    if int(readiness["failedPayloadCount"]) > 0:
        raise AirflowFailException(
            "Backend purchase-item manual processing contains failed jobs"
        )
    if int(readiness["pendingPayloadCount"]) > 0:
        return False
    if int(readiness["targetSummary"]["missingTargetCount"]) > 0:
        raise AirflowFailException(
            "Backend purchase-item manual readiness contains a missing target"
        )
    if readiness["readyToComplete"] is True:
        return True
    raise AirflowFailException(
        "Backend purchase-item manual readiness state is inconsistent"
    )


def complete_manual_request(claim_context: dict[str, object]) -> dict[str, object]:
    if claim_context["claimed"] is not True:
        return {
            "requestId": int(claim_context["requestId"]),
            "status": "NOT_CLAIMED",
        }
    request_id = int(claim_context["requestId"])
    return execute_remote_call(
        action=lambda: complete_purchase_item_manual_request(
            endpoint_url=_manual_request_url(request_id, "complete"),
            request_id=request_id,
            manual_processing_token=str(claim_context["processingToken"]),
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_OPERATION_COMPLETED,
        success_message="purchase_item_manual_request_completed",
        context=_manual_context(claim_context, remote_system="MATE_BACKEND"),
        success_context_builder=_terminal_status_context,
    )


def assert_manual_terminal_status(terminal_result: dict[str, object]) -> None:
    status = terminal_result.get("status")
    if status in {"NOT_CLAIMED", *PURCHASE_ITEM_MANUAL_SUCCESS_STATUSES}:
        return
    if status == "FAILED":
        raise AirflowFailException(
            "Backend finalized the purchase-item manual request as FAILED"
        )
    raise AirflowFailException(
        "Backend returned an invalid purchase-item manual terminal status"
    )


def finalize_manual_orchestration_failure(
    *,
    required_tasks_succeeded: bool,
    claim_context: object,
    terminal_result: object,
) -> None:
    if required_tasks_succeeded:
        return
    if not isinstance(claim_context, dict) or claim_context.get("claimed") is not True:
        return
    if (
        isinstance(terminal_result, dict)
        and terminal_result.get("status") in PURCHASE_ITEM_MANUAL_TERMINAL_STATUSES
    ):
        return

    request_id = int(claim_context["requestId"])
    try:
        execute_remote_call(
            action=lambda: fail_purchase_item_manual_request(
                endpoint_url=_manual_request_url(request_id, "failure"),
                request_id=request_id,
                manual_processing_token=str(claim_context["processingToken"]),
                error_code=MANUAL_FAILURE_ERROR_CODE,
                error_message=MANUAL_FAILURE_ERROR_MESSAGE,
                timeout_seconds=get_env_int(
                    "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.COLLECTION_OPERATION_FAILED,
            success_message="purchase_item_manual_orchestration_failed",
            context=_manual_context(claim_context, remote_system="MATE_BACKEND"),
            success_context_builder=_terminal_status_context,
        )
    except Exception as error:
        if not is_purchase_item_manual_ownership_conflict(error):
            raise
        log_pipeline_event(
            LOGGER,
            PipelineEventCode.MANUAL_REQUEST_OWNERSHIP_LOST,
            "purchase_item_manual_ownership_lost",
            context=_manual_context(claim_context, remote_system="MATE_BACKEND"),
        )
