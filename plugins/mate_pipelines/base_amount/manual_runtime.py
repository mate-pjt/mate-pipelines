from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend.base_amount_client import (
    claim_base_amount_manual_request,
    complete_base_amount_collection_operation,
    fetch_pending_base_amount_manual_request_ids,
    report_base_amount_manual_collection_failure,
)
from mate_pipelines.backend.client import (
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
    DEFAULT_BID_PRICE_CALCULATION_A_URL,
    BaseAmountPayloadError,
    collect_manual_base_amount_source_payload,
    get_base_amount_total_count,
    validate_base_amount_target_type,
)
from mate_pipelines.nara.client import count_nara_response_items
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
)
from mate_pipelines.remote_errors import RemoteErrorType
from mate_pipelines.runtime_config import (
    get_env,
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)
from mate_pipelines.task_execution import (
    FinalRemoteCallFailure,
    execute_remote_call,
    execute_remote_call_with_final_failure_outcome,
)


DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10
PENDING_REQUEST_LIMIT = 50
MANUAL_REQUESTS_ENDPOINT_PATH = (
    "/internal/v1/nara/base-amount-collection-requests"
)
MANUAL_FAILURE_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notices/base-amount-collection-failures"
)
SOURCE_ACCEPTED = "SOURCE_ACCEPTED"
NARA_FAILED = "NARA_FAILED"
NARA_FAILURE_REPORTED = "NARA_FAILURE_REPORTED"
NOT_CLAIMED = "NOT_CLAIMED"
LOGGER = get_pipeline_logger(__name__)


def _backend_url(path: str) -> str:
    return join_url(get_required_env("MATE_BACKEND_BASE_URL"), path)


def _positive_int(value: object, field_name: str) -> int:
    if isinstance(value, bool):
        raise AirflowFailException(f"{field_name} must be a positive integer")
    if isinstance(value, int):
        resolved = value
    elif isinstance(value, str) and value.strip().isascii() and value.strip().isdecimal():
        resolved = int(value.strip())
    else:
        raise AirflowFailException(f"{field_name} must be a positive integer")
    if resolved < 1:
        raise AirflowFailException(f"{field_name} must be a positive integer")
    return resolved


def _positive_env_int(name: str, default: int) -> int:
    try:
        value = get_env_int(name, default)
    except ValueError:
        raise AirflowFailException(f"{name} must be a positive integer") from None
    if value < 1:
        raise AirflowFailException(f"{name} must be a positive integer")
    return value


def _manual_log_context(
    claim_context: dict[str, object],
    *,
    remote_system: str | None = None,
) -> PipelineLogContext:
    """수동 claim의 업무와 fencing 식별자만 안전한 로그 context로 만든다."""

    collection_run_id = claim_context.get("collectionRunId")
    manual_request_id = claim_context.get("requestId")
    target_type = claim_context.get("targetType")
    request_key = claim_context.get("requestKey")
    return PipelineLogContext(
        operation=BASE_AMOUNT_COLLECTION_OPERATION,
        remote_system=remote_system,
        business_type=(
            claim_context.get("businessType")
            if isinstance(claim_context.get("businessType"), str)
            else None
        ),
        collection_run_id=(
            collection_run_id
            if isinstance(collection_run_id, int)
            and not isinstance(collection_run_id, bool)
            else None
        ),
        manual_request_id=(
            manual_request_id
            if isinstance(manual_request_id, int)
            and not isinstance(manual_request_id, bool)
            else None
        ),
        target_type=target_type if isinstance(target_type, str) else None,
        request_key=request_key if isinstance(request_key, str) else None,
    )


def _collected_target_context(
    source_payload: dict[str, object],
) -> PipelineLogContext:
    payload = source_payload.get("payload")
    return PipelineLogContext(
        item_count=(
            count_nara_response_items(payload)
            if isinstance(payload, dict)
            else None
        )
    )


def _readiness_context(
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


def _safe_nara_failure(error_type: RemoteErrorType) -> tuple[str, str]:
    return (
        f"NARA_{error_type.value}",
        (
            "나라장터 단건 호출이 최종 실패했습니다. "
            f"errorType={error_type.value}"
        ),
    )


def resolve_manual_request_ids_runtime(
    manual_request_id: object | None,
) -> list[int]:
    if manual_request_id is not None:
        return [_positive_int(manual_request_id, "manualRequestId")]

    return execute_remote_call(
        action=lambda: fetch_pending_base_amount_manual_request_ids(
            endpoint_url=_backend_url(
                f"{MANUAL_REQUESTS_ENDPOINT_PATH}/pending"
            ),
            limit=PENDING_REQUEST_LIMIT,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.MANUAL_REQUESTS_RESOLVED,
        success_message="manual_pending_requests_resolved",
        context=PipelineLogContext(remote_system="MATE_BACKEND"),
        success_context_builder=lambda request_ids: PipelineLogContext(
            pending_count=len(request_ids),
        ),
    )


def claim_manual_request(request_id: int) -> dict[str, object]:
    return execute_remote_call(
        action=lambda: claim_base_amount_manual_request(
            endpoint_url=_backend_url(
                f"{MANUAL_REQUESTS_ENDPOINT_PATH}/{request_id}/claim"
            ),
            request_id=request_id,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.MANUAL_REQUEST_CLAIMED,
        success_message="manual_request_claimed",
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


def collect_and_post_manual_source(
    claim_context: dict[str, object],
) -> dict[str, object]:
    """claim 업무 endpoint에서 원문을 수집해 Backend에 전달하거나 실패를 보류한다."""

    if claim_context["claimed"] is not True:
        return {
            "status": NOT_CLAIMED,
            "requestId": int(claim_context["requestId"]),
        }

    num_of_rows = _positive_env_int(
        "NARA_BASE_AMOUNT_NUM_OF_ROWS",
        DEFAULT_BASE_AMOUNT_NUM_OF_ROWS,
    )
    timeout_seconds = _positive_env_int(
        "NARA_BASE_AMOUNT_TIMEOUT_SECONDS",
        DEFAULT_TIMEOUT_SECONDS,
    )
    try:
        source_config, _ = validate_base_amount_target_type(
            claim_context.get("businessType"),
            claim_context.get("targetType"),
        )
    except BaseAmountPayloadError as error:
        raise AirflowFailException(
            "Manual claim businessType or targetType is invalid"
        ) from error
    source_payload_or_failure = execute_remote_call_with_final_failure_outcome(
        action=lambda: collect_manual_base_amount_source_payload(
            base_amount_url=get_env(
                source_config.url_env_name,
                source_config.default_url,
            ),
            bid_price_calculation_a_url=get_env(
                "NARA_BID_PRICE_CALCULATION_A_URL",
                DEFAULT_BID_PRICE_CALCULATION_A_URL,
            ),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            bid_ntce_no=str(claim_context["bidNtceNo"]),
            bid_ntce_ord=str(claim_context["bidNtceOrd"]),
            business_type=source_config.business_type,
            target_type=str(claim_context["targetType"]),
            page_no=DEFAULT_PAGE_NO,
            num_of_rows=num_of_rows,
            timeout_seconds=timeout_seconds,
            request_key=str(claim_context["requestKey"]),
            collection_run_id=int(claim_context["collectionRunId"]),
            bid_notice_id=int(claim_context["bidNoticeId"]),
            manual_request_id=int(claim_context["requestId"]),
            manual_processing_token=str(claim_context["processingToken"]),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
        success_message="manual_source_collected",
        context=_manual_log_context(
            claim_context,
            remote_system="NARA",
        ),
        success_context_builder=_collected_target_context,
    )
    if isinstance(source_payload_or_failure, FinalRemoteCallFailure):
        if source_payload_or_failure.remote_system != "NARA":
            raise AirflowFailException(
                "Manual source collection returned a non-Nara failure"
            )
        return {
            "status": NARA_FAILED,
            "requestId": int(claim_context["requestId"]),
            "errorType": source_payload_or_failure.error_type.value,
        }

    source_payload = source_payload_or_failure
    payload = source_payload.get("payload")
    if not isinstance(payload, dict):
        raise AirflowFailException(
            "Nara manual base-amount response does not contain payload object"
        )

    execute_remote_call(
        action=lambda: post_source_payload_to_backend(
            endpoint_url=_backend_url(BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH),
            request_payload=source_payload,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
        success_message="manual_source_payload_accepted",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=int(claim_context["collectionRunId"]),
            business_type=source_config.business_type,
            manual_request_id=int(claim_context["requestId"]),
            target_type=str(claim_context["targetType"]),
            request_key=str(claim_context["requestKey"]),
        ),
        success_context_builder=backend_status_context,
    )

    try:
        total_count = get_base_amount_total_count(payload)
    except BaseAmountPayloadError as error:
        raise AirflowFailException(
            "Nara manual base-amount response contract is invalid"
        ) from error
    if total_count > num_of_rows:
        raise AirflowFailException(
            "Nara manual base-amount totalCount exceeds one-page capacity"
        )

    return {
        "status": SOURCE_ACCEPTED,
        "requestId": int(claim_context["requestId"]),
        "collectionRunId": int(claim_context["collectionRunId"]),
    }


def report_manual_nara_failure(
    claim_context: dict[str, object],
    source_outcome: dict[str, object],
) -> dict[str, object]:
    """최종 Nara 실패만 claim과 같은 업무 유형으로 Backend에 보고한다."""

    if source_outcome["status"] != NARA_FAILED:
        return dict(source_outcome)

    try:
        error_type = RemoteErrorType(str(source_outcome["errorType"]))
    except ValueError:
        raise AirflowFailException(
            "Manual Nara failure outcome has an invalid errorType"
        ) from None
    error_code, error_message = _safe_nara_failure(error_type)
    execute_remote_call(
        action=lambda: report_base_amount_manual_collection_failure(
            endpoint_url=_backend_url(MANUAL_FAILURE_ENDPOINT_PATH),
            request_key=str(claim_context["requestKey"]),
            collection_run_id=int(claim_context["collectionRunId"]),
            bid_notice_id=int(claim_context["bidNoticeId"]),
            business_type=str(claim_context["businessType"]),
            target_type=str(claim_context["targetType"]),
            manual_request_id=int(claim_context["requestId"]),
            manual_processing_token=str(claim_context["processingToken"]),
            error_code=error_code,
            error_message=error_message,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.MANUAL_NARA_FAILURE_REPORTED,
        success_message="manual_nara_failure_reported",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=int(claim_context["collectionRunId"]),
            business_type=str(claim_context["businessType"]),
            manual_request_id=int(claim_context["requestId"]),
            target_type=str(claim_context["targetType"]),
            request_key=str(claim_context["requestKey"]),
            error_type=error_type,
        ),
        success_context_builder=lambda response: PipelineLogContext(
            status=(
                str(response["technicalStatus"])
                if isinstance(response.get("technicalStatus"), str)
                else None
            ),
        ),
    )
    return {
        "status": NARA_FAILURE_REPORTED,
        "requestId": int(claim_context["requestId"]),
        "errorType": error_type.value,
    }


def is_manual_ready(claim_context: dict[str, object]) -> bool:
    """수동 요청 업무 Run의 Backend 처리 readiness를 reschedule 판단으로 반환한다."""

    collection_run_id = int(claim_context["collectionRunId"])
    readiness_payload = execute_remote_call(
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
        success_message="manual_processing_readiness_checked",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
            business_type=str(claim_context["businessType"]),
            manual_request_id=int(claim_context["requestId"]),
            target_type=str(claim_context["targetType"]),
        ),
        success_context_builder=_readiness_context,
    )
    if int(readiness_payload["failedPayloadCount"]) > 0:
        raise AirflowFailException(
            "Backend manual source payload processing failed"
        )
    if int(readiness_payload["pendingPayloadCount"]) > 0:
        return False
    if readiness_payload["readyToComplete"] is True:
        return True

    raise AirflowFailException(
        "Backend manual readiness state is inconsistent"
    )


def complete_manual_operation(claim_context: dict[str, object]) -> None:
    """readiness를 통과한 수동 업무 Run만 Backend에서 완료한다."""

    collection_run_id = int(claim_context["collectionRunId"])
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
        success_message="manual_collection_operation_completed",
        context=PipelineLogContext(
            operation=BASE_AMOUNT_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
            business_type=str(claim_context["businessType"]),
            manual_request_id=int(claim_context["requestId"]),
            target_type=str(claim_context["targetType"]),
        ),
        success_context_builder=backend_status_context,
    )


def assert_manual_final_outcome(final_source_outcome: dict[str, object]) -> None:
    status = final_source_outcome["status"]
    if status == NARA_FAILURE_REPORTED:
        raise AirflowFailException(
            "Manual Nara call failed and was reported to Backend"
        )
    if status not in {NOT_CLAIMED, SOURCE_ACCEPTED}:
        raise AirflowFailException("Manual final source outcome is invalid")
