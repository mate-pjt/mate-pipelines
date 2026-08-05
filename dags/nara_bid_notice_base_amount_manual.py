import pendulum

from airflow.sdk import DAG, PokeReturnValue, get_current_context, task, task_group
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
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.base_amount_payloads import (
    BASE_AMOUNT_COLLECTION_OPERATION,
    BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH,
    DEFAULT_BASE_AMOUNT_NUM_OF_ROWS,
    DEFAULT_BID_PRICE_CALCULATION_A_URL,
    DEFAULT_CONSTRUCTION_BASE_AMOUNT_URL,
    BaseAmountPayloadError,
    collect_manual_base_amount_source_payload,
    get_base_amount_total_count,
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


KST = "Asia/Seoul"
DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10
PENDING_REQUEST_LIMIT = 50
MANUAL_PRIORITY_WEIGHT = 100
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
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

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


def _backend_url(path: str) -> str:
    return join_url(get_required_env("MATE_BACKEND_BASE_URL"), path)


def _collection_run_operation_url(collection_run_id: int, suffix: str) -> str:
    return _backend_url(
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{BASE_AMOUNT_COLLECTION_OPERATION}/{suffix}"
        )
    )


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
    collection_run_id = claim_context.get("collectionRunId")
    manual_request_id = claim_context.get("requestId")
    target_type = claim_context.get("targetType")
    request_key = claim_context.get("requestKey")
    return PipelineLogContext(
        operation=BASE_AMOUNT_COLLECTION_OPERATION,
        remote_system=remote_system,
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


def _backend_status_context(response_payload: dict[str, object]) -> PipelineLogContext:
    status = response_payload.get(
        "status",
        response_payload.get("operationStatus", response_payload.get("runStatus")),
    )
    return PipelineLogContext(status=status if isinstance(status, str) else None)


def _collected_target_context(
    source_payload: dict[str, object],
) -> PipelineLogContext:
    payload = source_payload.get("payload")
    return PipelineLogContext(
        item_count=count_nara_response_items(payload) if isinstance(payload, dict) else None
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


with DAG(
    dag_id="mate-base-amount-manual",
    description="Process manual base-amount and A-value collection requests.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="4-59/5 * * * *",
    catchup=False,
    max_active_runs=4,
    default_args=DEFAULT_ARGS,
    tags=["mate", "nara", "bid-notice", "base-amount", "manual"],
) as dag:
    @task(task_id="resolve_manual_request_ids")
    def resolve_manual_request_ids() -> list[int]:
        dag_run = get_current_context().get("dag_run")
        conf = getattr(dag_run, "conf", None)
        if isinstance(conf, dict) and conf.get("manualRequestId") is not None:
            return [_positive_int(conf["manualRequestId"], "manualRequestId")]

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

    @task_group(group_id="process_manual_request")
    def process_manual_request(request_id: int) -> None:
        @task(task_id="claim")
        def claim(request_id: int) -> dict[str, object]:
            claim_context = execute_remote_call(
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
            return claim_context

        @task(
            task_id="collect_and_post_source",
            **build_nara_http_task_kwargs(priority_weight=MANUAL_PRIORITY_WEIGHT),
        )
        def collect_and_post_source(
            claim_context: dict[str, object],
        ) -> dict[str, object]:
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
            source_payload_or_failure = execute_remote_call_with_final_failure_outcome(
                action=lambda: collect_manual_base_amount_source_payload(
                    construction_base_amount_url=get_env(
                        "NARA_CONSTRUCTION_BASE_AMOUNT_URL",
                        DEFAULT_CONSTRUCTION_BASE_AMOUNT_URL,
                    ),
                    bid_price_calculation_a_url=get_env(
                        "NARA_BID_PRICE_CALCULATION_A_URL",
                        DEFAULT_BID_PRICE_CALCULATION_A_URL,
                    ),
                    service_key=get_required_env("NARA_SERVICE_KEY"),
                    bid_ntce_no=str(claim_context["bidNtceNo"]),
                    bid_ntce_ord=str(claim_context["bidNtceOrd"]),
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
                    endpoint_url=_backend_url(
                        BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH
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
                success_message="manual_source_payload_accepted",
                context=PipelineLogContext(
                    operation=BASE_AMOUNT_COLLECTION_OPERATION,
                    remote_system="MATE_BACKEND",
                    collection_run_id=int(claim_context["collectionRunId"]),
                    manual_request_id=int(claim_context["requestId"]),
                    target_type=str(claim_context["targetType"]),
                    request_key=str(claim_context["requestKey"]),
                ),
                success_context_builder=_backend_status_context,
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

        @task(task_id="report_nara_failure_if_needed")
        def report_nara_failure_if_needed(
            claim_context: dict[str, object],
            source_outcome: dict[str, object],
        ) -> dict[str, object]:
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

        @task.sensor(
            task_id="wait_for_readiness",
            mode="reschedule",
            poke_interval=READINESS_POKE_INTERVAL_SECONDS,
            timeout=READINESS_TIMEOUT_SECONDS,
            soft_fail=False,
        )
        def wait_for_readiness(
            claim_context: dict[str, object],
            final_source_outcome: dict[str, object],
        ) -> PokeReturnValue:
            if final_source_outcome["status"] in {
                NOT_CLAIMED,
                NARA_FAILURE_REPORTED,
            }:
                return PokeReturnValue(is_done=True)
            if final_source_outcome["status"] != SOURCE_ACCEPTED:
                raise AirflowFailException(
                    "Manual source outcome is invalid before readiness"
                )

            collection_run_id = int(claim_context["collectionRunId"])
            readiness_payload = execute_remote_call(
                action=lambda: fetch_collection_operation_readiness(
                    endpoint_url=_collection_run_operation_url(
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
                return PokeReturnValue(is_done=False)
            if readiness_payload["readyToComplete"] is True:
                return PokeReturnValue(is_done=True)

            raise AirflowFailException(
                "Backend manual readiness state is inconsistent"
            )

        @task(task_id="complete_operation", do_xcom_push=False)
        def complete_operation(
            claim_context: dict[str, object],
            final_source_outcome: dict[str, object],
        ) -> None:
            if final_source_outcome["status"] in {
                NOT_CLAIMED,
                NARA_FAILURE_REPORTED,
            }:
                return

            collection_run_id = int(claim_context["collectionRunId"])
            execute_remote_call(
                action=lambda: complete_base_amount_collection_operation(
                    endpoint_url=_collection_run_operation_url(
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
                    manual_request_id=int(claim_context["requestId"]),
                    target_type=str(claim_context["targetType"]),
                ),
                success_context_builder=_backend_status_context,
            )

        @task(task_id="assert_final_outcome", retries=0, do_xcom_push=False)
        def assert_final_outcome(final_source_outcome: dict[str, object]) -> None:
            status = final_source_outcome["status"]
            if status == NARA_FAILURE_REPORTED:
                raise AirflowFailException(
                    "Manual Nara call failed and was reported to Backend"
                )
            if status not in {NOT_CLAIMED, SOURCE_ACCEPTED}:
                raise AirflowFailException("Manual final source outcome is invalid")

        claim_context = claim(request_id)
        source_outcome = collect_and_post_source(claim_context)
        final_source_outcome = report_nara_failure_if_needed(
            claim_context,
            source_outcome,
        )
        readiness = wait_for_readiness(claim_context, final_source_outcome)
        completed = complete_operation(claim_context, final_source_outcome)
        readiness >> completed
        final_assertion = assert_final_outcome(final_source_outcome)
        completed >> final_assertion

    manual_request_ids = resolve_manual_request_ids()
    process_manual_request.expand(request_id=manual_request_ids)
