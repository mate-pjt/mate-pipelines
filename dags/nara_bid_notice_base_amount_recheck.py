import pendulum

from airflow.sdk import DAG, PokeReturnValue, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.backend.base_amount_client import (
    complete_base_amount_recheck_operation,
    create_base_amount_recheck_run,
    report_base_amount_automatic_collection_failure,
)
from mate_pipelines.backend.client import (
    fail_collection_operation,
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
    collect_automatic_base_amount_source_payload,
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
UTC = "UTC"
DEFAULT_PAGE_NO = 1
DEFAULT_LIMIT = 100
DEFAULT_TIMEOUT_SECONDS = 10
RECHECK_PRIORITY_WEIGHT = 10
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
RECHECK_RUN_ENDPOINT_PATH = "/internal/v1/nara/base-amount-recheck-runs"
RECHECK_FAILURE_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notices/base-amount-collection-failures"
)
GENERIC_FAILURE_ERROR_CODE = "BASE_AMOUNT_RECHECK_PIPELINE_FAILED"
GENERIC_FAILURE_ERROR_MESSAGE = (
    "A required automatic base-amount recheck task failed"
)
EMPTY_OPERATION_STATUS = "EMPTY"
SUCCESSFUL_OPERATION_STATUSES = {"COMPLETED", "PARTIALLY_FAILED"}
# Backend targetSummary, not mapped Task state, decides whether target reports are missing.
REQUIRED_FINALIZATION_TASK_IDS = {
    "wait_for_recheck_readiness",
    "complete_recheck_operation",
}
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


def _strict_int(value: object, field_name: str, *, minimum: int, maximum: int) -> int:
    if isinstance(value, bool):
        raise AirflowFailException(
            f"{field_name} must be between {minimum} and {maximum}"
        )
    if isinstance(value, int):
        resolved = value
    elif isinstance(value, str) and value.strip().isascii() and value.strip().isdecimal():
        resolved = int(value.strip())
    else:
        raise AirflowFailException(
            f"{field_name} must be between {minimum} and {maximum}"
        )
    if not minimum <= resolved <= maximum:
        raise AirflowFailException(
            f"{field_name} must be between {minimum} and {maximum}"
        )
    return resolved


def _positive_env_int(name: str, default: int) -> int:
    try:
        value = get_env_int(name, default)
    except ValueError:
        raise AirflowFailException(f"{name} must be a positive integer") from None
    if value < 1:
        raise AirflowFailException(f"{name} must be a positive integer")
    return value


def _build_recheck_window(anchor: pendulum.DateTime) -> dict[str, object]:
    execution_anchor = anchor.in_timezone(KST)
    window_start = execution_anchor.start_of("minute").subtract(
        minutes=execution_anchor.minute % 5
    )
    window_end = window_start.add(minutes=5).subtract(seconds=1)
    return {
        "collectionRunKey": (
            "base-amount-recheck:"
            f"{execution_anchor.in_timezone(UTC).to_iso8601_string()}"
        ),
        "windowStart": window_start.to_iso8601_string(),
        "windowEnd": window_end.to_iso8601_string(),
    }


def _safe_nara_failure(error_type: RemoteErrorType) -> tuple[str, str]:
    return (
        f"NARA_{error_type.value}",
        (
            "나라장터 자동 재확인 단건 호출이 최종 실패했습니다. "
            f"errorType={error_type.value}"
        ),
    )


def _target_log_context(
    target: dict[str, object],
    collection_run_id: int,
    *,
    remote_system: str,
) -> PipelineLogContext:
    return PipelineLogContext(
        operation=BASE_AMOUNT_COLLECTION_OPERATION,
        remote_system=remote_system,
        collection_run_id=collection_run_id,
        target_type=str(target["targetType"]),
        request_key=str(target["requestKey"]),
    )


def _collected_target_context(
    source_payload: dict[str, object],
) -> PipelineLogContext:
    payload = source_payload.get("payload")
    return PipelineLogContext(
        item_count=count_nara_response_items(payload) if isinstance(payload, dict) else None
    )


def _backend_status_context(response_payload: dict[str, object]) -> PipelineLogContext:
    status = response_payload.get(
        "status",
        response_payload.get("operationStatus", response_payload.get("runStatus")),
    )
    return PipelineLogContext(status=status if isinstance(status, str) else None)


def _readiness_context(readiness_payload: dict[str, object]) -> PipelineLogContext:
    target_summary = readiness_payload.get("targetSummary")
    if not isinstance(target_summary, dict):
        target_summary = {}
    pending_payload_count = int(readiness_payload["pendingPayloadCount"])
    failed_payload_count = int(readiness_payload["failedPayloadCount"])
    missing_target_count = int(target_summary.get("missingTargetCount", 0))
    ready_to_complete = readiness_payload["readyToComplete"] is True
    if failed_payload_count > 0 or missing_target_count > 0 or (
        pending_payload_count == 0 and not ready_to_complete
    ):
        status = "FAILED"
    elif pending_payload_count > 0:
        status = "WAITING"
    else:
        status = "READY"

    return PipelineLogContext(
        status=status,
        selected_target_count=int(target_summary.get("selectedTargetCount", 0)),
        source_payload_received_target_count=int(
            target_summary.get("sourcePayloadReceivedTargetCount", 0)
        ),
        external_call_failed_target_count=int(
            target_summary.get("externalCallFailedTargetCount", 0)
        ),
        missing_target_count=missing_target_count,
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


with DAG(
    dag_id="mate-base-amount-recheck",
    description="Automatically recheck construction base amounts and A-values.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="2-59/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"limit": DEFAULT_LIMIT},
    tags=["mate", "nara", "bid-notice", "base-amount", "recheck"],
) as dag:
    @task(task_id="build_recheck_window")
    def build_recheck_window() -> dict[str, object]:
        context = get_current_context()
        plan = _build_recheck_window(context["data_interval_end"])
        plan["limit"] = _strict_int(
            context["params"].get("limit"),
            "limit",
            minimum=1,
            maximum=100,
        )
        return plan

    @task(task_id="create_recheck_run")
    def create_recheck_run(plan: dict[str, object]) -> list[dict[str, object]]:
        response = execute_remote_call(
            action=lambda: create_base_amount_recheck_run(
                endpoint_url=_backend_url(RECHECK_RUN_ENDPOINT_PATH),
                collection_run_key=str(plan["collectionRunKey"]),
                window_start=str(plan["windowStart"]),
                window_end=str(plan["windowEnd"]),
                limit=int(plan["limit"]),
                timeout_seconds=get_env_int(
                    "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.BASE_AMOUNT_RECHECK_RUN_CREATED,
            success_message="base_amount_recheck_run_created",
            context=PipelineLogContext(remote_system="MATE_BACKEND"),
            success_context_builder=lambda response: PipelineLogContext(
                collection_run_id=(
                    int(response["collectionRunId"])
                    if response["collectionRunId"] is not None
                    else None
                ),
                selected_target_count=int(response["selectedTargetCount"]),
            ),
        )
        if int(response["selectedTargetCount"]) == 0:
            return []

        collection_run_id = int(response["collectionRunId"])
        return [
            {**target, "collectionRunId": collection_run_id}
            for target in response["targets"]
        ]

    @task(
        task_id="sync_recheck_target",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(priority_weight=RECHECK_PRIORITY_WEIGHT),
    )
    def sync_recheck_target(
        target: dict[str, object],
    ) -> None:
        run_id = _strict_int(
            target.get("collectionRunId"),
            "collectionRunId",
            minimum=1,
            maximum=2**63 - 1,
        )
        num_of_rows = _positive_env_int(
            "NARA_BASE_AMOUNT_NUM_OF_ROWS",
            DEFAULT_BASE_AMOUNT_NUM_OF_ROWS,
        )
        timeout_seconds = _positive_env_int(
            "NARA_BASE_AMOUNT_TIMEOUT_SECONDS",
            DEFAULT_TIMEOUT_SECONDS,
        )
        source_payload_or_failure = execute_remote_call_with_final_failure_outcome(
            action=lambda: collect_automatic_base_amount_source_payload(
                construction_base_amount_url=get_env(
                    "NARA_CONSTRUCTION_BASE_AMOUNT_URL",
                    DEFAULT_CONSTRUCTION_BASE_AMOUNT_URL,
                ),
                bid_price_calculation_a_url=get_env(
                    "NARA_BID_PRICE_CALCULATION_A_URL",
                    DEFAULT_BID_PRICE_CALCULATION_A_URL,
                ),
                service_key=get_required_env("NARA_SERVICE_KEY"),
                bid_ntce_no=str(target["bidNtceNo"]),
                bid_ntce_ord=str(target["bidNtceOrd"]),
                target_type=str(target["targetType"]),
                page_no=DEFAULT_PAGE_NO,
                num_of_rows=num_of_rows,
                timeout_seconds=timeout_seconds,
                request_key=str(target["requestKey"]),
                collection_run_id=run_id,
                bid_notice_id=int(target["bidNoticeId"]),
                next_check_at=str(target["nextCheckAt"]),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
            success_message="base_amount_recheck_source_collected",
            context=_target_log_context(target, run_id, remote_system="NARA"),
            success_context_builder=_collected_target_context,
        )

        if isinstance(source_payload_or_failure, FinalRemoteCallFailure):
            if source_payload_or_failure.remote_system != "NARA":
                raise AirflowFailException(
                    "Automatic recheck returned a non-Nara remote failure"
                )
            error_type = source_payload_or_failure.error_type
            error_code, error_message = _safe_nara_failure(error_type)
            execute_remote_call(
                action=lambda: report_base_amount_automatic_collection_failure(
                    endpoint_url=_backend_url(RECHECK_FAILURE_ENDPOINT_PATH),
                    request_key=str(target["requestKey"]),
                    collection_run_id=run_id,
                    bid_notice_id=int(target["bidNoticeId"]),
                    target_type=str(target["targetType"]),
                    next_check_at=str(target["nextCheckAt"]),
                    error_code=error_code,
                    error_message=error_message,
                    timeout_seconds=get_env_int(
                        "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                        DEFAULT_TIMEOUT_SECONDS,
                    ),
                    auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
                ),
                logger=LOGGER,
                success_event_code=(
                    PipelineEventCode.BASE_AMOUNT_RECHECK_TARGET_RECORDED
                ),
                success_message="base_amount_recheck_failure_recorded",
                context=PipelineLogContext(
                    operation=BASE_AMOUNT_COLLECTION_OPERATION,
                    remote_system="MATE_BACKEND",
                    collection_run_id=run_id,
                    target_type=str(target["targetType"]),
                    request_key=str(target["requestKey"]),
                    error_type=error_type,
                ),
                success_context_builder=lambda response: PipelineLogContext(
                    status=str(response["technicalStatus"]),
                ),
            )
            return

        source_payload = source_payload_or_failure
        payload = source_payload.get("payload")
        if not isinstance(payload, dict):
            raise AirflowFailException(
                "Nara automatic base-amount response does not contain payload object"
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
            success_event_code=PipelineEventCode.BASE_AMOUNT_RECHECK_TARGET_RECORDED,
            success_message="base_amount_recheck_source_accepted",
            context=_target_log_context(
                target,
                run_id,
                remote_system="MATE_BACKEND",
            ),
            success_context_builder=_backend_status_context,
        )

        try:
            total_count = get_base_amount_total_count(payload)
        except BaseAmountPayloadError as error:
            raise AirflowFailException(
                "Nara automatic base-amount response contract is invalid"
            ) from error
        if total_count > num_of_rows:
            raise AirflowFailException(
                "Nara automatic base-amount totalCount exceeds one-page capacity"
            )

    @task.sensor(
        task_id="wait_for_recheck_readiness",
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
        trigger_rule="all_done",
    )
    def wait_for_recheck_readiness(
        recheck_targets: list[dict[str, object]],
    ) -> PokeReturnValue:
        selected_target_count = len(recheck_targets)
        if selected_target_count == 0:
            return PokeReturnValue(is_done=True)

        collection_run_id = int(recheck_targets[0]["collectionRunId"])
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
                require_target_summary=True,
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.PROCESSING_READINESS_CHECKED,
            success_message="base_amount_recheck_readiness_checked",
            context=PipelineLogContext(
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_readiness_context,
        )
        target_summary = readiness_payload.get("targetSummary")
        if not isinstance(target_summary, dict):
            raise AirflowFailException(
                "Backend automatic readiness targetSummary is missing"
            )
        if int(target_summary["selectedTargetCount"]) != selected_target_count:
            raise AirflowFailException(
                "Backend automatic readiness selectedTargetCount mismatch"
            )
        if int(target_summary["missingTargetCount"]) > 0:
            raise AirflowFailException(
                "Backend automatic readiness contains missing snapshot targets"
            )
        if int(readiness_payload["failedPayloadCount"]) > 0:
            raise AirflowFailException(
                "Backend automatic recheck contains failed source payload jobs"
            )
        if int(readiness_payload["pendingPayloadCount"]) > 0:
            return PokeReturnValue(is_done=False)
        if readiness_payload["readyToComplete"] is True:
            return PokeReturnValue(is_done=True)

        raise AirflowFailException(
            "Backend automatic recheck readiness state is inconsistent"
        )

    @task(task_id="complete_recheck_operation")
    def complete_recheck_operation(
        recheck_targets: list[dict[str, object]],
    ) -> dict[str, object]:
        selected_target_count = len(recheck_targets)
        if selected_target_count == 0:
            return {"operationStatus": EMPTY_OPERATION_STATUS}

        collection_run_id = int(recheck_targets[0]["collectionRunId"])
        return execute_remote_call(
            action=lambda: complete_base_amount_recheck_operation(
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    "complete",
                ),
                collection_run_id=collection_run_id,
                selected_target_count=selected_target_count,
                timeout_seconds=get_env_int(
                    "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.COLLECTION_OPERATION_COMPLETED,
            success_message="base_amount_recheck_operation_completed",
            context=PipelineLogContext(
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_backend_status_context,
        )

    @task(task_id="assert_recheck_complete_status", retries=0, do_xcom_push=False)
    def assert_recheck_complete_status(
        complete_result: dict[str, object],
    ) -> None:
        operation_status = complete_result.get("operationStatus")
        if operation_status == EMPTY_OPERATION_STATUS:
            return
        if operation_status == "FAILED":
            raise AirflowFailException(
                "Backend finalized the automatic recheck operation as FAILED"
            )
        if operation_status not in SUCCESSFUL_OPERATION_STATUSES:
            raise AirflowFailException(
                "Backend returned an invalid automatic recheck terminal status"
            )

    @task.branch(
        task_id="choose_recheck_finalization_path",
        trigger_rule="all_done",
    )
    def choose_recheck_finalization_path() -> str:
        task_instance = get_current_context()["task_instance"]
        recheck_targets = task_instance.xcom_pull(task_ids="create_recheck_run")
        if isinstance(recheck_targets, list) and not recheck_targets:
            return "skip_recheck_failure"

        task_states_by_run = task_instance.get_task_states(
            dag_id=task_instance.dag_id,
            task_ids=sorted(REQUIRED_FINALIZATION_TASK_IDS),
            run_ids=[task_instance.run_id],
        )
        run_task_states = task_states_by_run.get(task_instance.run_id)
        if not isinstance(run_task_states, dict):
            return "fail_recheck_operation"

        if set(run_task_states) != REQUIRED_FINALIZATION_TASK_IDS:
            return "fail_recheck_operation"
        if any(
            task_state != TaskInstanceState.SUCCESS
            for task_state in run_task_states.values()
        ):
            return "fail_recheck_operation"

        return "skip_recheck_failure"

    @task(task_id="skip_recheck_failure", do_xcom_push=False)
    def skip_recheck_failure() -> None:
        return None

    @task(task_id="fail_recheck_operation", do_xcom_push=False)
    def fail_recheck_operation() -> None:
        task_instance = get_current_context()["task_instance"]
        recheck_targets = task_instance.xcom_pull(task_ids="create_recheck_run")
        if not isinstance(recheck_targets, list) or not recheck_targets:
            raise AirflowFailException(
                "Automatic recheck failed before a Collection Run was created"
            )
        first_target = recheck_targets[0]
        if not isinstance(first_target, dict):
            raise AirflowFailException(
                "Automatic recheck failed before a Collection Run was created"
            )
        collection_run_id = first_target.get("collectionRunId")
        if (
            isinstance(collection_run_id, bool)
            or not isinstance(collection_run_id, int)
            or collection_run_id < 1
        ):
            raise AirflowFailException(
                "Automatic recheck failed before a Collection Run was created"
            )

        execute_remote_call(
            action=lambda: fail_collection_operation(
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    "failure",
                ),
                collection_run_id=collection_run_id,
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                error_code=GENERIC_FAILURE_ERROR_CODE,
                error_message=GENERIC_FAILURE_ERROR_MESSAGE,
                timeout_seconds=get_env_int(
                    "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.COLLECTION_OPERATION_FAILED,
            success_message="base_amount_recheck_operation_failed",
            context=PipelineLogContext(
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_backend_status_context,
        )
        raise AirflowFailException(
            "Automatic recheck operation was finalized as failed"
        )

    recheck_plan = build_recheck_window()
    recheck_targets = create_recheck_run(recheck_plan)
    target_syncs = sync_recheck_target.expand(target=recheck_targets)

    readiness = wait_for_recheck_readiness(recheck_targets)
    target_syncs >> readiness
    complete_result = complete_recheck_operation(recheck_targets)
    readiness >> complete_result
    status_assertion = assert_recheck_complete_status(complete_result)

    finalization_path = choose_recheck_finalization_path()
    for required_node in (
        recheck_plan,
        recheck_targets,
        target_syncs,
        readiness,
        complete_result,
        status_assertion,
    ):
        required_node >> finalization_path

    failure_finalizer = fail_recheck_operation()
    skipped_failure = skip_recheck_failure()
    finalization_path >> failure_finalizer
    finalization_path >> skipped_failure
