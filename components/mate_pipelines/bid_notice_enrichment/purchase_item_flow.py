from dataclasses import replace
from datetime import timedelta
from typing import Any

from airflow.sdk import PokeReturnValue, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.backend.purchase_item_client import (
    MAX_AUTOMATIC_UNRESOLVED_TARGETS,
    complete_purchase_item_operation,
    create_purchase_item_target_snapshot,
    fetch_purchase_item_readiness,
    fetch_unresolved_purchase_item_targets,
)
from mate_pipelines.bid_notice_enrichment.collection_run_flow import (
    FAILURE_NOTIFICATION_TASK_KWARGS,
    notify_operation_failure,
)
from mate_pipelines.bid_notice_enrichment.operation_finalization import (
    CollectionBranch,
    MappedTask,
    OperationTasks,
)
from mate_pipelines.bid_notice_enrichment.page_lifecycle import wire_paginated_pages
from mate_pipelines.bid_notice_enrichment.source_payload_runtime import (
    backend_response_log_context,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.purchase_item_payloads import (
    PURCHASE_ITEM_COLLECTION_OPERATION,
    PURCHASE_ITEM_SOURCE_CONFIGS,
    PurchaseItemPayloadError,
    build_remaining_purchase_item_window_page_plans,
    get_purchase_item_source_config,
)
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
)
from mate_pipelines.purchase_item_automatic import (
    batch_unresolved_purchase_item_targets,
    keep_still_unresolved_targets,
)
from mate_pipelines.purchase_item_automatic import (
    sync_purchase_item_window_page as run_purchase_item_window_page,
)
from mate_pipelines.purchase_item_automatic import (
    sync_unresolved_purchase_item_target_batch as run_unresolved_purchase_item_batch,
)
from mate_pipelines.runtime_config import (
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)
from mate_pipelines.task_execution import execute_remote_call

DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
PURCHASE_ITEM_WINDOW_PRIORITY_WEIGHT = 50
PURCHASE_ITEM_DIRECT_PRIORITY_WEIGHT = 10
PURCHASE_ITEM_EXECUTION_TIMEOUT = timedelta(minutes=30)
PURCHASE_ITEM_SUCCESSFUL_OPERATION_STATUSES = {"COMPLETED", "PARTIALLY_FAILED"}
LOGGER = get_pipeline_logger(__name__)


def _collection_run_operation_url(collection_run_id: int, suffix: str) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{PURCHASE_ITEM_COLLECTION_OPERATION}/{suffix}"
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

    target_summary = readiness_payload.get("targetSummary")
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
        selected_target_count=(
            int(target_summary["selectedTargetCount"])
            if isinstance(target_summary, dict)
            else None
        ),
        source_payload_received_target_count=(
            int(target_summary["sourcePayloadReceivedTargetCount"])
            if isinstance(target_summary, dict)
            else None
        ),
        external_call_failed_target_count=(
            int(target_summary["externalCallFailedTargetCount"])
            if isinstance(target_summary, dict)
            else None
        ),
        missing_target_count=(
            int(target_summary["missingTargetCount"])
            if isinstance(target_summary, dict)
            else None
        ),
    )


def _purchase_item_readiness_log_context(
    readiness_payload: dict[str, object],
) -> PipelineLogContext:
    context = _readiness_log_context(readiness_payload)
    pending_count = int(readiness_payload["pendingPayloadCount"])
    failed_count = int(readiness_payload["failedPayloadCount"])
    if failed_count > 0:
        status = "FAILED"
    elif pending_count > 0:
        status = "WAITING"
    elif readiness_payload["readyToComplete"] is True:
        status = "READY"
    else:
        status = "WINDOW_PROCESSED"
    return replace(context, status=status)


@task(task_id="create_purchase_item_target_snapshot")
def create_purchase_item_snapshot(
    collection_context: dict[str, object],
) -> dict[str, object]:
    collection_run_id = int(collection_context["collectionRunId"])
    return execute_remote_call(
        action=lambda: create_purchase_item_target_snapshot(
            endpoint_url=_collection_run_operation_url(collection_run_id, "targets"),
            collection_run_id=collection_run_id,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.PURCHASE_ITEM_TARGETS_SNAPSHOTTED,
        success_message="purchase_item_targets_snapshotted",
        context=PipelineLogContext(
            operation=PURCHASE_ITEM_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=lambda response: PipelineLogContext(
            selected_target_count=int(response["selectedTargetCount"]),
        ),
    )


@task_group(group_id="collect_purchase_items")
def build_purchase_item_window_flow(
    collection_context: Any,
    snapshot: Any,
    business_type: str,
) -> Any:
    config = get_purchase_item_source_config(business_type)
    count_field = (
        "goodsTargetCount" if config.business_type == "GOODS" else "serviceTargetCount"
    )

    @task.branch(task_id="choose_window_path")
    def choose_window_path(snapshot_payload: dict[str, object]) -> str:
        if int(snapshot_payload[count_field]) == 0:
            return f"{config.task_group_id}.skip_window"
        return f"{config.task_group_id}.build_first_window_page_plan"

    @task(task_id="skip_window", do_xcom_push=False)
    def skip_window() -> None:
        return None

    @task(task_id="build_first_window_page_plan")
    def build_first_window_page_plan(
        context_payload: dict[str, object],
    ) -> dict[str, object]:
        return {
            "queryWindow": context_payload["queryWindow"],
            "businessType": config.business_type,
            "pageNo": DEFAULT_PAGE_NO,
            "numOfRows": context_payload["purchaseItemNumOfRows"],
            "collectionRunId": context_payload["collectionRunId"],
            "collectionOperation": PURCHASE_ITEM_COLLECTION_OPERATION,
        }

    @task(
        task_id="sync_first_window_page",
        **build_nara_http_task_kwargs(
            priority_weight=PURCHASE_ITEM_WINDOW_PRIORITY_WEIGHT,
            execution_timeout=PURCHASE_ITEM_EXECUTION_TIMEOUT,
        ),
    )
    def sync_first_window_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return run_purchase_item_window_page(collection_plan, logger=LOGGER)

    @task(task_id="build_remaining_window_page_plans")
    def build_remaining_window_page_plans(
        collection_plan: dict[str, object],
        first_page_result: dict[str, object],
    ) -> list[dict[str, object]]:
        try:
            return build_remaining_purchase_item_window_page_plans(
                collection_plan,
                first_page_result,
            )
        except PurchaseItemPayloadError as error:
            raise AirflowFailException(
                "purchase-item pagination plan is invalid"
            ) from error

    @task(
        task_id="sync_remaining_window_page",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(
            priority_weight=PURCHASE_ITEM_WINDOW_PRIORITY_WEIGHT,
            execution_timeout=PURCHASE_ITEM_EXECUTION_TIMEOUT,
        ),
    )
    def sync_remaining_window_page(
        collection_plan: dict[str, object],
    ) -> None:
        run_purchase_item_window_page(collection_plan, logger=LOGGER)

    @task(
        task_id="window_delivered",
        trigger_rule="none_failed_min_one_success",
        do_xcom_push=False,
    )
    def window_delivered() -> None:
        return None

    path = choose_window_path(snapshot)
    skipped = skip_window()
    first_plan = build_first_window_page_plan(collection_context)
    path >> skipped
    path >> first_plan

    page_nodes = wire_paginated_pages(
        first_plan=first_plan,
        sync_first_page=sync_first_window_page,
        build_remaining_plans=build_remaining_window_page_plans,
        sync_remaining_page=sync_remaining_window_page,
        delivered=window_delivered,
    )
    skipped >> page_nodes.delivered
    return page_nodes.delivered


@task(
    task_id="join_purchase_item_windows",
    trigger_rule="all_success",
    do_xcom_push=False,
)
def join_purchase_item_windows() -> None:
    return None


@task.sensor(
    task_id="wait_for_purchase_item_window_processing",
    mode="reschedule",
    poke_interval=READINESS_POKE_INTERVAL_SECONDS,
    timeout=READINESS_TIMEOUT_SECONDS,
    soft_fail=False,
    trigger_rule="all_success",
)
def wait_for_purchase_item_window_processing(
    collection_context: dict[str, object],
    snapshot: dict[str, object],
) -> PokeReturnValue:
    collection_run_id = int(collection_context["collectionRunId"])
    readiness = execute_remote_call(
        action=lambda: fetch_purchase_item_readiness(
            endpoint_url=_collection_run_operation_url(collection_run_id, "readiness"),
            collection_run_id=collection_run_id,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.PROCESSING_READINESS_CHECKED,
        success_message="purchase_item_window_processing_checked",
        context=PipelineLogContext(
            operation=PURCHASE_ITEM_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=_purchase_item_readiness_log_context,
    )
    summary = readiness["targetSummary"]
    if int(summary["selectedTargetCount"]) != int(snapshot["selectedTargetCount"]):
        raise AirflowFailException(
            "Backend purchase-item selectedTargetCount mismatch"
        )
    if int(readiness["failedPayloadCount"]) > 0:
        raise AirflowFailException(
            "Backend purchase-item Window processing contains failed jobs"
        )
    if int(readiness["pendingPayloadCount"]) > 0:
        return PokeReturnValue(is_done=False)
    return PokeReturnValue(is_done=True)


@task(task_id="fetch_unresolved_purchase_item_targets")
def fetch_unresolved_targets(
    collection_context: dict[str, object],
) -> list[dict[str, object]]:
    return _fetch_unresolved_targets(collection_context)


def _fetch_unresolved_targets(
    collection_context: dict[str, object],
) -> list[dict[str, object]]:
    collection_run_id = int(collection_context["collectionRunId"])
    return execute_remote_call(
        action=lambda: fetch_unresolved_purchase_item_targets(
            endpoint_url=_collection_run_operation_url(
                collection_run_id,
                "unresolved-targets",
            ),
            collection_run_id=collection_run_id,
            limit=MAX_AUTOMATIC_UNRESOLVED_TARGETS,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.PURCHASE_ITEM_UNRESOLVED_FETCHED,
        success_message="purchase_item_unresolved_targets_fetched",
        context=PipelineLogContext(
            operation=PURCHASE_ITEM_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=lambda targets: PipelineLogContext(
            missing_target_count=len(targets)
        ),
    )


@task(task_id="build_unresolved_purchase_item_batches")
def build_unresolved_batches(
    targets: list[dict[str, object]],
) -> list[list[dict[str, object]]]:
    return batch_unresolved_purchase_item_targets(targets)


@task(
    task_id="sync_unresolved_purchase_item_target_batch",
    do_xcom_push=False,
    **build_nara_http_task_kwargs(
        priority_weight=PURCHASE_ITEM_DIRECT_PRIORITY_WEIGHT,
        execution_timeout=PURCHASE_ITEM_EXECUTION_TIMEOUT,
    ),
)
def sync_unresolved_purchase_item_target_batch(
    targets: list[dict[str, object]],
    collection_context: dict[str, object],
) -> None:
    if int(get_current_context()["task_instance"].try_number) > 1:
        targets = keep_still_unresolved_targets(
            targets,
            _fetch_unresolved_targets(collection_context),
        )
    run_unresolved_purchase_item_batch(
        targets,
        collection_context,
        logger=LOGGER,
    )


@task.sensor(
    task_id="wait_for_purchase_item_final_readiness",
    mode="reschedule",
    poke_interval=READINESS_POKE_INTERVAL_SECONDS,
    timeout=READINESS_TIMEOUT_SECONDS,
    soft_fail=False,
    trigger_rule="none_failed_min_one_success",
)
def wait_for_purchase_item_final_readiness(
    collection_context: dict[str, object],
    snapshot: dict[str, object],
) -> PokeReturnValue:
    collection_run_id = int(collection_context["collectionRunId"])
    readiness = execute_remote_call(
        action=lambda: fetch_purchase_item_readiness(
            endpoint_url=_collection_run_operation_url(collection_run_id, "readiness"),
            collection_run_id=collection_run_id,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.PROCESSING_READINESS_CHECKED,
        success_message="purchase_item_final_readiness_checked",
        context=PipelineLogContext(
            operation=PURCHASE_ITEM_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=_purchase_item_readiness_log_context,
    )
    summary = readiness["targetSummary"]
    if int(summary["selectedTargetCount"]) != int(snapshot["selectedTargetCount"]):
        raise AirflowFailException(
            "Backend purchase-item selectedTargetCount mismatch"
        )
    if int(readiness["failedPayloadCount"]) > 0:
        raise AirflowFailException(
            "Backend purchase-item final readiness contains failed jobs"
        )
    if int(readiness["pendingPayloadCount"]) > 0:
        return PokeReturnValue(is_done=False)
    if int(summary["missingTargetCount"]) > 0:
        raise AirflowFailException(
            "Backend purchase-item final readiness contains missing targets"
        )
    if readiness["readyToComplete"] is True:
        return PokeReturnValue(is_done=True)
    raise AirflowFailException(
        "Backend purchase-item final readiness state is inconsistent"
    )


@task(task_id="complete_purchase_item_operation")
def complete_purchase_items(
    collection_context: dict[str, object],
) -> dict[str, object]:
    collection_run_id = int(collection_context["collectionRunId"])
    return execute_remote_call(
        action=lambda: complete_purchase_item_operation(
            endpoint_url=_collection_run_operation_url(collection_run_id, "complete"),
            collection_run_id=collection_run_id,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_OPERATION_COMPLETED,
        success_message="purchase_item_operation_completed",
        context=PipelineLogContext(
            operation=PURCHASE_ITEM_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=backend_response_log_context,
    )


@task(
    task_id="assert_purchase_item_terminal_status",
    retries=0,
    do_xcom_push=False,
)
def assert_purchase_item_terminal_status(
    complete_result: dict[str, object],
) -> None:
    operation_status = complete_result.get("operationStatus")
    if operation_status == "FAILED":
        raise AirflowFailException(
            "Backend finalized the purchase-item operation as FAILED"
        )
    if operation_status not in PURCHASE_ITEM_SUCCESSFUL_OPERATION_STATUSES:
        raise AirflowFailException(
            "Backend returned an invalid purchase-item terminal status"
        )


@task.branch(
    task_id="choose_purchase_item_finalization_path",
    trigger_rule="all_done",
)
def choose_purchase_item_finalization_path() -> str:
    """모든 구매품목 상태의 관찰 결과가 성공일 때만 실패 통지를 생략한다."""
    task_instance = get_current_context()["task_instance"]
    observed = task_instance.xcom_pull(task_ids="observe_purchase_item_operation")
    if (
        isinstance(observed, dict)
        and observed.get("operation") == PURCHASE_ITEM_COLLECTION_OPERATION
        and observed.get("status") == "SUCCESS"
    ):
        return "skip_purchase_item_failure"
    return "fail_purchase_item_operation"


@task(task_id="skip_purchase_item_failure", do_xcom_push=False)
def skip_purchase_item_failure() -> None:
    return None


@task(task_id="fail_purchase_item_operation", **FAILURE_NOTIFICATION_TASK_KWARGS)
def fail_purchase_item_operation_task() -> dict[str, object]:
    """구매품목 실패를 통지하며 수집 실패 assertion은 별도 task에 맡긴다."""
    return notify_operation_failure(PURCHASE_ITEM_COLLECTION_OPERATION, purchase_item_operation_tasks())


def build_purchase_item_flow(
    collection_context: Any,
    bid_notice_complete_result: Any,
) -> None:
    """구매품목 수집과 기존 통지 분기를 만들고 공통 관찰/결과 연결은 DAG에 맡긴다."""
    snapshot = create_purchase_item_snapshot(collection_context)
    bid_notice_complete_result >> snapshot

    window_joins = [
        build_purchase_item_window_flow.override(group_id=config.task_group_id)(
            collection_context,
            snapshot,
            config.business_type,
        )
        for config in PURCHASE_ITEM_SOURCE_CONFIGS
    ]

    windows_joined = join_purchase_item_windows()
    for business_join in window_joins:
        business_join >> windows_joined

    window_processing = wait_for_purchase_item_window_processing(
        collection_context,
        snapshot,
    )
    windows_joined >> window_processing

    unresolved_targets = fetch_unresolved_targets(collection_context)
    window_processing >> unresolved_targets
    unresolved_batches = build_unresolved_batches(unresolved_targets)
    unresolved_syncs = sync_unresolved_purchase_item_target_batch.partial(
        collection_context=collection_context,
    ).expand(targets=unresolved_batches)

    final_readiness = wait_for_purchase_item_final_readiness(
        collection_context,
        snapshot,
    )
    unresolved_batches >> final_readiness
    unresolved_syncs >> final_readiness

    complete_result = complete_purchase_items(collection_context)
    final_readiness >> complete_result
    terminal_assertion = assert_purchase_item_terminal_status(complete_result)

    finalization_path = choose_purchase_item_finalization_path()
    for required_node in (
        snapshot,
        *window_joins,
        windows_joined,
        window_processing,
        unresolved_targets,
        unresolved_batches,
        unresolved_syncs,
        final_readiness,
        complete_result,
        terminal_assertion,
    ):
        required_node >> finalization_path

    failure_finalizer = fail_purchase_item_operation_task()
    skipped_failure = skip_purchase_item_failure()
    finalization_path >> failure_finalizer
    finalization_path >> skipped_failure


def purchase_item_operation_tasks() -> OperationTasks:
    """구매품목 window 분기와 미해결 대상 mapping의 필수 증거를 명시한다."""
    task_ids = ["create_purchase_item_target_snapshot", "join_purchase_item_windows",
                "wait_for_purchase_item_window_processing", "fetch_unresolved_purchase_item_targets",
                "build_unresolved_purchase_item_batches",
                "sync_unresolved_purchase_item_target_batch", "wait_for_purchase_item_final_readiness",
                "complete_purchase_item_operation", "assert_purchase_item_terminal_status"]
    mapped = [MappedTask("sync_unresolved_purchase_item_target_batch", "build_unresolved_purchase_item_batches")]
    branches = []
    for source in PURCHASE_ITEM_SOURCE_CONFIGS:
        group = source.task_group_id
        collection_ids = tuple(f"{group}.{suffix}" for suffix in (
            "build_first_window_page_plan", "sync_first_window_page",
            "build_remaining_window_page_plans", "sync_remaining_window_page"))
        task_ids.extend((f"{group}.choose_window_path", f"{group}.skip_window",
                         *collection_ids, f"{group}.window_delivered"))
        mapped.append(MappedTask(collection_ids[3], collection_ids[2]))
        branches.append(CollectionBranch(f"{group}.choose_window_path", collection_ids[0],
                                          f"{group}.skip_window", collection_ids))
    return OperationTasks(PURCHASE_ITEM_COLLECTION_OPERATION, tuple(task_ids),
                          "complete_purchase_item_operation", tuple(mapped), tuple(branches))
