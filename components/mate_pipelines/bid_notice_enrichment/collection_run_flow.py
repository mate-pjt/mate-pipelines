from collections.abc import Sequence
from dataclasses import dataclass
from datetime import timedelta
from typing import Any

import pendulum
from airflow.sdk import PokeReturnValue, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.backend.client import (
    create_collection_run,
    fail_collection_operation,
    fetch_collection_operation_readiness,
)
from mate_pipelines.bid_notice_enrichment.operation_finalization import OperationTasks, observe_operation
from mate_pipelines.nara.license_limit_payloads import (
    DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS,
)
from mate_pipelines.nara.participation_region_payloads import (
    DEFAULT_PARTICIPATION_REGION_NUM_OF_ROWS,
)
from mate_pipelines.nara.purchase_item_payloads import (
    DEFAULT_PURCHASE_ITEM_NUM_OF_ROWS,
    PURCHASE_ITEM_COLLECTION_OPERATION,
)
from mate_pipelines.nara.window import build_incremental_window
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
)
from mate_pipelines.runtime_config import (
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)
from mate_pipelines.task_execution import execute_remote_call

KST = "Asia/Seoul"
DEFAULT_BID_NOTICE_NUM_OF_ROWS = 999
DEFAULT_TIMEOUT_SECONDS = 10
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
COLLECTION_RUN_ENDPOINT_PATH = "/internal/v1/nara/collection-runs"
LOGGER = get_pipeline_logger(__name__)
FAILURE_NOTIFICATION_TASK_KWARGS = {
    "retries": 2,
    "retry_delay": timedelta(seconds=60),
    "retry_exponential_backoff": False,
    "execution_timeout": timedelta(seconds=60),
}


def _successful_task_result(task_instance: Any, task_id: str) -> dict[str, object] | None:
    """남아 있는 XCom을 task 성공의 증거로 오인하지 않도록 실제 상태를 함께 읽는다."""
    states = task_instance.get_task_states(
        dag_id=task_instance.dag_id, task_ids=[task_id], run_ids=[task_instance.run_id],
    )
    current = states.get(task_instance.run_id) if isinstance(states, dict) else None
    if current != {task_id: "success"}:
        return None
    value = task_instance.xcom_pull(task_ids=task_id)
    return value if isinstance(value, dict) else None


def notify_operation_failure(operation: str, definition: OperationTasks | None = None) -> dict[str, object]:
    """확인된 수집 실패만 같은 Run에 통지하며 통신 성공 뒤에는 정상 반환한다.

    수동 복구는 이 task만 재실행하므로 자신의 이전 XCom에 의존하지 않는다.
    관찰/Run 식별자가 없거나 선행 통지가 미확인인 경우에는 API를 호출하지 않는다.
    """
    ti = get_current_context()["task_instance"]
    observed = _successful_task_result(ti, f"observe_{operation.lower()}_operation")
    if not isinstance(observed, dict) or observed.get("operation") != operation:
        raise AirflowFailException(f"operation={operation} observation_unconfirmed")
    status = observed.get("status")
    if operation != "BID_NOTICE_LIST":
        predecessor_notification = _successful_task_result(ti, "notify_bid_notice_list_operation_failure")
        if not isinstance(predecessor_notification, dict) or predecessor_notification.get("notificationStatus") not in {
            "NOT_REQUIRED", "NOTIFIED"
        }:
            raise AirflowFailException(f"operation={operation} predecessor_notification_unconfirmed")
        parent_backend_status = predecessor_notification.get("backendOperationStatus")
        notification_status = predecessor_notification["notificationStatus"]
        parent_recovered = notification_status == "NOT_REQUIRED" or parent_backend_status in {
            "COMPLETED",
            "PARTIALLY_FAILED",
            "FAILED",
            "SKIPPED",
            "ABORTED",
        }
        if (status == "UNCONFIRMED" and parent_recovered) or (
            status == "UPSTREAM_FAILED" and parent_backend_status in {"COMPLETED", "PARTIALLY_FAILED"}
        ):
            if definition is None or definition.operation != operation:
                raise AirflowFailException(f"operation={operation} recovery_definition_unconfirmed")
            # 공고 통지만 복구된 뒤 자식 통지를 재실행하면 과거 관찰이 낡았을 수 있다.
            # 수집은 재실행하지 않고 현재 task 상태만 다시 읽어 종료 가능성을 확인한다.
            predecessor = _successful_task_result(ti, "observe_bid_notice_list_operation")
            observed = observe_operation(ti, definition, predecessor=predecessor,
                                         predecessor_backend_status=parent_backend_status)
            status = observed["status"]
    if status == "UNCONFIRMED":
        raise AirflowFailException(f"operation={operation} collection_state_unconfirmed")
    if status in {"SUCCESS", "UPSTREAM_FAILED"}:
        return {"operation": operation, "notificationStatus": "NOT_REQUIRED",
                "reason": "PREDECESSOR_COLLECTION_FAILED" if status == "UPSTREAM_FAILED" else "COLLECTION_SUCCEEDED"}
    if status != "FAILED":
        raise AirflowFailException(f"operation={operation} collection_state_unconfirmed")
    if (
        operation != "BID_NOTICE_LIST"
        and predecessor_notification.get("notificationStatus") == "NOTIFIED"
        and predecessor_notification.get("backendOperationStatus") not in {"COMPLETED", "PARTIALLY_FAILED"}
    ):
        raise AirflowFailException(f"operation={operation} predecessor_not_completed")
    collection_context = ti.xcom_pull(task_ids="create_collection_run")
    collection_run_id = collection_context.get("collectionRunId") if isinstance(collection_context, dict) else None
    if isinstance(collection_run_id, bool) or not isinstance(collection_run_id, int) or collection_run_id < 1:
        raise AirflowFailException(f"operation={operation} collection_run_id_unconfirmed")
    response = execute_remote_call(
        action=lambda: fail_collection_operation(
            endpoint_url=join_url(
                get_required_env("MATE_BACKEND_BASE_URL"),
                f"/internal/v1/nara/collection-runs/{collection_run_id}/operations/{operation}/failure",
            ),
            collection_run_id=collection_run_id,
            operation=operation,
            error_code="PIPELINE_OPERATION_FAILED",
            error_message="A required collection task failed",
            timeout_seconds=10,
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_OPERATION_FAILED,
        success_message="collection_operation_failure_notified",
        context=PipelineLogContext(
            operation=operation, remote_system="MATE_BACKEND", collection_run_id=collection_run_id
        ),
    )
    # 중복 요청은 기존 COMPLETED/PARTIALLY_FAILED 등을 반환할 수 있다.
    if response.get("operationStatus") not in {"COMPLETED", "PARTIALLY_FAILED", "FAILED", "SKIPPED", "ABORTED"}:
        raise AirflowFailException(f"operation={operation} backend_terminal_status_unconfirmed")
    return {"operation": operation, "collectionRunId": collection_run_id,
            "notificationStatus": "NOTIFIED", "backendOperationStatus": response["operationStatus"],
            "backendRunStatus": response.get("runStatus"), "duplicate": response.get("duplicate")}


def assert_operation_result(operation: str, notification_task_id: str,
                            *, skip_task_id: str | None = None) -> None:
    """실패 통지의 성공과 수집 성공을 구별해 DagRun의 마지막 실패 증거를 보존한다."""
    ti = get_current_context()["task_instance"]
    observed = _successful_task_result(ti, f"observe_{operation.lower()}_operation")
    if not isinstance(observed, dict) or observed.get("operation") != operation or observed.get("status") != "SUCCESS":
        raise AirflowFailException(f"operation={operation} collection_did_not_succeed")
    notification = ti.xcom_pull(task_ids=notification_task_id)
    task_ids = [notification_task_id] + ([skip_task_id] if skip_task_id else [])
    states = ti.get_task_states(dag_id=ti.dag_id, task_ids=task_ids, run_ids=[ti.run_id])
    current = states.get(ti.run_id) if isinstance(states, dict) else None
    if (
        isinstance(current, dict)
        and current.get(notification_task_id) == "success"
        and isinstance(notification, dict)
        and notification.get("notificationStatus") == "NOT_REQUIRED"
    ):
        return
    if skip_task_id:
        if current == {notification_task_id: "skipped", skip_task_id: "success"}:
            return
    raise AirflowFailException(f"operation={operation} notification_result_unconfirmed")


def build_operation_finalization(definition: OperationTasks, dag: Any,
                                 *, predecessor_notification: Any = None) -> Any:
    """필수 수집 노드 뒤에 관찰·통지·결과 확인을 놓고 형제 수집 edge를 추가하지 않는다."""
    operation = definition.operation
    name = operation.lower()

    @task(task_id=f"observe_{name}_operation", trigger_rule="all_done", retries=0)
    def observe() -> dict[str, object]:
        """현재 operation의 모든 최종 상태를 읽고 Run 식별자 없는 종료는 미확인으로 남긴다."""
        ti = get_current_context()["task_instance"]
        predecessor = None
        predecessor_backend_status = None
        if operation != "BID_NOTICE_LIST":
            try:
                predecessor = _successful_task_result(ti, "observe_bid_notice_list_operation")
                notified = _successful_task_result(ti, "notify_bid_notice_list_operation_failure")
            except Exception:
                return {
                    "operation": operation,
                    "status": "UNCONFIRMED",
                    "reason": "PREDECESSOR_OBSERVATION_FAILED",
                    "taskIds": [],
                }
            if not isinstance(notified, dict) or notified.get("notificationStatus") not in {"NOT_REQUIRED", "NOTIFIED"}:
                return {
                    "operation": operation,
                    "status": "UNCONFIRMED",
                    "reason": "PREDECESSOR_NOTIFICATION_UNCONFIRMED",
                    "taskIds": [],
                }
            if notified["notificationStatus"] == "NOTIFIED":
                predecessor_backend_status = notified.get("backendOperationStatus")
        result = observe_operation(ti, definition, predecessor=predecessor,
                                   predecessor_backend_status=predecessor_backend_status)
        context = ti.xcom_pull(task_ids="create_collection_run")
        run_id = context.get("collectionRunId") if isinstance(context, dict) else None
        if isinstance(run_id, bool) or not isinstance(run_id, int) or run_id < 1:
            return {
                "operation": operation,
                "status": "UNCONFIRMED",
                "reason": "COLLECTION_RUN_ID_UNCONFIRMED",
                "taskIds": [],
            }
        return result

    observation = observe()
    for task_id in definition.task_ids:
        dag.task_dict[task_id] >> observation
    if predecessor_notification is not None:
        predecessor_notification >> observation

    if operation == "PURCHASE_ITEM":
        # 기존 branch/task ID를 유지하며 통지만 단독 재실행할 수 있게 한다.
        observation >> dag.task_dict["choose_purchase_item_finalization_path"]
        notification = dag.task_dict["fail_purchase_item_operation"]
        skipped = dag.task_dict["skip_purchase_item_failure"]
    else:
        @task(task_id=f"notify_{name}_operation_failure", trigger_rule="all_done", **FAILURE_NOTIFICATION_TASK_KWARGS)
        def notify() -> dict[str, object]:
            """수집 판정만 전달하며 수집 실패를 통신 실패로 바꾸지 않는다."""
            return notify_operation_failure(operation, definition)

        notification = notify()
        observation >> notification
        skipped = None

    @task(task_id=f"assert_{name}_operation_result", trigger_rule="all_done", retries=0, do_xcom_push=False)
    def assert_result() -> None:
        """통지 경로가 끝나면 실제 수집 성공 여부를 최종 leaf에 반영한다."""
        assert_operation_result(
            operation,
            "fail_purchase_item_operation" if operation == "PURCHASE_ITEM" else f"notify_{name}_operation_failure",
            skip_task_id="skip_purchase_item_failure" if operation == "PURCHASE_ITEM" else None,
        )

    assertion = assert_result()
    notification >> assertion
    if skipped is not None:
        skipped >> assertion
    return notification


@dataclass(frozen=True)
class CollectionRunNodes:
    collection_window: Any
    collection_context: Any
    readiness_task: Any


def _collection_run_key(query_window: dict[str, str]) -> str:
    return (
        "NARA:ENRICHMENT:"
        f"{query_window['collectionMode']}:"
        f"{query_window['inqryBgnDt']}:"
        f"{query_window['inqryEndDt']}"
    )


def _manual_query_window(
    window_start: str,
    window_end: str,
    collection_mode: str,
) -> dict[str, str]:
    start = pendulum.parse(window_start, tz=KST).in_timezone(KST)
    end = pendulum.parse(window_end, tz=KST).in_timezone(KST)
    if end < start:
        raise ValueError("window_end must be greater than or equal to window_start")

    return {
        "collectionMode": collection_mode,
        "inqryBgnDt": start.format("YYYYMMDDHHmm"),
        "inqryEndDt": end.format("YYYYMMDDHHmm"),
        "windowStart": start.to_iso8601_string(),
        "windowEnd": end.to_iso8601_string(),
    }


def _excluded_operations(params: dict[str, object], collection_mode: str) -> list[str]:
    """BACKFILL 수동 실행만 구매품목 작업을 빼서 하루 단위 과거 수집 시간을 줄일 수 있게 한다.

    문자열 "false"가 참으로 읽히지 않도록 bool만 받는다. 기본값(false)이면 빈 목록이다.
    """
    value = params.get("skip_purchase_items", False)
    if not isinstance(value, bool):
        raise ValueError("skip_purchase_items must be true or false")
    if not value:
        return []
    if collection_mode != "BACKFILL":
        raise ValueError("skip_purchase_items is allowed only when collection_mode is BACKFILL")
    return [PURCHASE_ITEM_COLLECTION_OPERATION]


def _optional_str_param(params: dict[str, object], name: str) -> str | None:
    value = params.get(name)
    if isinstance(value, str) and value.strip():
        return value.strip()
    return None


def _positive_int_param(
    params: dict[str, object],
    name: str,
    env_name: str,
    default: int,
) -> int:
    value = params.get(name)
    if value is None or (isinstance(value, str) and not value.strip()):
        resolved_value = get_env_int(env_name, default)
    elif isinstance(value, bool):
        raise ValueError(f"{name} must be a positive integer")
    elif isinstance(value, int):
        resolved_value = value
    elif isinstance(value, str):
        normalized_value = value.strip()
        if not normalized_value.isascii() or not normalized_value.isdecimal():
            raise ValueError(f"{name} must be a positive integer")
        resolved_value = int(normalized_value)
    else:
        raise ValueError(f"{name} must be a positive integer")

    if resolved_value < 1:
        raise ValueError(f"{name} must be greater than or equal to 1")
    return resolved_value


def _non_negative_int_param(params: dict[str, object], name: str) -> int:
    resolved_value = int(params[name])
    if resolved_value < 0:
        raise ValueError(f"{name} must be greater than or equal to 0")
    return resolved_value


def _required_positive_int_param(params: dict[str, object], name: str) -> int:
    resolved_value = int(params[name])
    if resolved_value < 1:
        raise ValueError(f"{name} must be greater than or equal to 1")
    return resolved_value


def _collection_run_operation_readiness_url(
    collection_run_id: int,
    operation: str,
) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{operation}/readiness"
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


def build_collection_run_flow(operations: Sequence[str]) -> CollectionRunNodes:
    collection_operations = list(operations)

    @task(task_id="build_collection_window")
    def build_collection_window() -> dict[str, object]:
        context = get_current_context()
        params = context["params"]
        collection_mode = str(params["collection_mode"])
        excluded_operations = _excluded_operations(params, collection_mode)
        window_start = _optional_str_param(params, "window_start")
        window_end = _optional_str_param(params, "window_end")

        if window_start or window_end:
            if not window_start or not window_end:
                raise ValueError("window_start and window_end must be provided together")
            query_window = _manual_query_window(
                window_start=window_start,
                window_end=window_end,
                collection_mode=collection_mode,
            )
        else:
            logical_date = context["logical_date"]
            query_window = build_incremental_window(
                logical_date=logical_date,
                window_minutes=_required_positive_int_param(params, "window_minutes"),
                overlap_minutes=_non_negative_int_param(params, "overlap_minutes"),
            )

        collection_window = {
            "queryWindow": query_window,
            "collectionRunKey": _collection_run_key(query_window),
            "bidNoticeNumOfRows": _positive_int_param(
                params,
                "bid_notice_num_of_rows",
                "NARA_NUM_OF_ROWS",
                DEFAULT_BID_NOTICE_NUM_OF_ROWS,
            ),
            "licenseLimitNumOfRows": _positive_int_param(
                params,
                "license_limit_num_of_rows",
                "NARA_LICENSE_LIMIT_NUM_OF_ROWS",
                DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS,
            ),
            "participationRegionNumOfRows": _positive_int_param(
                params,
                "participation_region_num_of_rows",
                "NARA_PARTICIPATION_REGION_NUM_OF_ROWS",
                DEFAULT_PARTICIPATION_REGION_NUM_OF_ROWS,
            ),
            "purchaseItemNumOfRows": _positive_int_param(
                params,
                "purchase_item_num_of_rows",
                "NARA_PURCHASE_ITEM_NUM_OF_ROWS",
                DEFAULT_PURCHASE_ITEM_NUM_OF_ROWS,
            ),
        }
        if excluded_operations:
            # Backend는 coverage 없는 같은 key를 작업 목록 비교 없이 기존 Run으로 돌려준다.
            # 전체 작업 Run과 섞이지 않도록 뺀 작업을 key에 남긴다.
            collection_window["collectionRunKey"] += ":EXCLUDE:" + ",".join(excluded_operations)
            collection_window["excludedOperations"] = excluded_operations
        return collection_window

    @task(task_id="create_collection_run")
    def create_backend_collection_run(
        collection_window: dict[str, object],
    ) -> dict[str, object]:
        query_window = collection_window["queryWindow"]
        if not isinstance(query_window, dict):
            raise ValueError("collection_window does not contain queryWindow")
        excluded_operations = collection_window.get("excludedOperations", [])
        operations = [operation for operation in collection_operations if operation not in excluded_operations]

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
                operations=operations,
                timeout_seconds=get_env_int(
                    "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.COLLECTION_RUN_CREATED,
            success_message="collection_run_created",
            context=PipelineLogContext(remote_system="MATE_BACKEND"),
            success_context_builder=lambda response: PipelineLogContext(
                collection_run_id=int(response["collectionRunId"]),
            ),
        )
        return {
            **collection_window,
            "collectionRunId": int(run_payload["collectionRunId"]),
        }

    @task.sensor(
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
        trigger_rule="none_failed_min_one_success",
    )
    def wait_for_operation_readiness(
        collection_context: dict[str, object],
        operation: str,
    ) -> PokeReturnValue:
        collection_run_id = int(collection_context["collectionRunId"])
        readiness_payload = execute_remote_call(
            action=lambda: fetch_collection_operation_readiness(
                endpoint_url=_collection_run_operation_readiness_url(
                    collection_run_id,
                    operation,
                ),
                collection_run_id=collection_run_id,
                operation=operation,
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
                operation=operation,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_readiness_log_context,
        )

        if int(readiness_payload["failedPayloadCount"]) > 0:
            raise AirflowFailException(
                "Backend operation contains failed source payload jobs"
            )
        if int(readiness_payload["pendingPayloadCount"]) > 0:
            return PokeReturnValue(is_done=False)
        if readiness_payload["readyToComplete"] is True:
            return PokeReturnValue(is_done=True)
        raise AirflowFailException(
            "Backend operation readiness state is inconsistent"
        )

    collection_window = build_collection_window()
    collection_context = create_backend_collection_run(collection_window)
    return CollectionRunNodes(
        collection_window=collection_window,
        collection_context=collection_context,
        readiness_task=wait_for_operation_readiness,
    )
