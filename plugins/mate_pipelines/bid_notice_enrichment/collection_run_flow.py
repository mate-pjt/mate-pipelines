from dataclasses import dataclass
from typing import Any, Sequence

import pendulum

from airflow.sdk import PokeReturnValue, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend.client import (
    create_collection_run,
    fetch_collection_operation_readiness,
)
from mate_pipelines.nara.license_limit_payloads import (
    DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS,
)
from mate_pipelines.nara.participation_region_payloads import (
    DEFAULT_PARTICIPATION_REGION_NUM_OF_ROWS,
)
from mate_pipelines.nara.purchase_item_payloads import (
    DEFAULT_PURCHASE_ITEM_NUM_OF_ROWS,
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

        return {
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

    @task(task_id="create_collection_run")
    def create_backend_collection_run(
        collection_window: dict[str, object],
    ) -> dict[str, object]:
        query_window = collection_window["queryWindow"]
        if not isinstance(query_window, dict):
            raise ValueError("collection_window does not contain queryWindow")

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
                operations=collection_operations,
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
