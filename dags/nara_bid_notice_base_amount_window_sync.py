import pendulum

from airflow.sdk import DAG, PokeReturnValue, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.backend.base_amount_client import (
    complete_base_amount_collection_operation,
)
from mate_pipelines.backend.client import (
    create_collection_run,
    fail_collection_operation,
    fetch_collection_operation_readiness,
    post_source_payload_to_backend,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.base_amount_payloads import (
    BASE_AMOUNT_COLLECTION_OPERATION,
    BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH,
    DEFAULT_BASE_AMOUNT_NUM_OF_ROWS,
    DEFAULT_CONSTRUCTION_BASE_AMOUNT_URL,
    BaseAmountPayloadError,
    build_remaining_base_amount_window_page_plans,
    collect_base_amount_window_source_payload,
    get_base_amount_total_count,
)
from mate_pipelines.nara.client import count_nara_response_items
from mate_pipelines.nara.window import build_incremental_window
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


KST = "Asia/Seoul"
DEFAULT_WINDOW_MINUTES = 5
DEFAULT_OVERLAP_MINUTES = 5
DEFAULT_PAGE_NO = 1
DEFAULT_TIMEOUT_SECONDS = 10
WINDOW_PRIORITY_WEIGHT = 50
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
COLLECTION_RUN_ENDPOINT_PATH = "/internal/v1/nara/collection-runs"
FAILURE_ERROR_CODE = "PIPELINE_TASK_FAILED"
FAILURE_ERROR_MESSAGE = "A required base-amount WINDOW task failed"
REQUIRED_EXECUTION_TASK_IDS = {
    "build_collection_window",
    "create_collection_run",
    "build_first_base_amount_page_plan",
    "sync_first_base_amount_page",
    "build_remaining_base_amount_page_plans",
    "sync_remaining_base_amount_page",
    "wait_for_base_amount_readiness",
    "complete_base_amount_operation",
}
FAILURE_TASK_STATES = {
    TaskInstanceState.FAILED,
    TaskInstanceState.UPSTREAM_FAILED,
}
LOGGER = get_pipeline_logger(__name__)

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


def _collection_run_key(query_window: dict[str, str]) -> str:
    return (
        "NARA:BASE_AMOUNT:"
        f"{query_window['collectionMode']}:"
        f"{query_window['inqryBgnDt']}:"
        f"{query_window['inqryEndDt']}"
    )


def _manual_query_window(window_start: str, window_end: str) -> dict[str, str]:
    start = pendulum.parse(window_start, tz=KST).in_timezone(KST)
    end = pendulum.parse(window_end, tz=KST).in_timezone(KST)
    if end < start:
        raise ValueError("window_end must be greater than or equal to window_start")

    return {
        "collectionMode": "BACKFILL",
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


def _strict_int_param(
    params: dict[str, object],
    name: str,
    *,
    minimum: int,
) -> int:
    value = params.get(name)
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer greater than or equal to {minimum}")
    if isinstance(value, int):
        resolved_value = value
    elif isinstance(value, str):
        normalized_value = value.strip()
        if not normalized_value.isascii() or not normalized_value.isdecimal():
            raise ValueError(
                f"{name} must be an integer greater than or equal to {minimum}"
            )
        resolved_value = int(normalized_value)
    else:
        raise ValueError(f"{name} must be an integer greater than or equal to {minimum}")

    if resolved_value < minimum:
        raise ValueError(f"{name} must be greater than or equal to {minimum}")

    return resolved_value


def _positive_int_param_or_env(
    params: dict[str, object],
    name: str,
    env_name: str,
    default: int,
) -> int:
    value = params.get(name)
    if value is None or (isinstance(value, str) and not value.strip()):
        resolved_value = get_env_int(env_name, default)
        if resolved_value < 1:
            raise ValueError(f"{env_name} must be greater than or equal to 1")
        return resolved_value

    return _strict_int_param(params, name, minimum=1)


def _collection_run_operation_url(
    collection_run_id: int,
    suffix: str,
) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{BASE_AMOUNT_COLLECTION_OPERATION}/{suffix}"
        ),
    )


def _backend_response_log_context(
    response_payload: dict[str, object],
) -> PipelineLogContext:
    status = response_payload.get(
        "status",
        response_payload.get("operationStatus", response_payload.get("runStatus")),
    )
    return PipelineLogContext(status=status if isinstance(status, str) else None)


def _source_payload_log_context(
    source_payload: dict[str, object],
    *,
    remote_system: str,
) -> PipelineLogContext:
    request_params = source_payload.get("requestParams")
    if not isinstance(request_params, dict):
        request_params = {}

    collection_run_id = source_payload.get("collectionRunId")
    request_key = source_payload.get("requestKey")
    page_no = request_params.get("pageNo")
    return PipelineLogContext(
        operation=BASE_AMOUNT_COLLECTION_OPERATION,
        remote_system=remote_system,
        collection_run_id=(
            collection_run_id
            if isinstance(collection_run_id, int)
            and not isinstance(collection_run_id, bool)
            else None
        ),
        request_key=request_key if isinstance(request_key, str) else None,
        page_no=(
            page_no
            if isinstance(page_no, int) and not isinstance(page_no, bool)
            else None
        ),
    )


def _collected_page_log_context(
    source_payload: dict[str, object],
) -> PipelineLogContext:
    payload = source_payload.get("payload")
    request_key = source_payload.get("requestKey")
    return PipelineLogContext(
        request_key=request_key if isinstance(request_key, str) else None,
        item_count=(
            count_nara_response_items(payload)
            if isinstance(payload, dict)
            else None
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


def _post_source_payload(source_payload: dict[str, object]) -> None:
    execute_remote_call(
        action=lambda: post_source_payload_to_backend(
            endpoint_url=join_url(
                get_required_env("MATE_BACKEND_BASE_URL"),
                BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH,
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
        success_message="source_payload_accepted",
        context=_source_payload_log_context(
            source_payload,
            remote_system="MATE_BACKEND",
        ),
        success_context_builder=_backend_response_log_context,
    )


with DAG(
    dag_id="mate-base-amount-window",
    description="Collect construction base amounts from Nara in five-minute windows.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={
        "window_minutes": DEFAULT_WINDOW_MINUTES,
        "overlap_minutes": DEFAULT_OVERLAP_MINUTES,
        "window_start": "",
        "window_end": "",
        "num_of_rows": "",
    },
    tags=["mate", "nara", "bid-notice", "base-amount"],
) as dag:
    @task(task_id="build_collection_window")
    def build_collection_window() -> dict[str, object]:
        context = get_current_context()
        params = context["params"]
        logical_date = context["logical_date"]
        window_start = _optional_str_param(params, "window_start")
        window_end = _optional_str_param(params, "window_end")

        if window_start or window_end:
            if not window_start or not window_end:
                raise ValueError("window_start and window_end must be provided together")
            query_window = _manual_query_window(window_start, window_end)
        else:
            query_window = build_incremental_window(
                logical_date=logical_date,
                window_minutes=_strict_int_param(
                    params,
                    "window_minutes",
                    minimum=1,
                ),
                overlap_minutes=_strict_int_param(
                    params,
                    "overlap_minutes",
                    minimum=0,
                ),
            )

        return {
            "queryWindow": query_window,
            "collectionRunKey": _collection_run_key(query_window),
            "numOfRows": _positive_int_param_or_env(
                params,
                "num_of_rows",
                "NARA_BASE_AMOUNT_NUM_OF_ROWS",
                DEFAULT_BASE_AMOUNT_NUM_OF_ROWS,
            ),
        }

    @task(task_id="create_collection_run")
    def create_backend_collection_run(
        collection_window: dict[str, object],
    ) -> dict[str, object]:
        query_window = collection_window.get("queryWindow")
        if not isinstance(query_window, dict):
            raise ValueError("collection_window does not contain queryWindow object")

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
                operations=[BASE_AMOUNT_COLLECTION_OPERATION],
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

    @task(task_id="build_first_base_amount_page_plan")
    def build_first_base_amount_page_plan(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        return {
            "queryWindow": collection_context["queryWindow"],
            "pageNo": DEFAULT_PAGE_NO,
            "numOfRows": collection_context["numOfRows"],
            "collectionRunId": collection_context["collectionRunId"],
            "collectionOperation": BASE_AMOUNT_COLLECTION_OPERATION,
        }

    def sync_base_amount_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        query_window = collection_plan.get("queryWindow")
        if not isinstance(query_window, dict):
            raise AirflowFailException(
                "Base-amount collection plan does not contain queryWindow object"
            )

        source_payload = execute_remote_call(
            action=lambda: collect_base_amount_window_source_payload(
                nara_base_url=get_env(
                    "NARA_CONSTRUCTION_BASE_AMOUNT_URL",
                    DEFAULT_CONSTRUCTION_BASE_AMOUNT_URL,
                ),
                service_key=get_required_env("NARA_SERVICE_KEY"),
                query_window=query_window,
                page_no=int(collection_plan["pageNo"]),
                num_of_rows=int(collection_plan["numOfRows"]),
                timeout_seconds=get_env_int(
                    "NARA_BASE_AMOUNT_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                collection_run_id=int(collection_plan["collectionRunId"]),
                collection_operation=str(collection_plan["collectionOperation"]),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
            success_message="source_page_collected",
            context=PipelineLogContext(
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                remote_system="NARA",
                collection_run_id=int(collection_plan["collectionRunId"]),
                page_no=int(collection_plan["pageNo"]),
            ),
            success_context_builder=_collected_page_log_context,
        )
        payload = source_payload.get("payload")
        if not isinstance(payload, dict):
            raise AirflowFailException(
                "Nara base-amount response does not contain payload object"
            )

        _post_source_payload(source_payload)

        try:
            total_count = get_base_amount_total_count(payload)
        except BaseAmountPayloadError as error:
            raise AirflowFailException(
                "Nara base-amount response contract is invalid"
            ) from error

        return {
            "pageNo": int(collection_plan["pageNo"]),
            "totalCount": total_count,
        }

    @task(
        task_id="sync_first_base_amount_page",
        **build_nara_http_task_kwargs(priority_weight=WINDOW_PRIORITY_WEIGHT),
    )
    def sync_first_base_amount_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return sync_base_amount_page(collection_plan)

    @task(task_id="build_remaining_base_amount_page_plans")
    def build_remaining_base_amount_page_plans_task(
        collection_plan: dict[str, object],
        first_page_result: dict[str, object],
    ) -> list[dict[str, object]]:
        try:
            return build_remaining_base_amount_window_page_plans(
                collection_plan,
                first_page_result,
            )
        except BaseAmountPayloadError as error:
            raise AirflowFailException(
                "Base-amount pagination plan is invalid"
            ) from error

    @task(
        task_id="sync_remaining_base_amount_page",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(priority_weight=WINDOW_PRIORITY_WEIGHT),
    )
    def sync_remaining_base_amount_page(
        collection_plan: dict[str, object],
    ) -> None:
        sync_base_amount_page(collection_plan)

    @task.sensor(
        mode="reschedule",
        poke_interval=READINESS_POKE_INTERVAL_SECONDS,
        timeout=READINESS_TIMEOUT_SECONDS,
        soft_fail=False,
        trigger_rule="none_failed_min_one_success",
    )
    def wait_for_base_amount_readiness(
        collection_context: dict[str, object],
    ) -> PokeReturnValue:
        collection_run_id = int(collection_context["collectionRunId"])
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
            success_message="processing_readiness_checked",
            context=PipelineLogContext(
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_readiness_log_context,
        )

        if int(readiness_payload["failedPayloadCount"]) > 0:
            raise AirflowFailException(
                "Backend base-amount operation contains failed source payload jobs"
            )
        if int(readiness_payload["pendingPayloadCount"]) > 0:
            return PokeReturnValue(is_done=False)
        if readiness_payload["readyToComplete"] is True:
            return PokeReturnValue(is_done=True)

        raise AirflowFailException(
            "Backend base-amount operation readiness state is inconsistent"
        )

    @task(task_id="complete_base_amount_operation", do_xcom_push=False)
    def complete_base_amount_operation(
        collection_context: dict[str, object],
    ) -> None:
        collection_run_id = int(collection_context["collectionRunId"])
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
            success_message="collection_operation_completed",
            context=PipelineLogContext(
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_backend_response_log_context,
        )

    @task.branch(
        task_id="choose_base_amount_finalization_path",
        trigger_rule="all_done",
    )
    def choose_base_amount_finalization_path() -> str:
        context = get_current_context()
        task_instance = context["task_instance"]
        task_states_by_run = task_instance.get_task_states(
            dag_id=task_instance.dag_id,
            task_ids=sorted(REQUIRED_EXECUTION_TASK_IDS),
            run_ids=[task_instance.run_id],
        )
        run_task_states = task_states_by_run.get(task_instance.run_id)
        if not isinstance(run_task_states, dict):
            return "fail_base_amount_operation"

        observed_task_ids = {
            required_task_id
            for required_task_id in REQUIRED_EXECUTION_TASK_IDS
            if any(
                state_key == required_task_id
                or (
                    state_key.startswith(f"{required_task_id}_")
                    and state_key.removeprefix(f"{required_task_id}_").isdecimal()
                )
                for state_key in run_task_states
            )
        }
        if observed_task_ids != REQUIRED_EXECUTION_TASK_IDS:
            return "fail_base_amount_operation"

        has_required_failure = any(
            task_state in FAILURE_TASK_STATES
            for task_state in run_task_states.values()
        )
        if has_required_failure:
            return "fail_base_amount_operation"

        # A zero-length mapped task is SKIPPED and remains on the success path.
        return "skip_base_amount_failure"

    @task(task_id="skip_base_amount_failure", do_xcom_push=False)
    def skip_base_amount_failure() -> None:
        return None

    @task(task_id="fail_base_amount_operation", do_xcom_push=False)
    def fail_base_amount_operation_task() -> None:
        task_instance = get_current_context()["task_instance"]
        collection_context = task_instance.xcom_pull(
            task_ids="create_collection_run"
        )
        if not isinstance(collection_context, dict):
            raise AirflowFailException(
                "Base-amount WINDOW failed before a Collection Run was created"
            )

        collection_run_id = collection_context.get("collectionRunId")
        if (
            not isinstance(collection_run_id, int)
            or isinstance(collection_run_id, bool)
            or collection_run_id < 1
        ):
            raise AirflowFailException(
                "Base-amount WINDOW failed before a Collection Run was created"
            )

        execute_remote_call(
            action=lambda: fail_collection_operation(
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    "failure",
                ),
                collection_run_id=collection_run_id,
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                error_code=FAILURE_ERROR_CODE,
                error_message=FAILURE_ERROR_MESSAGE,
                timeout_seconds=get_env_int(
                    "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.COLLECTION_OPERATION_FAILED,
            success_message="collection_operation_failed",
            context=PipelineLogContext(
                operation=BASE_AMOUNT_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_backend_response_log_context,
        )
        raise AirflowFailException(
            "Base-amount WINDOW operation was finalized as failed"
        )

    collection_window = build_collection_window()
    collection_context = create_backend_collection_run(collection_window)
    first_page_plan = build_first_base_amount_page_plan(collection_context)
    first_page_result = sync_first_base_amount_page(first_page_plan)
    remaining_page_plans = build_remaining_base_amount_page_plans_task(
        first_page_plan,
        first_page_result,
    )
    remaining_page_syncs = sync_remaining_base_amount_page.expand(
        collection_plan=remaining_page_plans,
    )

    readiness = wait_for_base_amount_readiness(collection_context)
    first_page_result >> readiness
    remaining_page_syncs >> readiness

    complete = complete_base_amount_operation(collection_context)
    readiness >> complete

    finalization_path = choose_base_amount_finalization_path()
    for required_node in (
        collection_window,
        collection_context,
        first_page_plan,
        first_page_result,
        remaining_page_plans,
        remaining_page_syncs,
        readiness,
        complete,
    ):
        required_node >> finalization_path

    failure_finalizer = fail_base_amount_operation_task()
    skipped_failure = skip_base_amount_failure()
    finalization_path >> failure_finalizer
    finalization_path >> skipped_failure
