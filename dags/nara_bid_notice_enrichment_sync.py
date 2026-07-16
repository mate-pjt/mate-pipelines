import pendulum

from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.backend.client import (
    complete_collection_operation,
    create_collection_run,
    post_source_payload_to_backend,
)
from mate_pipelines.nara.client import InqryDiv, count_nara_response_items
from mate_pipelines.nara.license_limit_payloads import (
    DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS,
    DEFAULT_LICENSE_LIMIT_URL,
    LICENSE_LIMIT_ENDPOINT_PATH,
    build_remaining_license_limit_window_page_plans,
    collect_license_limit_window_source_payload,
)
from mate_pipelines.nara.payloads import (
    BID_NOTICE_LIST_ENDPOINT_PATH,
    DEFAULT_BID_NOTICE_LIST_URL,
    build_remaining_bid_notice_page_plans,
    collect_bid_notice_source_payload,
)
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
DEFAULT_WINDOW_MINUTES = 30
DEFAULT_OVERLAP_MINUTES = 0
DEFAULT_PAGE_NO = 1
DEFAULT_BID_NOTICE_NUM_OF_ROWS = 999
DEFAULT_TIMEOUT_SECONDS = 10
COLLECTION_RUN_ENDPOINT_PATH = "/internal/v1/nara/collection-runs"
BID_NOTICE_COLLECTION_OPERATION = "BID_NOTICE_LIST"
LICENSE_LIMIT_COLLECTION_OPERATION = "LICENSE_LIMIT"
COLLECTION_RUN_OPERATIONS = [
    BID_NOTICE_COLLECTION_OPERATION,
    LICENSE_LIMIT_COLLECTION_OPERATION,
]
LOGGER = get_pipeline_logger(__name__)

DEFAULT_ARGS = {
    "owner": "mate-pipelines",
    "retries": 1,
}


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
    if isinstance(value, str) and not value.strip():
        resolved_value = get_env_int(env_name, default)
    else:
        resolved_value = int(value)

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


def _collection_run_operation_complete_url(
    collection_run_id: int,
    operation: str,
) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{operation}/complete"
        ),
    )


def _post_source_payload(
    endpoint_path: str,
    source_payload: dict[str, object],
    operation: str,
) -> dict[str, object]:
    endpoint_url = join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        endpoint_path,
    )

    # Airflow 재시도에서도 requestKey가 같으므로 backend는 기존 Job과 원문을 반환한다.
    return execute_remote_call(
        action=lambda: post_source_payload_to_backend(
            endpoint_url=endpoint_url,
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
            operation=operation,
            remote_system="MATE_BACKEND",
        ),
        success_context_builder=_backend_response_log_context,
    )


def _source_payload_log_context(
    source_payload: dict[str, object],
    *,
    operation: str,
    remote_system: str,
) -> PipelineLogContext:
    """원문이나 비밀값 없이 page 식별 정보만 로그 컨텍스트로 옮긴다."""

    request_params = source_payload.get("requestParams")
    if not isinstance(request_params, dict):
        request_params = {}

    request_key = source_payload.get("requestKey")
    collection_run_id = source_payload.get("collectionRunId")
    page_no = request_params.get("pageNo")

    return PipelineLogContext(
        operation=operation,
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
    payload_json = source_payload.get("payloadJson")
    item_count = (
        count_nara_response_items(payload_json)
        if isinstance(payload_json, dict)
        else None
    )
    request_key = source_payload.get("requestKey")

    return PipelineLogContext(
        request_key=request_key if isinstance(request_key, str) else None,
        item_count=item_count,
    )


def _backend_response_log_context(
    response_payload: dict[str, object],
) -> PipelineLogContext:
    status = response_payload.get("status")
    return PipelineLogContext(status=status if isinstance(status, str) else None)


# 이 DAG는 운영 주수집 경로다.
# 같은 collectionRunId 안에서 공고 목록을 먼저 확정한 뒤, 면허제한을 window 기준으로 수집한다.
with DAG(
    dag_id="nara_bid_notice_enrichment_sync",
    description="Collect bid notices and license limits in one backend collection run.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/30 * * * *",
    catchup=False,
    default_args=DEFAULT_ARGS,
    params={
        "window_minutes": DEFAULT_WINDOW_MINUTES,
        "overlap_minutes": DEFAULT_OVERLAP_MINUTES,
        "window_start": "",
        "window_end": "",
        "collection_mode": "INCREMENTAL",
        "bid_notice_num_of_rows": "",
        "license_limit_num_of_rows": "",
    },
    tags=["mate", "nara", "bid-notice", "enrichment"],
) as dag:
    @task(task_id="build_collection_window")
    def build_collection_window() -> dict[str, object]:
        # 수동 backfill params가 있으면 그 범위를 쓰고, 없으면 logical_date 기준 직전 30분을 쓴다.
        context = get_current_context()
        params = context["params"]
        logical_date = context["logical_date"]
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
        }

    @task(task_id="create_collection_run")
    def create_backend_collection_run(
        collection_window: dict[str, object],
    ) -> dict[str, object]:
        # backend가 collectionRunId를 발급한다. 이후 모든 payload와 complete 호출은 이 id를 사용한다.
        query_window = collection_window["queryWindow"]
        if not isinstance(query_window, dict):
            raise ValueError("collection_window does not contain queryWindow")

        # 동일 collectionRunKey 재시도는 backend가 기존 run을 반환하는 멱등 계약을 사용한다.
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
                operations=COLLECTION_RUN_OPERATIONS,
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

    @task(task_id="build_first_bid_notice_page_plan")
    def build_first_bid_notice_page_plan(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        return {
            "queryWindow": collection_context["queryWindow"],
            "inqryDiv": InqryDiv.REGISTERED_AT.value,
            "pageNo": DEFAULT_PAGE_NO,
            "numOfRows": collection_context["bidNoticeNumOfRows"],
            "collectionRunId": collection_context["collectionRunId"],
            "collectionOperation": BID_NOTICE_COLLECTION_OPERATION,
        }

    def collect_bid_notice_page(collection_plan: dict[str, object]) -> dict[str, object]:
        query_window = collection_plan["queryWindow"]
        if not isinstance(query_window, dict):
            raise ValueError("bid notice collection plan does not contain queryWindow")

        return execute_remote_call(
            action=lambda: collect_bid_notice_source_payload(
                nara_base_url=get_env(
                    "NARA_BID_NOTICE_LIST_URL",
                    DEFAULT_BID_NOTICE_LIST_URL,
                ),
                service_key=get_required_env("NARA_SERVICE_KEY"),
                query_window=query_window,
                page_no=int(collection_plan["pageNo"]),
                num_of_rows=int(collection_plan["numOfRows"]),
                inqry_div=str(collection_plan["inqryDiv"]),
                timeout_seconds=get_env_int(
                    "NARA_HTTP_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
                collection_run_id=int(collection_plan["collectionRunId"]),
                collection_operation=str(collection_plan["collectionOperation"]),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
            success_message="source_page_collected",
            context=PipelineLogContext(
                operation=BID_NOTICE_COLLECTION_OPERATION,
                remote_system="NARA",
                collection_run_id=int(collection_plan["collectionRunId"]),
                page_no=int(collection_plan["pageNo"]),
            ),
            success_context_builder=_collected_page_log_context,
        )

    @task(task_id="collect_first_bid_notice_source_payload")
    def collect_first_bid_notice_source_payload(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        # 공고 목록 첫 page를 수집한다. 이 응답의 totalCount로 나머지 page 수를 계산한다.
        return collect_bid_notice_page(collection_plan)

    @task(task_id="build_remaining_bid_notice_page_plans")
    def build_remaining_bid_notice_page_plans_task(
        collection_plan: dict[str, object],
        first_source_payload: dict[str, object],
    ) -> list[dict[str, object]]:
        return build_remaining_bid_notice_page_plans(
            collection_plan,
            first_source_payload,
        )

    @task(task_id="collect_remaining_bid_notice_source_payload")
    def collect_remaining_bid_notice_source_payload(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return collect_bid_notice_page(collection_plan)

    @task(task_id="post_first_bid_notice_source_payload_to_backend")
    def post_first_bid_notice_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return _post_source_payload(
            BID_NOTICE_LIST_ENDPOINT_PATH,
            source_payload,
            BID_NOTICE_COLLECTION_OPERATION,
        )

    @task(task_id="post_remaining_bid_notice_source_payload_to_backend")
    def post_remaining_bid_notice_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return _post_source_payload(
            BID_NOTICE_LIST_ENDPOINT_PATH,
            source_payload,
            BID_NOTICE_COLLECTION_OPERATION,
        )

    @task(
        task_id="complete_bid_notice_list_operation",
        trigger_rule="none_failed_min_one_success",
    )
    def complete_bid_notice_list_operation(
        collection_context: dict[str, object],
        first_post_result: dict[str, object],
        remaining_post_results: list[dict[str, object]],
    ) -> dict[str, object]:
        # post 결과를 인자로 받는 이유는 모든 공고 목록 page 저장 성공 뒤 complete가 실행되게 하기 위해서다.
        # Backend 비동기 처리까지 기다리는 MAT-11 readiness Sensor는 아직 이 DAG에 없다.
        # 따라서 이 단계는 기존 흐름을 유지하는 임시 경계이며 Sensor 배포 전까지 함께 운영 검토해야 한다.
        collection_run_id = int(collection_context["collectionRunId"])
        # 인자 참조로 Airflow 의존성을 명확히 유지한다. complete API에는 전달하지 않는다.
        _ = first_post_result, remaining_post_results

        # 이미 완료된 operation 재호출은 backend가 기존 완료 결과를 반환해야 한다.
        return execute_remote_call(
            action=lambda: complete_collection_operation(
                endpoint_url=_collection_run_operation_complete_url(
                    collection_run_id,
                    BID_NOTICE_COLLECTION_OPERATION,
                ),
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
            success_context_builder=_backend_response_log_context,
        )

    @task(task_id="build_first_license_limit_page_plan")
    def build_first_license_limit_page_plan(
        collection_context: dict[str, object],
        bid_notice_complete_result: dict[str, object],
    ) -> dict[str, object]:
        # bid_notice_complete_result를 인자로 받아 공고 목록 complete 이후에만 면허제한 수집을 시작한다.
        _ = bid_notice_complete_result

        return {
            "queryWindow": collection_context["queryWindow"],
            "inqryDiv": InqryDiv.REGISTERED_AT.value,
            "pageNo": DEFAULT_PAGE_NO,
            "numOfRows": collection_context["licenseLimitNumOfRows"],
            "collectionRunId": collection_context["collectionRunId"],
            "collectionOperation": LICENSE_LIMIT_COLLECTION_OPERATION,
        }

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
            success_context_builder=_collected_page_log_context,
        )

    @task(task_id="collect_first_license_limit_source_payload")
    def collect_first_license_limit_source_payload(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return collect_license_limit_window_page(collection_plan)

    @task(task_id="build_remaining_license_limit_page_plans")
    def build_remaining_license_limit_page_plans_task(
        collection_plan: dict[str, object],
        first_source_payload: dict[str, object],
    ) -> list[dict[str, object]]:
        return build_remaining_license_limit_window_page_plans(
            collection_plan,
            first_source_payload,
        )

    @task(task_id="collect_remaining_license_limit_source_payload")
    def collect_remaining_license_limit_source_payload(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return collect_license_limit_window_page(collection_plan)

    @task(task_id="post_first_license_limit_source_payload_to_backend")
    def post_first_license_limit_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return _post_source_payload(
            LICENSE_LIMIT_ENDPOINT_PATH,
            source_payload,
            LICENSE_LIMIT_COLLECTION_OPERATION,
        )

    @task(task_id="post_remaining_license_limit_source_payload_to_backend")
    def post_remaining_license_limit_source_payload(
        source_payload: dict[str, object],
    ) -> dict[str, object]:
        return _post_source_payload(
            LICENSE_LIMIT_ENDPOINT_PATH,
            source_payload,
            LICENSE_LIMIT_COLLECTION_OPERATION,
        )

    @task(
        task_id="complete_license_limit_operation",
        trigger_rule="none_failed_min_one_success",
    )
    def complete_license_limit_operation(
        collection_context: dict[str, object],
        first_post_result: dict[str, object],
        remaining_post_results: list[dict[str, object]],
    ) -> dict[str, object]:
        collection_run_id = int(collection_context["collectionRunId"])
        _ = first_post_result, remaining_post_results

        # 이미 완료된 operation 재호출은 backend가 기존 완료 결과를 반환해야 한다.
        return execute_remote_call(
            action=lambda: complete_collection_operation(
                endpoint_url=_collection_run_operation_complete_url(
                    collection_run_id,
                    LICENSE_LIMIT_COLLECTION_OPERATION,
                ),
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
            success_context_builder=_backend_response_log_context,
        )

    collection_window = build_collection_window()
    collection_context = create_backend_collection_run(collection_window)

    first_bid_notice_page_plan = build_first_bid_notice_page_plan(collection_context)
    first_bid_notice_source_payload = collect_first_bid_notice_source_payload(
        first_bid_notice_page_plan,
    )
    first_bid_notice_post_result = post_first_bid_notice_source_payload(
        first_bid_notice_source_payload,
    )
    remaining_bid_notice_page_plans = build_remaining_bid_notice_page_plans_task(
        first_bid_notice_page_plan,
        first_bid_notice_source_payload,
    )
    remaining_bid_notice_source_payloads = collect_remaining_bid_notice_source_payload.expand(
        collection_plan=remaining_bid_notice_page_plans,
    )
    remaining_bid_notice_post_results = post_remaining_bid_notice_source_payload.expand(
        source_payload=remaining_bid_notice_source_payloads,
    )
    bid_notice_complete_result = complete_bid_notice_list_operation(
        collection_context,
        first_bid_notice_post_result,
        remaining_bid_notice_post_results,
    )

    first_license_limit_page_plan = build_first_license_limit_page_plan(
        collection_context,
        bid_notice_complete_result,
    )
    first_license_limit_source_payload = collect_first_license_limit_source_payload(
        first_license_limit_page_plan,
    )
    first_license_limit_post_result = post_first_license_limit_source_payload(
        first_license_limit_source_payload,
    )
    remaining_license_limit_page_plans = build_remaining_license_limit_page_plans_task(
        first_license_limit_page_plan,
        first_license_limit_source_payload,
    )
    remaining_license_limit_source_payloads = (
        collect_remaining_license_limit_source_payload.expand(
            collection_plan=remaining_license_limit_page_plans,
        )
    )
    remaining_license_limit_post_results = post_remaining_license_limit_source_payload.expand(
        source_payload=remaining_license_limit_source_payloads,
    )
    complete_license_limit_operation(
        collection_context,
        first_license_limit_post_result,
        remaining_license_limit_post_results,
    )
