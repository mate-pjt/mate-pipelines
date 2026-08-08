from dataclasses import replace
from datetime import timedelta

import pendulum

from airflow.sdk import DAG, PokeReturnValue, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.backend.client import (
    complete_collection_operation,
    create_collection_run,
    fail_collection_operation,
    fetch_collection_operation_readiness,
    get_total_notice_count,
    post_source_payload_to_backend,
)
from mate_pipelines.backend.purchase_item_client import (
    MAX_AUTOMATIC_UNRESOLVED_TARGETS,
    complete_purchase_item_operation,
    create_purchase_item_target_snapshot,
    fetch_purchase_item_readiness,
    fetch_unresolved_purchase_item_targets,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs
from mate_pipelines.nara.bid_notice_sources import (
    BID_NOTICE_SOURCE_CONFIGS,
    get_bid_notice_source_config,
)
from mate_pipelines.nara.client import InqryDiv, count_nara_response_items
from mate_pipelines.nara.license_limit_payloads import (
    DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS,
    DEFAULT_LICENSE_LIMIT_URL,
    LICENSE_LIMIT_ENDPOINT_PATH,
    LicenseLimitPayloadError,
    build_remaining_license_limit_window_page_plans,
    collect_license_limit_window_source_payload,
    get_license_limit_total_count,
)
from mate_pipelines.nara.payloads import (
    BID_NOTICE_LIST_ENDPOINT_PATH,
    BidNoticePayloadError,
    build_remaining_bid_notice_page_plans,
    collect_bid_notice_source_payload,
    get_bid_notice_total_count,
)
from mate_pipelines.nara.participation_region_payloads import (
    DEFAULT_PARTICIPATION_REGION_NUM_OF_ROWS,
    DEFAULT_PARTICIPATION_REGION_URL,
    PARTICIPATION_REGION_ENDPOINT_PATH,
    ParticipationRegionPayloadError,
    build_remaining_participation_region_page_plans,
    collect_participation_region_window_source_payload,
    get_participation_region_total_count,
)
from mate_pipelines.nara.purchase_item_payloads import (
    DEFAULT_PURCHASE_ITEM_NUM_OF_ROWS,
    PURCHASE_ITEM_COLLECTION_OPERATION,
    PURCHASE_ITEM_SOURCE_CONFIGS,
    PurchaseItemPayloadError,
    build_remaining_purchase_item_window_page_plans,
    get_purchase_item_source_config,
)
from mate_pipelines.nara.window import build_incremental_window
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
)
from mate_pipelines.purchase_item_automatic import (
    sync_purchase_item_window_page as run_purchase_item_window_page,
    sync_unresolved_purchase_item_target as run_unresolved_purchase_item_target,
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
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60
COLLECTION_RUN_ENDPOINT_PATH = "/internal/v1/nara/collection-runs"
BID_NOTICE_COLLECTION_OPERATION = "BID_NOTICE_LIST"
LICENSE_LIMIT_COLLECTION_OPERATION = "LICENSE_LIMIT"
PARTICIPATION_REGION_COLLECTION_OPERATION = "PARTICIPATION_REGION"
COLLECTION_RUN_OPERATIONS = [
    BID_NOTICE_COLLECTION_OPERATION,
    LICENSE_LIMIT_COLLECTION_OPERATION,
    PARTICIPATION_REGION_COLLECTION_OPERATION,
    PURCHASE_ITEM_COLLECTION_OPERATION,
]
PURCHASE_ITEM_WINDOW_PRIORITY_WEIGHT = 50
PURCHASE_ITEM_DIRECT_PRIORITY_WEIGHT = 10
PURCHASE_ITEM_EXECUTION_TIMEOUT = timedelta(minutes=30)
PURCHASE_ITEM_FAILURE_ERROR_CODE = "PURCHASE_ITEM_PIPELINE_FAILED"
PURCHASE_ITEM_FAILURE_ERROR_MESSAGE = (
    "A required automatic purchase-item collection task failed"
)
PURCHASE_ITEM_SUCCESSFUL_OPERATION_STATUSES = {"COMPLETED", "PARTIALLY_FAILED"}
PURCHASE_ITEM_FINALIZATION_TASK_IDS = {
    "wait_for_purchase_item_final_readiness",
    "complete_purchase_item_operation",
    "assert_purchase_item_terminal_status",
}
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
    """양의 정수 DAG 파라미터를 엄격하게 읽고, 미입력 시 환경설정을 사용한다.

    Python의 ``bool``은 ``int``의 하위 타입이고 ``int(1.5)``는 소수부를
    버리기 때문에, 곧바로 ``int(value)``를 호출하면 잘못된 설정이 1로
    바뀌어 통과한다. 따라서 허용 타입을 먼저 확인한 뒤 문자열만 변환한다.
    """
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


def _collection_run_operation_url(
    collection_run_id: int,
    operation: str,
    suffix: str,
) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{operation}/{suffix}"
        ),
    )


def _post_source_payload(
    endpoint_path: str,
    source_payload: dict[str, object],
    operation: str,
    business_type: str | None = None,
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
            business_type=business_type,
        ),
        success_context_builder=_backend_response_log_context,
    )


def _query_type_from_inqry_div(inqry_div: object) -> str | None:
    try:
        return InqryDiv(str(inqry_div)).name
    except ValueError:
        return None


def _source_payload_log_context(
    source_payload: dict[str, object],
    *,
    operation: str,
    remote_system: str,
    business_type: str | None = None,
) -> PipelineLogContext:
    """원문이나 비밀값 없이 page 식별 정보만 로그 컨텍스트로 옮긴다."""

    request_params = source_payload.get("requestParams")
    if not isinstance(request_params, dict):
        request_params = {}

    request_key = source_payload.get("requestKey")
    collection_run_id = source_payload.get("collectionRunId")
    page_no = request_params.get("pageNo")
    query_type = _query_type_from_inqry_div(request_params.get("inqryDiv"))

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
        business_type=business_type,
        query_type=query_type,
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
    status = response_payload.get(
        "status",
        response_payload.get("operationStatus", response_payload.get("runStatus")),
    )
    return PipelineLogContext(status=status if isinstance(status, str) else None)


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


# 이 DAG는 운영 주수집 경로다.
# 같은 collectionRunId 안에서 공고 목록을 먼저 확정한 뒤 보강 정보를 병렬 수집한다.
with DAG(
    dag_id="nara_bid_notice_enrichment_sync",
    description=(
        "Collect bid notices, license limits, participation regions, and purchase items "
        "in one backend collection run."
    ),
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
        "participation_region_num_of_rows": "",
        "purchase_item_num_of_rows": "",
    },
    tags=[
        "mate",
        "nara",
        "bid-notice",
        "enrichment",
        "participation-region",
        "purchase-item",
    ],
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
        """Backend 공통 Job이 모두 terminal 상태가 될 때까지 worker를 반납하며 기다린다."""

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
            # 전체 FAILED Job은 기다려도 성공으로 바뀌지 않으므로 complete 없이 종료한다.
            raise AirflowFailException(
                "Backend operation contains failed source payload jobs"
            )
        if int(readiness_payload["pendingPayloadCount"]) > 0:
            return PokeReturnValue(is_done=False)
        if readiness_payload["readyToComplete"] is True:
            # readiness 전체 응답은 XCom에 넣지 않고 완료 여부만 Airflow에 알린다.
            return PokeReturnValue(is_done=True)

        # 모든 page 전달이 끝났는데 pending도 없고 ready도 아니면 기다릴 원인이 없다.
        raise AirflowFailException("Backend operation readiness state is inconsistent")

    @task
    def build_first_bid_notice_page_plan(
        collection_context: dict[str, object],
        business_type: str,
        inqry_div: str,
    ) -> dict[str, object]:
        return {
            "queryWindow": collection_context["queryWindow"],
            "businessType": get_bid_notice_source_config(
                business_type
            ).business_type.value,
            "inqryDiv": InqryDiv(inqry_div).value,
            "pageNo": DEFAULT_PAGE_NO,
            "numOfRows": collection_context["bidNoticeNumOfRows"],
            "collectionRunId": collection_context["collectionRunId"],
            "collectionOperation": BID_NOTICE_COLLECTION_OPERATION,
        }

    def collect_bid_notice_page(collection_plan: dict[str, object]) -> dict[str, object]:
        query_window = collection_plan["queryWindow"]
        if not isinstance(query_window, dict):
            raise ValueError("bid notice collection plan does not contain queryWindow")
        source_config = get_bid_notice_source_config(
            str(collection_plan["businessType"])
        )

        return execute_remote_call(
            action=lambda: collect_bid_notice_source_payload(
                nara_base_url=get_env(
                    source_config.url_env_name,
                    source_config.default_url,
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
                source_operation=source_config.source_operation,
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
                business_type=source_config.business_type.value,
                query_type=_query_type_from_inqry_div(
                    collection_plan.get("inqryDiv")
                ),
                page_no=int(collection_plan["pageNo"]),
            ),
            success_context_builder=_collected_page_log_context,
        )

    def sync_bid_notice_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        # 원문은 이 함수의 지역 변수로만 유지하고 같은 Task 실행 안에서 Backend로 보낸다.
        source_payload = collect_bid_notice_page(collection_plan)
        payload_json = source_payload.get("payloadJson")
        if not isinstance(payload_json, dict):
            raise AirflowFailException(
                "Nara bid notice response does not contain payloadJson object"
            )

        _post_source_payload(
            BID_NOTICE_LIST_ENDPOINT_PATH,
            source_payload,
            BID_NOTICE_COLLECTION_OPERATION,
            business_type=str(collection_plan["businessType"]),
        )

        try:
            total_count = get_bid_notice_total_count(payload_json)
        except BidNoticePayloadError as error:
            # Backend에 증거 원문을 보존한 뒤 pagination 계약 오류로 즉시 실패한다.
            raise AirflowFailException(
                "Nara bid notice response contract is invalid"
            ) from error

        # 원문과 Backend 전체 응답 대신 pagination에 필요한 숫자만 반환한다.
        return {
            "pageNo": int(collection_plan["pageNo"]),
            "totalCount": total_count,
        }

    @task(**build_nara_http_task_kwargs())
    def sync_first_bid_notice_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return sync_bid_notice_page(collection_plan)

    @task
    def build_remaining_bid_notice_page_plans_task(
        collection_plan: dict[str, object],
        first_page_result: dict[str, object],
    ) -> list[dict[str, object]]:
        return build_remaining_bid_notice_page_plans(
            collection_plan,
            first_page_result,
        )

    @task(do_xcom_push=False, **build_nara_http_task_kwargs())
    def sync_remaining_bid_notice_page(
        collection_plan: dict[str, object],
    ) -> None:
        # mapped Task의 성공 여부만 downstream이 사용하므로 XCom 결과를 만들지 않는다.
        sync_bid_notice_page(collection_plan)

    @task(
        trigger_rule="none_failed_min_one_success",
        do_xcom_push=False,
    )
    def join_bid_notice_query_pages() -> None:
        # first page 성공과 zero-length mapping의 SKIPPED를 정상 경로로 합친다.
        return None

    @task(trigger_rule="all_success", do_xcom_push=False)
    def join_bid_notice_business_pages() -> None:
        return None

    @task(
        task_id="all_bid_notice_pages_delivered",
        trigger_rule="all_success",
        do_xcom_push=False,
    )
    def join_all_bid_notice_pages() -> None:
        return None

    @task_group(group_id="collect_bid_notices")
    def collect_bid_notice_business(
        collection_context: dict[str, object],
        business_type: str,
    ):
        registered_first_page_plan = build_first_bid_notice_page_plan.override(
            task_id="build_registered_first_page_plan",
        )(
            collection_context,
            business_type,
            InqryDiv.REGISTERED_AT.value,
        )
        registered_first_page_result = sync_first_bid_notice_page.override(
            task_id="sync_registered_first_page",
        )(registered_first_page_plan)
        registered_remaining_page_plans = (
            build_remaining_bid_notice_page_plans_task.override(
                task_id="build_registered_remaining_page_plans",
            )(
                registered_first_page_plan,
                registered_first_page_result,
            )
        )
        registered_remaining_page_syncs = sync_remaining_bid_notice_page.override(
            task_id="sync_registered_remaining_page",
        ).expand(
            collection_plan=registered_remaining_page_plans,
        )
        registered_pages_delivered = join_bid_notice_query_pages.override(
            task_id="registered_pages_delivered",
        )()
        registered_first_page_result >> registered_pages_delivered
        registered_remaining_page_syncs >> registered_pages_delivered

        changed_first_page_plan = build_first_bid_notice_page_plan.override(
            task_id="build_changed_first_page_plan",
        )(
            collection_context,
            business_type,
            InqryDiv.CHANGED_AT.value,
        )
        changed_first_page_result = sync_first_bid_notice_page.override(
            task_id="sync_changed_first_page",
        )(changed_first_page_plan)
        changed_remaining_page_plans = (
            build_remaining_bid_notice_page_plans_task.override(
                task_id="build_changed_remaining_page_plans",
            )(
                changed_first_page_plan,
                changed_first_page_result,
            )
        )
        changed_remaining_page_syncs = sync_remaining_bid_notice_page.override(
            task_id="sync_changed_remaining_page",
        ).expand(
            collection_plan=changed_remaining_page_plans,
        )
        changed_pages_delivered = join_bid_notice_query_pages.override(
            task_id="changed_pages_delivered",
        )()
        changed_first_page_result >> changed_pages_delivered
        changed_remaining_page_syncs >> changed_pages_delivered

        business_pages_delivered = join_bid_notice_business_pages.override(
            task_id="business_pages_delivered",
        )()
        registered_pages_delivered >> business_pages_delivered
        changed_pages_delivered >> business_pages_delivered

        return business_pages_delivered

    @task(task_id="complete_bid_notice_list_operation")
    def complete_bid_notice_list_operation(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        # readiness Sensor가 통과한 뒤에만 이 task가 실행되도록 graph dependency를 연결한다.
        collection_run_id = int(collection_context["collectionRunId"])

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

    @task.branch(task_id="choose_license_limit_collection_path")
    def choose_license_limit_collection_path(
        bid_notice_complete_result: dict[str, object],
    ) -> str:
        total_notice_count = get_total_notice_count(bid_notice_complete_result)
        if total_notice_count == 0:
            return "skip_license_limit_collection"

        return "build_first_license_limit_page_plan"

    @task(task_id="skip_license_limit_collection")
    def skip_license_limit_collection() -> None:
        # 기준 공고가 없으면 면허제한 외부 API와 Backend 원문 접수를 만들지 않는다.
        return None

    @task(
        task_id="join_license_limit_collection",
        trigger_rule="none_failed_min_one_success",
    )
    def join_license_limit_collection() -> None:
        # 선택된 정상 경로만 합치며 수집 경로 실패를 성공으로 우회하지 않는다.
        return None

    @task(task_id="build_first_license_limit_page_plan")
    def build_first_license_limit_page_plan(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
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

    def sync_license_limit_window_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        # 면허제한 원문도 Task 메모리에만 두고 같은 실행 안에서 Backend로 보낸다.
        source_payload = collect_license_limit_window_page(collection_plan)
        payload_json = source_payload.get("payloadJson")
        if not isinstance(payload_json, dict):
            raise AirflowFailException(
                "Nara license-limit response does not contain payloadJson object"
            )

        _post_source_payload(
            LICENSE_LIMIT_ENDPOINT_PATH,
            source_payload,
            LICENSE_LIMIT_COLLECTION_OPERATION,
        )

        try:
            total_count = get_license_limit_total_count(payload_json)
        except LicenseLimitPayloadError as error:
            # Backend에 증거 원문을 보존한 뒤 pagination 계약 오류로 즉시 실패한다.
            raise AirflowFailException(
                "Nara license-limit response contract is invalid"
            ) from error

        return {
            "pageNo": int(collection_plan["pageNo"]),
            "totalCount": total_count,
        }

    @task(
        task_id="sync_first_license_limit_page",
        **build_nara_http_task_kwargs(),
    )
    def sync_first_license_limit_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        return sync_license_limit_window_page(collection_plan)

    @task(task_id="build_remaining_license_limit_page_plans")
    def build_remaining_license_limit_page_plans_task(
        collection_plan: dict[str, object],
        first_page_result: dict[str, object],
    ) -> list[dict[str, object]]:
        return build_remaining_license_limit_window_page_plans(
            collection_plan,
            first_page_result,
        )

    @task(
        task_id="sync_remaining_license_limit_page",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(),
    )
    def sync_remaining_license_limit_page(
        collection_plan: dict[str, object],
    ) -> None:
        sync_license_limit_window_page(collection_plan)

    @task(task_id="complete_license_limit_operation")
    def complete_license_limit_operation(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        collection_run_id = int(collection_context["collectionRunId"])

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

    @task.branch(task_id="choose_participation_region_collection_path")
    def choose_participation_region_collection_path(
        bid_notice_complete_result: dict[str, object],
    ) -> str:
        """기준 공고 존재 여부에 따라 참가가능지역 수집 또는 생략 경로를 고른다.

        참가가능지역 데이터는 공고에 종속되므로, 앞선 공고 수집이 0건이면
        나라장터 API를 호출할 이유가 없다.
        """
        total_notice_count = get_total_notice_count(bid_notice_complete_result)
        if total_notice_count == 0:
            return "skip_participation_region_collection"

        return "build_first_participation_region_page_plan"

    @task(task_id="skip_participation_region_collection")
    def skip_participation_region_collection() -> None:
        # 기준 공고가 없으면 참가가능지역 외부 API와 Backend 원문 접수를 생략한다.
        return None

    @task(
        task_id="join_participation_region_collection",
        trigger_rule="none_failed_min_one_success",
    )
    def join_participation_region_collection() -> None:
        # 선택된 정상 경로만 합치며 page 실패가 skip 경로로 우회되지 않게 한다.
        return None

    @task(task_id="build_first_participation_region_page_plan")
    def build_first_participation_region_page_plan(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        """첫 API 호출에 필요한 window, page, collection run 정보를 묶는다.

        첫 페이지를 먼저 호출해야 응답의 totalCount로 전체 페이지 수를 계산할 수 있다.
        """
        return {
            "queryWindow": collection_context["queryWindow"],
            "inqryDiv": InqryDiv.REGISTERED_AT.value,
            "pageNo": DEFAULT_PAGE_NO,
            "numOfRows": collection_context["participationRegionNumOfRows"],
            "collectionRunId": collection_context["collectionRunId"],
            "collectionOperation": PARTICIPATION_REGION_COLLECTION_OPERATION,
        }

    def collect_participation_region_window_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        """수집 계획 한 건을 사용해 나라장터 원문 envelope를 만든다."""
        query_window = collection_plan["queryWindow"]
        if not isinstance(query_window, dict):
            raise ValueError(
                "participation-region collection plan does not contain queryWindow"
            )

        return execute_remote_call(
            action=lambda: collect_participation_region_window_source_payload(
                nara_base_url=get_env(
                    "NARA_PARTICIPATION_REGION_URL",
                    DEFAULT_PARTICIPATION_REGION_URL,
                ),
                service_key=get_required_env("NARA_SERVICE_KEY"),
                query_window=query_window,
                page_no=int(collection_plan["pageNo"]),
                num_of_rows=int(collection_plan["numOfRows"]),
                timeout_seconds=get_env_int(
                    "NARA_PARTICIPATION_REGION_HTTP_TIMEOUT_SECONDS",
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
                operation=PARTICIPATION_REGION_COLLECTION_OPERATION,
                remote_system="NARA",
                collection_run_id=int(collection_plan["collectionRunId"]),
                page_no=int(collection_plan["pageNo"]),
            ),
            success_context_builder=_collected_page_log_context,
        )

    def sync_participation_region_window_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        """한 페이지를 수집하고 같은 Task 안에서 Backend까지 전달한다.

        Task를 수집과 전송으로 나누면 원문 전체가 XCom에 저장된다. 두 동작을 한
        Task에 묶어 원문은 Backend에 바로 보내고, 다음 Task에는 페이지 계산에
        필요한 작은 결과만 전달한다.
        """
        source_payload = collect_participation_region_window_page(collection_plan)
        payload_json = source_payload.get("payloadJson")
        if not isinstance(payload_json, dict):
            raise AirflowFailException(
                "Nara participation-region response does not contain payloadJson object"
            )

        _post_source_payload(
            PARTICIPATION_REGION_ENDPOINT_PATH,
            source_payload,
            PARTICIPATION_REGION_COLLECTION_OPERATION,
        )

        try:
            total_count = get_participation_region_total_count(payload_json)
        except ParticipationRegionPayloadError as error:
            # Backend에 증거 원문을 보존한 뒤 pagination 계약 오류로 즉시 실패한다.
            raise AirflowFailException(
                "Nara participation-region response contract is invalid"
            ) from error

        return {
            "pageNo": int(collection_plan["pageNo"]),
            "totalCount": total_count,
        }

    @task(
        task_id="sync_first_participation_region_page",
        **build_nara_http_task_kwargs(),
    )
    def sync_first_participation_region_page(
        collection_plan: dict[str, object],
    ) -> dict[str, object]:
        """첫 페이지를 전송하고 나머지 페이지 계산에 필요한 건수만 반환한다."""
        return sync_participation_region_window_page(collection_plan)

    @task(task_id="build_remaining_participation_region_page_plans")
    def build_remaining_participation_region_page_plans_task(
        collection_plan: dict[str, object],
        first_page_result: dict[str, object],
    ) -> list[dict[str, object]]:
        """첫 페이지의 totalCount를 페이지 2 이후의 mapped Task 입력으로 바꾼다."""
        return build_remaining_participation_region_page_plans(
            collection_plan,
            first_page_result,
        )

    @task(
        task_id="sync_remaining_participation_region_page",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(),
    )
    def sync_remaining_participation_region_page(
        collection_plan: dict[str, object],
    ) -> None:
        """Airflow가 페이지 계획 수만큼 병렬 확장한 나머지 페이지를 처리한다."""
        sync_participation_region_window_page(collection_plan)

    @task(task_id="complete_participation_region_operation")
    def complete_participation_region_operation(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        """Backend 처리가 끝난 참가가능지역 operation을 최종 완료로 기록한다."""
        collection_run_id = int(collection_context["collectionRunId"])

        return execute_remote_call(
            action=lambda: complete_collection_operation(
                endpoint_url=_collection_run_operation_complete_url(
                    collection_run_id,
                    PARTICIPATION_REGION_COLLECTION_OPERATION,
                ),
                collection_run_id=collection_run_id,
                operation=PARTICIPATION_REGION_COLLECTION_OPERATION,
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
                operation=PARTICIPATION_REGION_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_backend_response_log_context,
        )

    @task(task_id="create_purchase_item_target_snapshot")
    def create_purchase_item_snapshot(
        collection_context: dict[str, object],
    ) -> dict[str, object]:
        collection_run_id = int(collection_context["collectionRunId"])
        return execute_remote_call(
            action=lambda: create_purchase_item_target_snapshot(
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    PURCHASE_ITEM_COLLECTION_OPERATION,
                    "targets",
                ),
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
    def collect_purchase_item_window(
        collection_context: dict[str, object],
        snapshot: dict[str, object],
        business_type: str,
    ):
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
        first_result = sync_first_window_page(first_plan)
        remaining_plans = build_remaining_window_page_plans(
            first_plan,
            first_result,
        )
        remaining_syncs = sync_remaining_window_page.expand(
            collection_plan=remaining_plans
        )
        joined = window_delivered()
        skipped >> joined
        first_result >> joined
        remaining_syncs >> joined
        return joined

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
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    PURCHASE_ITEM_COLLECTION_OPERATION,
                    "readiness",
                ),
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
        if int(summary["selectedTargetCount"]) != int(
            snapshot["selectedTargetCount"]
        ):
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
        collection_run_id = int(collection_context["collectionRunId"])
        return execute_remote_call(
            action=lambda: fetch_unresolved_purchase_item_targets(
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    PURCHASE_ITEM_COLLECTION_OPERATION,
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

    @task(
        task_id="sync_unresolved_purchase_item_target",
        do_xcom_push=False,
        **build_nara_http_task_kwargs(
            priority_weight=PURCHASE_ITEM_DIRECT_PRIORITY_WEIGHT,
            execution_timeout=PURCHASE_ITEM_EXECUTION_TIMEOUT,
        ),
    )
    def sync_unresolved_purchase_item_target(
        target: dict[str, object],
        collection_context: dict[str, object],
    ) -> None:
        run_unresolved_purchase_item_target(
            target,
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
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    PURCHASE_ITEM_COLLECTION_OPERATION,
                    "readiness",
                ),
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
        if int(summary["selectedTargetCount"]) != int(
            snapshot["selectedTargetCount"]
        ):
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
                endpoint_url=_collection_run_operation_url(
                    collection_run_id,
                    PURCHASE_ITEM_COLLECTION_OPERATION,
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
            success_message="purchase_item_operation_completed",
            context=PipelineLogContext(
                operation=PURCHASE_ITEM_COLLECTION_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=_backend_response_log_context,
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
        task_instance = get_current_context()["task_instance"]
        task_states_by_run = task_instance.get_task_states(
            dag_id=task_instance.dag_id,
            task_ids=sorted(PURCHASE_ITEM_FINALIZATION_TASK_IDS),
            run_ids=[task_instance.run_id],
        )
        run_task_states = task_states_by_run.get(task_instance.run_id)
        if not isinstance(run_task_states, dict):
            return "fail_purchase_item_operation"
        if set(run_task_states) != PURCHASE_ITEM_FINALIZATION_TASK_IDS:
            return "fail_purchase_item_operation"
        if any(
            task_state != TaskInstanceState.SUCCESS
            for task_state in run_task_states.values()
        ):
            return "fail_purchase_item_operation"
        return "skip_purchase_item_failure"

    @task(task_id="skip_purchase_item_failure", do_xcom_push=False)
    def skip_purchase_item_failure() -> None:
        return None

    @task(task_id="fail_purchase_item_operation", do_xcom_push=False)
    def fail_purchase_item_operation_task() -> None:
        task_instance = get_current_context()["task_instance"]
        collection_context = task_instance.xcom_pull(task_ids="create_collection_run")
        if not isinstance(collection_context, dict):
            raise AirflowFailException(
                "Purchase-item collection failed before a Collection Run was created"
            )
        collection_run_id = collection_context.get("collectionRunId")
        if (
            isinstance(collection_run_id, bool)
            or not isinstance(collection_run_id, int)
            or collection_run_id < 1
        ):
            raise AirflowFailException(
                "Purchase-item collection failed before a Collection Run was created"
            )

        complete_result = task_instance.xcom_pull(
            task_ids="complete_purchase_item_operation"
        )
        if not (
            isinstance(complete_result, dict)
            and complete_result.get("operationStatus") == "FAILED"
        ):
            execute_remote_call(
                action=lambda: fail_collection_operation(
                    endpoint_url=_collection_run_operation_url(
                        collection_run_id,
                        PURCHASE_ITEM_COLLECTION_OPERATION,
                        "failure",
                    ),
                    collection_run_id=collection_run_id,
                    operation=PURCHASE_ITEM_COLLECTION_OPERATION,
                    error_code=PURCHASE_ITEM_FAILURE_ERROR_CODE,
                    error_message=PURCHASE_ITEM_FAILURE_ERROR_MESSAGE,
                    timeout_seconds=get_env_int(
                        "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                        DEFAULT_TIMEOUT_SECONDS,
                    ),
                    auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
                ),
                logger=LOGGER,
                success_event_code=PipelineEventCode.COLLECTION_OPERATION_FAILED,
                success_message="purchase_item_operation_failed",
                context=PipelineLogContext(
                    operation=PURCHASE_ITEM_COLLECTION_OPERATION,
                    remote_system="MATE_BACKEND",
                    collection_run_id=collection_run_id,
                ),
                success_context_builder=_backend_response_log_context,
            )
        raise AirflowFailException(
            "Purchase-item collection operation was finalized as failed"
        )

    collection_window = build_collection_window()
    collection_context = create_backend_collection_run(collection_window)

    bid_notice_business_joins = [
        collect_bid_notice_business.override(
            group_id=source_config.task_group_id,
        )(
            collection_context,
            source_config.business_type.value,
        )
        for source_config in BID_NOTICE_SOURCE_CONFIGS
    ]

    all_bid_notice_pages_delivered = join_all_bid_notice_pages()
    for business_join in bid_notice_business_joins:
        business_join >> all_bid_notice_pages_delivered

    bid_notice_readiness = wait_for_operation_readiness.override(
        task_id="wait_for_bid_notice_list_readiness",
        trigger_rule="all_success",
    )(
        collection_context,
        BID_NOTICE_COLLECTION_OPERATION,
    )
    all_bid_notice_pages_delivered >> bid_notice_readiness

    bid_notice_complete_result = complete_bid_notice_list_operation(collection_context)
    bid_notice_readiness >> bid_notice_complete_result

    license_limit_collection_path = choose_license_limit_collection_path(
        bid_notice_complete_result,
    )
    first_license_limit_page_plan = build_first_license_limit_page_plan(
        collection_context,
    )
    skipped_license_limit_collection = skip_license_limit_collection()
    license_limit_collection_path >> first_license_limit_page_plan
    license_limit_collection_path >> skipped_license_limit_collection

    first_license_limit_page_result = sync_first_license_limit_page(
        first_license_limit_page_plan,
    )
    remaining_license_limit_page_plans = build_remaining_license_limit_page_plans_task(
        first_license_limit_page_plan,
        first_license_limit_page_result,
    )
    remaining_license_limit_page_syncs = sync_remaining_license_limit_page.expand(
        collection_plan=remaining_license_limit_page_plans,
    )

    license_limit_collection_join = join_license_limit_collection()
    skipped_license_limit_collection >> license_limit_collection_join
    first_license_limit_page_result >> license_limit_collection_join
    remaining_license_limit_page_syncs >> license_limit_collection_join

    license_limit_readiness = wait_for_operation_readiness.override(
        task_id="wait_for_license_limit_readiness",
    )(
        collection_context,
        LICENSE_LIMIT_COLLECTION_OPERATION,
    )
    license_limit_collection_join >> license_limit_readiness

    license_limit_complete_result = complete_license_limit_operation(collection_context)
    license_limit_readiness >> license_limit_complete_result

    # 참가가능지역 수집 흐름:
    # 기준 공고 확인 -> 첫 페이지 수집 -> 나머지 페이지 병렬 수집 -> Backend 처리 대기
    # -> operation 완료. 공고가 0건이면 외부 호출 없이 skip 경로가 join으로 들어간다.
    participation_region_collection_path = (
        choose_participation_region_collection_path(bid_notice_complete_result)
    )
    first_participation_region_page_plan = (
        build_first_participation_region_page_plan(collection_context)
    )
    skipped_participation_region_collection = skip_participation_region_collection()
    participation_region_collection_path >> first_participation_region_page_plan
    participation_region_collection_path >> skipped_participation_region_collection

    first_participation_region_page_result = sync_first_participation_region_page(
        first_participation_region_page_plan,
    )
    remaining_participation_region_page_plans = (
        build_remaining_participation_region_page_plans_task(
            first_participation_region_page_plan,
            first_participation_region_page_result,
        )
    )
    remaining_participation_region_page_syncs = (
        sync_remaining_participation_region_page.expand(
            collection_plan=remaining_participation_region_page_plans,
        )
    )

    participation_region_collection_join = join_participation_region_collection()
    skipped_participation_region_collection >> participation_region_collection_join
    first_participation_region_page_result >> participation_region_collection_join
    remaining_participation_region_page_syncs >> participation_region_collection_join

    participation_region_readiness = wait_for_operation_readiness.override(
        task_id="wait_for_participation_region_readiness",
    )(
        collection_context,
        PARTICIPATION_REGION_COLLECTION_OPERATION,
    )
    participation_region_collection_join >> participation_region_readiness

    participation_region_complete_result = complete_participation_region_operation(
        collection_context,
    )
    participation_region_readiness >> participation_region_complete_result

    purchase_item_snapshot = create_purchase_item_snapshot(collection_context)
    bid_notice_complete_result >> purchase_item_snapshot
    purchase_item_window_joins = [
        collect_purchase_item_window.override(group_id=config.task_group_id)(
            collection_context,
            purchase_item_snapshot,
            config.business_type,
        )
        for config in PURCHASE_ITEM_SOURCE_CONFIGS
    ]
    purchase_item_windows_joined = join_purchase_item_windows()
    for business_join in purchase_item_window_joins:
        business_join >> purchase_item_windows_joined

    purchase_item_window_processing = wait_for_purchase_item_window_processing(
        collection_context,
        purchase_item_snapshot,
    )
    purchase_item_windows_joined >> purchase_item_window_processing

    unresolved_purchase_item_targets = fetch_unresolved_targets(collection_context)
    purchase_item_window_processing >> unresolved_purchase_item_targets
    unresolved_purchase_item_syncs = sync_unresolved_purchase_item_target.partial(
        collection_context=collection_context,
    ).expand(target=unresolved_purchase_item_targets)

    purchase_item_final_readiness = wait_for_purchase_item_final_readiness(
        collection_context,
        purchase_item_snapshot,
    )
    unresolved_purchase_item_targets >> purchase_item_final_readiness
    unresolved_purchase_item_syncs >> purchase_item_final_readiness
    purchase_item_complete_result = complete_purchase_items(collection_context)
    purchase_item_final_readiness >> purchase_item_complete_result
    purchase_item_status_assertion = assert_purchase_item_terminal_status(
        purchase_item_complete_result
    )

    purchase_item_finalization_path = choose_purchase_item_finalization_path()
    for required_node in (
        purchase_item_snapshot,
        *purchase_item_window_joins,
        purchase_item_windows_joined,
        purchase_item_window_processing,
        unresolved_purchase_item_targets,
        unresolved_purchase_item_syncs,
        purchase_item_final_readiness,
        purchase_item_complete_result,
        purchase_item_status_assertion,
    ):
        required_node >> purchase_item_finalization_path

    purchase_item_failure_finalizer = fail_purchase_item_operation_task()
    skipped_purchase_item_failure = skip_purchase_item_failure()
    purchase_item_finalization_path >> purchase_item_failure_finalizer
    purchase_item_finalization_path >> skipped_purchase_item_failure
