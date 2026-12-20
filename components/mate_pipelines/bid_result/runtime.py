"""Shared BID_RESULT collection runtime without Airflow graph definitions."""

from math import ceil

import pendulum
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.backend.bid_result_client import (
    BID_RESULT_OPERATION,
    RECHECK_TARGET_LIMIT,
    UNRESOLVED_TARGET_PAGE_LIMIT,
    create_bid_result_detail_targets,
    create_bid_result_recheck_run,
    fetch_bid_result_readiness,
    fetch_unresolved_bid_result_targets,
    ingest_bid_result_source_payload,
    report_bid_result_target_failure,
    validate_bid_result_complete,
)
from mate_pipelines.backend.client import (
    complete_collection_operation,
    fail_collection_operation,
)
from mate_pipelines.nara.bid_result_client import (
    BidResultFetchedPage,
    fetch_bid_result_execution_page,
    fetch_bid_result_notice_page,
)
from mate_pipelines.nara.bid_result_sources import (
    BidResultRequestKind,
    get_bid_result_source_config_by_operation,
    load_bid_result_client_settings,
)
from mate_pipelines.nara.client import count_nara_response_items, is_nara_no_data_response
from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
)
from mate_pipelines.remote_errors import RemoteCallError, RemoteErrorType
from mate_pipelines.runtime_config import (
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
DEFAULT_BACKEND_TIMEOUT_SECONDS = 10
DEFAULT_MAX_MAP_LENGTH = 1024
# 상세 대상 1건마다 mapped task를 만들면 Airflow max_map_length(1024)에 막힌다.
# 분류번호가 수백 개인 유찰 공고 하나만으로 상세 대상이 1,400건을 넘으므로 task 하나가 여러 대상을 차례로 처리한다.
DETAIL_TARGET_BATCH_SIZE = 10
RECHECK_ENDPOINT = "/internal/v1/nara/bid-result-recheck-runs"
INGEST_ENDPOINT = "/internal/v1/nara/bid-result-source-payloads"
GENERIC_FAILURE_CODE = "BID_RESULT_PIPELINE_FAILED"
GENERIC_FAILURE_MESSAGE = "A required BID_RESULT collection task failed"
SUCCESSFUL_OPERATION_STATUSES = {"COMPLETED", "PARTIALLY_FAILED"}
RETRYABLE_ERROR_TYPES = {
    RemoteErrorType.TIMEOUT,
    RemoteErrorType.CONNECTION_ERROR,
    RemoteErrorType.RATE_LIMITED,
    RemoteErrorType.REMOTE_SERVER_ERROR,
    RemoteErrorType.UNKNOWN_REMOTE_ERROR,
}
LOGGER = get_pipeline_logger(__name__)


class BidResultPayloadContractError(RuntimeError):
    """Raw response cannot safely determine direct target pagination."""


def _backend_url(path: str) -> str:
    return join_url(get_required_env("MATE_BACKEND_BASE_URL"), path)


def _operation_url(collection_run_id: int, suffix: str) -> str:
    return _backend_url(
        f"/internal/v1/nara/collection-runs/{collection_run_id}"
        f"/operations/{BID_RESULT_OPERATION}/{suffix}"
    )


def _backend_timeout() -> int:
    value = get_env_int(
        "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
        DEFAULT_BACKEND_TIMEOUT_SECONDS,
    )
    if value < 1:
        raise AirflowFailException("MATE_BACKEND_HTTP_TIMEOUT_SECONDS must be positive")
    return value


def _auth_token() -> str | None:
    return get_optional_env("MATE_BACKEND_INGESTION_TOKEN")


def bid_result_backend_url(path: str) -> str:
    """Build an internal BID_RESULT Backend URL from runtime configuration."""

    return _backend_url(path)


def bid_result_backend_timeout() -> int:
    """Return the validated Backend timeout shared by both BID_RESULT DAGs."""

    return _backend_timeout()


def bid_result_backend_auth_token() -> str | None:
    """Return the optional internal ingestion token without exposing it to XCom."""

    return _auth_token()


def _strict_int(
    value: object,
    field_name: str,
    *,
    minimum: int,
    maximum: int,
) -> int:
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


def build_scheduled_recheck_plan(
    anchor: pendulum.DateTime,
    limit: object,
) -> dict[str, object]:
    execution_anchor = anchor.in_timezone(KST)
    window_start = execution_anchor.start_of("minute").subtract(
        minutes=execution_anchor.minute % 5
    )
    window_end = window_start.add(minutes=5).subtract(seconds=1)
    return {
        "collectionRunKey": (
            "bid-result-recheck:"
            f"{execution_anchor.in_timezone(UTC).to_iso8601_string()}"
        ),
        "windowStart": window_start.to_iso8601_string(),
        "windowEnd": window_end.to_iso8601_string(),
        "limit": _strict_int(
            limit,
            "limit",
            minimum=1,
            maximum=RECHECK_TARGET_LIMIT,
        ),
    }


def create_scheduled_recheck_run(plan: dict[str, object]) -> dict[str, object]:
    return execute_remote_call(
        action=lambda: create_bid_result_recheck_run(
            _backend_url(RECHECK_ENDPOINT),
            collection_run_key=str(plan["collectionRunKey"]),
            window_start=str(plan["windowStart"]),
            window_end=str(plan["windowEnd"]),
            limit=int(plan["limit"]),
            timeout_seconds=_backend_timeout(),
            auth_token=_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_RUN_CREATED,
        success_message="bid_result_recheck_run_created",
        context=PipelineLogContext(
            operation=BID_RESULT_OPERATION,
            remote_system="MATE_BACKEND",
        ),
        success_context_builder=lambda response: PipelineLogContext(
            collection_run_id=int(response["collectionRunId"]),
            selected_target_count=int(response["selectedTargetCount"]),
        ),
    )


def _max_map_length() -> int:
    try:
        configured = get_env_int("AIRFLOW__CORE__MAX_MAP_LENGTH", DEFAULT_MAX_MAP_LENGTH)
    except ValueError:
        raise AirflowFailException("AIRFLOW__CORE__MAX_MAP_LENGTH must be an integer") from None
    if configured < 1:
        raise AirflowFailException("AIRFLOW__CORE__MAX_MAP_LENGTH must be positive")
    return configured


def airflow_max_map_length() -> int:
    """Return Airflow's validated dynamic mapping limit."""

    return _max_map_length()


def prepare_summary_targets(run: dict[str, object]) -> list[dict[str, object]]:
    targets = run.get("targets")
    if not isinstance(targets, list):
        raise AirflowFailException("Backend BID_RESULT summary targets are missing")
    selected_count = int(run["selectedTargetCount"])
    if selected_count != len(targets) or selected_count > RECHECK_TARGET_LIMIT:
        raise AirflowFailException("Backend BID_RESULT summary target count is invalid")
    if selected_count > _max_map_length():
        raise AirflowFailException("BID_RESULT summary targets exceed Airflow max_map_length")
    collection_run_id = int(run["collectionRunId"])
    return [{**target, "collectionRunId": collection_run_id} for target in targets]


def _target_context(
    target: dict[str, object],
    page_no: int,
    remote_system: str,
) -> PipelineLogContext:
    return PipelineLogContext(
        operation=BID_RESULT_OPERATION,
        remote_system=remote_system,
        collection_run_id=int(target["collectionRunId"]),
        target_id=int(target["targetId"]),
        request_key=str(target["directRequestKey"]),
        business_type=str(target["businessType"]),
        page_no=page_no,
    )


def _fetch_direct_page(
    target: dict[str, object],
    page_no: int,
) -> BidResultFetchedPage | FinalRemoteCallFailure:
    settings = load_bid_result_client_settings()
    source_operation = str(target["sourceOperation"])
    config = get_bid_result_source_config_by_operation(source_operation)
    binding = str(target.get("targetBinding", "NOTICE"))

    def fetch() -> BidResultFetchedPage:
        if binding == "NOTICE":
            return fetch_bid_result_notice_page(
                purpose=config.purpose,
                service_base_url=settings.service_base_url,
                service_key=get_required_env("NARA_SERVICE_KEY"),
                business_type=str(target["businessType"]),
                bid_ntce_no=str(target["bidNtceNo"]),
                page_no=page_no,
                num_of_rows=settings.num_of_rows,
                timeout_seconds=settings.timeout_seconds,
            )
        if binding == "RESULT":
            return fetch_bid_result_execution_page(
                purpose=config.purpose,
                service_base_url=settings.service_base_url,
                service_key=get_required_env("NARA_SERVICE_KEY"),
                business_type=str(target["businessType"]),
                bid_ntce_no=str(target["bidNtceNo"]),
                bid_ntce_ord=str(target["bidNtceOrd"]),
                bid_clsfc_no=str(target["bidClsfcNo"]),
                request_rbid_no=str(target["rbidNo"]),
                page_no=page_no,
                num_of_rows=settings.num_of_rows,
                timeout_seconds=settings.timeout_seconds,
            )
        raise AirflowFailException("BID_RESULT targetBinding is invalid")

    return execute_remote_call_with_final_failure_outcome(
        action=fetch,
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
        success_message="bid_result_source_page_collected",
        context=_target_context(target, page_no, "NARA"),
        success_context_builder=lambda page: PipelineLogContext(
            item_count=count_nara_response_items(page.payload_json)
        ),
    )


def _total_count(payload: dict[str, object]) -> int:
    if is_nara_no_data_response(payload):
        return 0
    response = payload.get("response")
    body = response.get("body") if isinstance(response, dict) else None
    total_count = body.get("totalCount") if isinstance(body, dict) else None
    if isinstance(total_count, bool) or not isinstance(total_count, int) or total_count < 0:
        raise BidResultPayloadContractError(
            "Nara BID_RESULT totalCount must be a non-negative integer"
        )
    return total_count


def bid_result_total_count(payload: dict[str, object]) -> int:
    """Read a BID_RESULT totalCount while preserving resultCode=03 as zero."""

    return _total_count(payload)


def _page_request_key(target: dict[str, object], page_no: int) -> str:
    return f"{target['directRequestKey']}:page={page_no}"


def _build_ingest_payload(
    target: dict[str, object],
    fetched: BidResultFetchedPage,
    page_no: int,
    target_page_count: int,
) -> dict[str, object]:
    config = get_bid_result_source_config_by_operation(fetched.source_operation)
    binding = str(target.get("targetBinding", "NOTICE"))
    request_kind = (
        BidResultRequestKind.BID_NOTICE
        if binding == "NOTICE"
        else BidResultRequestKind.RESULT_EXECUTION
    )
    if request_kind not in config.request_kinds:
        raise AirflowFailException("BID_RESULT source operation/request scope mismatch")
    return {
        "source": "NARA",
        "sourceOperation": fetched.source_operation,
        # Backend의 direct HTTP scope는 target binding과 무관하게 BID_NOTICE다.
        # RESULT_EXECUTION은 나라장터 요청 파라미터 모양을 고르는 Pipeline 내부 구분이다.
        "requestScope": BidResultRequestKind.BID_NOTICE.value,
        "businessType": fetched.business_type.value,
        "requestKey": _page_request_key(target, page_no),
        "requestParams": dict(fetched.request_params),
        "payloadJson": fetched.payload_json,
        "fetchedAt": pendulum.now(UTC).to_iso8601_string(),
        "collectionRunId": int(target["collectionRunId"]),
        "collectionOperation": BID_RESULT_OPERATION,
        "pageNo": page_no,
        "targetId": int(target["targetId"]),
        "targetPageCount": target_page_count,
    }


def _post_page(
    target: dict[str, object],
    fetched: BidResultFetchedPage,
    page_no: int,
    target_page_count: int,
) -> None:
    request_payload = _build_ingest_payload(
        target,
        fetched,
        page_no,
        target_page_count,
    )
    post_bid_result_source_payload(
        request_payload,
        context=_target_context(target, page_no, "MATE_BACKEND"),
    )


def post_bid_result_source_payload(
    request_payload: dict[str, object],
    *,
    context: PipelineLogContext,
) -> dict[str, object]:
    """Post one raw BID_RESULT page and preserve the shared logging contract."""

    return execute_remote_call(
        action=lambda: ingest_bid_result_source_payload(
            _backend_url(INGEST_ENDPOINT),
            request_payload=request_payload,
            timeout_seconds=_backend_timeout(),
            auth_token=_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
        success_message="bid_result_source_payload_accepted",
        context=context,
        success_context_builder=lambda response: PipelineLogContext(
            status=str(response["status"]),
            item_count=int(response["receivedItemCount"]),
            succeeded_item_count=int(response["succeededItemCount"]),
            failed_item_count=int(response["failedItemCount"]),
        ),
    )


def _report_target_failure(
    target: dict[str, object],
    page_no: int,
    *,
    error_type: RemoteErrorType,
    retryable: bool,
) -> None:
    target_id = int(target["targetId"])
    collection_run_id = int(target["collectionRunId"])
    request_payload = {
        "collectionRunId": collection_run_id,
        "sourceOperation": str(target["sourceOperation"]),
        "businessType": str(target["businessType"]),
        "directRequestKey": str(target["directRequestKey"]),
        "failedPageNo": page_no,
        "errorType": error_type.value,
        "errorCode": f"NARA_{error_type.value}",
        "retryable": retryable,
        "failedAt": pendulum.now(UTC).to_iso8601_string(),
    }
    execute_remote_call(
        action=lambda: report_bid_result_target_failure(
            _backend_url(f"/internal/v1/nara/bid-result-targets/{target_id}/failures"),
            request_payload=request_payload,
            target_id=target_id,
            collection_run_id=collection_run_id,
            timeout_seconds=_backend_timeout(),
            auth_token=_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.BID_RESULT_TARGET_FAILED,
        success_message="bid_result_target_failure_reported",
        context=_target_context(target, page_no, "MATE_BACKEND"),
        success_context_builder=lambda response: PipelineLogContext(
            status=str(response["outcome"]),
            error_type=error_type,
        ),
    )


def sync_direct_target(target: dict[str, object]) -> None:
    first = _fetch_direct_page(target, 1)
    if isinstance(first, FinalRemoteCallFailure):
        _report_target_failure(
            target,
            1,
            error_type=first.error_type,
            retryable=first.error_type in RETRYABLE_ERROR_TYPES,
        )
        return
    try:
        total_count = _total_count(first.payload_json)
    except BidResultPayloadContractError:
        # targetPageCount를 모르는 상태에서 임의 원문을 저장하지 않는다.
        _report_target_failure(
            target,
            1,
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
        return
    num_of_rows = int(first.request_params["numOfRows"])
    target_page_count = max(1, ceil(total_count / num_of_rows))

    for page_no in range(1, target_page_count + 1):
        fetched = first if page_no == 1 else _fetch_direct_page(target, page_no)
        if isinstance(fetched, FinalRemoteCallFailure):
            _report_target_failure(
                target,
                page_no,
                error_type=fetched.error_type,
                retryable=fetched.error_type in RETRYABLE_ERROR_TYPES,
            )
            return
        try:
            current_total = _total_count(fetched.payload_json)
        except BidResultPayloadContractError:
            _report_target_failure(
                target,
                page_no,
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
            return
        if current_total != total_count:
            _report_target_failure(
                target,
                page_no,
                error_type=RemoteErrorType.CONTRACT_ERROR,
                retryable=False,
            )
            return
        _post_page(target, fetched, page_no, target_page_count)


def batch_detail_targets(
    targets: list[dict[str, object]],
) -> list[list[dict[str, object]]]:
    """상세 대상을 순서대로 묶어 mapped task 수가 max_map_length를 넘지 않게 한다."""

    batches = [
        targets[index : index + DETAIL_TARGET_BATCH_SIZE]
        for index in range(0, len(targets), DETAIL_TARGET_BATCH_SIZE)
    ]
    if len(batches) > _max_map_length():
        raise AirflowFailException(
            "BID_RESULT detail target batches exceed Airflow max_map_length"
        )
    return batches


def sync_direct_targets(
    targets: list[dict[str, object]],
    *,
    retry_attempt: bool,
) -> None:
    """묶음 안의 상세 대상을 차례로 수집한다.

    대상 1건마다 task를 만들던 때처럼 대상마다 시도 횟수가 따로 쌓이도록 한다.
    재시도할 수 있는 오류가 나도 묶음의 나머지 대상은 이번 시도에서 계속 수집하고, 끝난 뒤
    첫 오류를 올려 Airflow가 묶음을 다시 실행하게 한다. 그래서 앞 대상의 재시도가 뒤 대상의
    시도 기회를 빼앗지 않는다. 마지막 시도의 원격 실패는 sync_direct_target이 대상별로 보고한다.

    재시도 때는 Backend가 아직 미해결로 보는 대상만 남긴다. 앞선 시도에서 원문을 보낸 대상을
    다시 조회하다 실패하면, 데이터가 들어간 대상을 외부 실패로 보고하게 되기 때문이다.
    """

    if retry_attempt and targets:
        targets = _keep_still_unresolved(targets)
    first_retryable_error: RemoteCallError | None = None
    for target in targets:
        try:
            sync_direct_target(target)
        except RemoteCallError as error:
            # 재시도할 수 있는 원격 오류만 여기까지 올라온다. 영구 오류는 AirflowFailException으로 바로 끝낸다.
            if first_retryable_error is None:
                first_retryable_error = error
    if first_retryable_error is not None:
        raise first_retryable_error


def _keep_still_unresolved(targets: list[dict[str, object]]) -> list[dict[str, object]]:
    collection_run_ids = {int(target["collectionRunId"]) for target in targets}
    if len(collection_run_ids) != 1:
        raise AirflowFailException("BID_RESULT detail batch mixes Collection Runs")
    unresolved_ids = {
        int(target["targetId"])
        for target in load_unresolved_targets(collection_run_ids.pop())
    }
    return [target for target in targets if int(target["targetId"]) in unresolved_ids]


def fetch_readiness(collection_run_id: int) -> dict[str, object]:
    return execute_remote_call(
        action=lambda: fetch_bid_result_readiness(
            _operation_url(collection_run_id, "readiness"),
            collection_run_id=collection_run_id,
            timeout_seconds=_backend_timeout(),
            auth_token=_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.PROCESSING_READINESS_CHECKED,
        success_message="bid_result_readiness_checked",
        context=PipelineLogContext(
            operation=BID_RESULT_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=lambda response: PipelineLogContext(
            status="READY" if response["readyToComplete"] else "WAITING",
            pending_payload_count=int(response["pendingPayloadCount"]),
            failed_payload_count=int(response["failedPayloadCount"]),
        ),
    )


def create_detail_target_snapshot(collection_run_id: int) -> dict[str, object]:
    return execute_remote_call(
        action=lambda: create_bid_result_detail_targets(
            _operation_url(collection_run_id, "detail-targets"),
            collection_run_id=collection_run_id,
            timeout_seconds=_backend_timeout(),
            auth_token=_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.BID_RESULT_DETAIL_TARGETS_SNAPSHOTTED,
        success_message="bid_result_detail_targets_snapshotted",
        context=PipelineLogContext(
            operation=BID_RESULT_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=lambda response: PipelineLogContext(
            selected_target_count=int(response["selectedTargetCount"])
        ),
    )


def load_unresolved_targets(collection_run_id: int) -> list[dict[str, object]]:
    targets: list[dict[str, object]] = []
    cursor: int | None = None
    while True:
        page = execute_remote_call(
            action=lambda cursor=cursor: fetch_unresolved_bid_result_targets(
                _operation_url(collection_run_id, "unresolved-targets"),
                collection_run_id=collection_run_id,
                after_target_id=cursor,
                limit=UNRESOLVED_TARGET_PAGE_LIMIT,
                timeout_seconds=_backend_timeout(),
                auth_token=_auth_token(),
            ),
            logger=LOGGER,
            success_event_code=PipelineEventCode.BID_RESULT_UNRESOLVED_FETCHED,
            success_message="bid_result_unresolved_targets_fetched",
            context=PipelineLogContext(
                operation=BID_RESULT_OPERATION,
                remote_system="MATE_BACKEND",
                collection_run_id=collection_run_id,
            ),
            success_context_builder=lambda response: PipelineLogContext(
                pending_count=len(response["targets"])
            ),
        )
        targets.extend(page["targets"])
        if len(targets) > _max_map_length() * DETAIL_TARGET_BATCH_SIZE:
            raise AirflowFailException(
                "BID_RESULT detail target batches exceed Airflow max_map_length"
            )
        if not page["hasNext"]:
            break
        next_cursor = int(page["nextAfterTargetId"])
        if cursor is not None and next_cursor <= cursor:
            raise AirflowFailException("BID_RESULT unresolved target cursor did not advance")
        cursor = next_cursor
    return [{**target, "collectionRunId": collection_run_id} for target in targets]


def complete_bid_result_operation(collection_run_id: int) -> dict[str, object]:
    response = execute_remote_call(
        action=lambda: complete_collection_operation(
            _operation_url(collection_run_id, "complete"),
            collection_run_id,
            BID_RESULT_OPERATION,
            timeout_seconds=_backend_timeout(),
            auth_token=_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_OPERATION_COMPLETED,
        success_message="bid_result_operation_completed",
        context=PipelineLogContext(
            operation=BID_RESULT_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=lambda result: PipelineLogContext(
            status=str(result["operationStatus"])
        ),
    )
    return validate_bid_result_complete(response, collection_run_id=collection_run_id)


def fail_bid_result_operation(collection_run_id: int) -> dict[str, object]:
    return execute_remote_call(
        action=lambda: fail_collection_operation(
            _operation_url(collection_run_id, "failure"),
            collection_run_id,
            BID_RESULT_OPERATION,
            GENERIC_FAILURE_CODE,
            GENERIC_FAILURE_MESSAGE,
            timeout_seconds=_backend_timeout(),
            auth_token=_auth_token(),
        ),
        logger=LOGGER,
        success_event_code=PipelineEventCode.COLLECTION_OPERATION_FAILED,
        success_message="bid_result_operation_failed",
        context=PipelineLogContext(
            operation=BID_RESULT_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
        ),
        success_context_builder=lambda result: PipelineLogContext(
            status=str(result["operationStatus"])
        ),
    )
