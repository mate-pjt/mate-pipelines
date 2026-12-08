"""Runtime logic shared by automatic and manual purchase-item Airflow tasks."""

import logging
from math import ceil

import pendulum
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.backend.purchase_item_client import (
    post_purchase_item_source_payload,
    report_purchase_item_collection_failure,
)
from mate_pipelines.nara.client import count_nara_response_items
from mate_pipelines.nara.purchase_item_payloads import (
    PURCHASE_ITEM_COLLECTION_FAILURE_ENDPOINT_PATH,
    PURCHASE_ITEM_COLLECTION_OPERATION,
    PURCHASE_ITEM_SOURCE_PAYLOAD_ENDPOINT_PATH,
    PurchaseItemPayloadError,
    build_purchase_item_direct_source_payload,
    collect_purchase_item_window_source_payload,
    fetch_purchase_item_direct_payload_json,
    get_purchase_item_source_config,
    get_purchase_item_total_count,
)
from mate_pipelines.pipeline_logging import PipelineEventCode, PipelineLogContext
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

DEFAULT_TIMEOUT_SECONDS = 10
KST = "Asia/Seoul"
UNRESOLVED_TARGET_BATCH_SIZE = 25


def _backend_url(path: str) -> str:
    return join_url(get_required_env("MATE_BACKEND_BASE_URL"), path)


def _backend_status_context(response: dict[str, object]) -> PipelineLogContext:
    status = response.get(
        "status",
        response.get("operationStatus", response.get("runStatus")),
    )
    return PipelineLogContext(status=status if isinstance(status, str) else None)


def _source_context(
    payload: dict[str, object],
    *,
    remote_system: str,
) -> PipelineLogContext:
    params = payload.get("requestParams")
    if not isinstance(params, dict):
        params = {}
    source_operation = str(payload["operation"])
    config = next(
        config
        for config in (
            get_purchase_item_source_config("GOODS"),
            get_purchase_item_source_config("SERVICE"),
        )
        if config.source_operation == source_operation
    )
    query_type = {
        "1": "REGISTERED_AT",
        "2": "BID_NOTICE_NO",
    }.get(str(params.get("inqryDiv")))
    return PipelineLogContext(
        operation=PURCHASE_ITEM_COLLECTION_OPERATION,
        remote_system=remote_system,
        collection_run_id=int(payload["collectionRunId"]),
        request_key=str(payload["requestKey"]),
        target_id=(
            int(payload["collectionTargetId"])
            if "collectionTargetId" in payload
            else None
        ),
        business_type=config.business_type,
        query_type=query_type,
        page_no=int(params["pageNo"]),
        manual_request_id=(
            int(payload["manualCollectionRequestId"])
            if "manualCollectionRequestId" in payload
            else None
        ),
    )


def _post_source_payload(
    payload: dict[str, object],
    *,
    logger: logging.Logger,
) -> None:
    execute_remote_call(
        action=lambda: post_purchase_item_source_payload(
            endpoint_url=_backend_url(PURCHASE_ITEM_SOURCE_PAYLOAD_ENDPOINT_PATH),
            request_payload=payload,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=logger,
        success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
        success_message="purchase_item_source_payload_accepted",
        context=_source_context(payload, remote_system="MATE_BACKEND"),
        success_context_builder=_backend_status_context,
    )


def sync_purchase_item_window_page(
    collection_plan: dict[str, object],
    *,
    logger: logging.Logger,
) -> dict[str, object]:
    query_window = collection_plan.get("queryWindow")
    if not isinstance(query_window, dict):
        raise AirflowFailException("purchase-item queryWindow is missing")
    config = get_purchase_item_source_config(str(collection_plan["businessType"]))
    source_payload = execute_remote_call(
        action=lambda: collect_purchase_item_window_source_payload(
            config=config,
            nara_base_url=get_env(config.url_env_name, config.default_url),
            service_key=get_required_env("NARA_SERVICE_KEY"),
            query_window=query_window,
            collection_mode=str(query_window["collectionMode"]),
            page_no=int(collection_plan["pageNo"]),
            num_of_rows=int(collection_plan["numOfRows"]),
            timeout_seconds=get_env_int(
                "NARA_PURCHASE_ITEM_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            collection_run_id=int(collection_plan["collectionRunId"]),
        ),
        logger=logger,
        success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
        success_message="purchase_item_window_page_collected",
        context=PipelineLogContext(
            operation=PURCHASE_ITEM_COLLECTION_OPERATION,
            remote_system="NARA",
            collection_run_id=int(collection_plan["collectionRunId"]),
            business_type=config.business_type,
            query_type="WINDOW",
            page_no=int(collection_plan["pageNo"]),
        ),
        success_context_builder=lambda payload: PipelineLogContext(
            request_key=str(payload["requestKey"]),
            item_count=count_nara_response_items(payload["payloadJson"]),
        ),
    )
    payload_json = source_payload.get("payloadJson")
    if not isinstance(payload_json, dict):
        raise AirflowFailException(
            "Nara purchase-item response does not contain payloadJson object"
        )
    _post_source_payload(source_payload, logger=logger)
    try:
        total_count = get_purchase_item_total_count(payload_json)
    except PurchaseItemPayloadError as error:
        raise AirflowFailException(
            "Nara purchase-item response contract is invalid"
        ) from error
    return {
        "pageNo": int(collection_plan["pageNo"]),
        "totalCount": total_count,
    }


def _report_direct_failure(
    target: dict[str, object],
    collection_run_id: int,
    failure: FinalRemoteCallFailure,
    *,
    logger: logging.Logger,
    manual_collection_request_id: int | None = None,
    manual_processing_token: str | None = None,
) -> None:
    execute_remote_call(
        action=lambda: report_purchase_item_collection_failure(
            endpoint_url=_backend_url(PURCHASE_ITEM_COLLECTION_FAILURE_ENDPOINT_PATH),
            collection_run_id=collection_run_id,
            collection_target_id=int(target["targetId"]),
            direct_request_key=str(target["directRequestKey"]),
            error_code=f"NARA_{failure.error_type.value}",
            error_message=(
                "Nara purchase-item collection failed after Airflow retries; "
                f"errorType={failure.error_type.value}"
            ),
            failed_at=pendulum.now(KST).to_iso8601_string(),
            manual_collection_request_id=manual_collection_request_id,
            manual_processing_token=manual_processing_token,
            timeout_seconds=get_env_int(
                "MATE_BACKEND_HTTP_TIMEOUT_SECONDS",
                DEFAULT_TIMEOUT_SECONDS,
            ),
            auth_token=get_optional_env("MATE_BACKEND_INGESTION_TOKEN"),
        ),
        logger=logger,
        success_event_code=PipelineEventCode.PURCHASE_ITEM_TARGET_FAILED,
        success_message="purchase_item_target_failure_reported",
        context=PipelineLogContext(
            operation=PURCHASE_ITEM_COLLECTION_OPERATION,
            remote_system="MATE_BACKEND",
            collection_run_id=collection_run_id,
            request_key=str(target["directRequestKey"]),
            target_id=int(target["targetId"]),
            business_type=str(target["businessType"]),
            error_type=failure.error_type,
            manual_request_id=manual_collection_request_id,
        ),
        success_context_builder=_backend_status_context,
    )


def sync_unresolved_purchase_item_target(
    target: dict[str, object],
    collection_context: dict[str, object],
    *,
    logger: logging.Logger,
    manual_collection_request_id: int | None = None,
    manual_processing_token: str | None = None,
) -> None:
    query_window = collection_context.get("queryWindow")
    collection_mode = collection_context.get("collectionMode")
    if not isinstance(collection_mode, str):
        if not isinstance(query_window, dict):
            raise AirflowFailException("purchase-item collectionMode is missing")
        collection_mode = str(query_window["collectionMode"])
    collection_run_id = int(collection_context["collectionRunId"])
    num_of_rows = int(collection_context["purchaseItemNumOfRows"])
    config = get_purchase_item_source_config(str(target["businessType"]))

    def fetch_direct_page(page_no: int):
        return execute_remote_call_with_final_failure_outcome(
            action=lambda: fetch_purchase_item_direct_payload_json(
                target=target,
                nara_base_url=get_env(config.url_env_name, config.default_url),
                service_key=get_required_env("NARA_SERVICE_KEY"),
                page_no=page_no,
                num_of_rows=num_of_rows,
                timeout_seconds=get_env_int(
                    "NARA_PURCHASE_ITEM_TIMEOUT_SECONDS",
                    DEFAULT_TIMEOUT_SECONDS,
                ),
            ),
            logger=logger,
            success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
            success_message="purchase_item_direct_page_collected",
            context=PipelineLogContext(
                operation=PURCHASE_ITEM_COLLECTION_OPERATION,
                remote_system="NARA",
                collection_run_id=collection_run_id,
                request_key=str(target["directRequestKey"]),
                target_id=int(target["targetId"]),
                business_type=config.business_type,
                query_type="BID_NOTICE_NO",
                page_no=page_no,
            ),
            success_context_builder=lambda payload: PipelineLogContext(
                item_count=count_nara_response_items(payload)
            ),
        )

    first_payload = fetch_direct_page(1)
    if isinstance(first_payload, FinalRemoteCallFailure):
        _report_direct_failure(
            target,
            collection_run_id,
            first_payload,
            logger=logger,
            manual_collection_request_id=manual_collection_request_id,
            manual_processing_token=manual_processing_token,
        )
        return
    try:
        total_count = get_purchase_item_total_count(first_payload)
    except PurchaseItemPayloadError as error:
        raise AirflowFailException(
            "Nara purchase-item direct response contract is invalid"
        ) from error
    target_page_count = max(1, ceil(total_count / num_of_rows))

    for page_no in range(1, target_page_count + 1):
        payload_json = first_payload if page_no == 1 else fetch_direct_page(page_no)
        if isinstance(payload_json, FinalRemoteCallFailure):
            _report_direct_failure(
                target,
                collection_run_id,
                payload_json,
                logger=logger,
                manual_collection_request_id=manual_collection_request_id,
                manual_processing_token=manual_processing_token,
            )
            return
        source_payload = build_purchase_item_direct_source_payload(
            target=target,
            payload_json=payload_json,
            collection_mode=collection_mode,
            collection_run_id=collection_run_id,
            page_no=page_no,
            target_page_count=target_page_count,
            num_of_rows=num_of_rows,
            manual_collection_request_id=manual_collection_request_id,
            manual_processing_token=manual_processing_token,
        )
        _post_source_payload(source_payload, logger=logger)


def batch_unresolved_purchase_item_targets(
    targets: list[dict[str, object]],
    batch_size: int = UNRESOLVED_TARGET_BATCH_SIZE,
) -> list[list[dict[str, object]]]:
    """미해결 대상을 작업 하나가 이어서 처리할 묶음으로 나눈다.

    대상마다 Airflow 작업을 따로 띄우면 실제 호출(약 1.4초)보다 작업 준비(약 7초)가
    길어서, 과거 하루 창 수집이 nara_api pool을 몇 시간씩 차지한다. 받은 순서를
    그대로 자르므로 같은 대상 목록이면 언제나 같은 묶음이 나온다.
    """
    if batch_size < 1:
        raise ValueError("purchase-item unresolved batch size must be positive")
    return [
        list(targets[start : start + batch_size])
        for start in range(0, len(targets), batch_size)
    ]


def keep_still_unresolved_targets(
    targets: list[dict[str, object]],
    unresolved_targets: list[dict[str, object]],
) -> list[dict[str, object]]:
    """재시도 전에 이미 해결된 대상을 묶음에서 뺀다.

    묶음을 다시 실행하면 앞선 시도에서 원문을 보낸 공고도 다시 조회한다. 그 공고의
    마지막 시도 조회가 실패하면 데이터가 들어간 공고를 외부 실패로 보고하게 되므로,
    Backend가 아직 미해결로 보는 대상만 남긴다. 재시도 간격(1분 이상) 동안 보낸 원문은
    대부분 처리되어 미해결 목록에서 빠진다.
    """
    unresolved_ids = {int(target["targetId"]) for target in unresolved_targets}
    return [target for target in targets if int(target["targetId"]) in unresolved_ids]


def sync_unresolved_purchase_item_target_batch(
    targets: list[dict[str, object]],
    collection_context: dict[str, object],
    *,
    logger: logging.Logger,
) -> None:
    """묶음 안의 미해결 대상을 순서대로 단건 조회해 Backend로 보낸다.

    재시도할 수 있는 오류는 그대로 올려 Airflow가 묶음 전체를 다시 실행한다. 이미
    보낸 원문은 Backend가 같은 requestKey의 중복 요청으로 받아 주므로 다시 보내도
    안전하다. 마지막 시도의 원격 실패는 대상별로 Backend에 보고하고 다음 대상으로
    넘어가므로, 한 공고의 실패가 묶음의 나머지 공고를 막지 않는다.
    """
    for target in targets:
        sync_unresolved_purchase_item_target(
            target,
            collection_context,
            logger=logger,
        )
