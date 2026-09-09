"""Nara purchase-item source payloads for GOODS and SERVICE bid notices."""

from dataclasses import dataclass
from math import ceil

import pendulum

from mate_pipelines.nara.client import (
    InqryDiv,
    fetch_purchase_item_bid_notice_page,
    fetch_purchase_item_window_page,
    is_nara_no_data_response,
)
from mate_pipelines.nara.keys import SOURCE, build_request_key


PURCHASE_ITEM_COLLECTION_OPERATION = "PURCHASE_ITEM"
PURCHASE_ITEM_SOURCE_PAYLOAD_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notice-purchase-items/source-payloads"
)
PURCHASE_ITEM_COLLECTION_FAILURE_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notice-purchase-items/collection-failures"
)
GOODS_PURCHASE_ITEM_OPERATION = "getBidPblancListInfoThngPurchsObjPrdct"
SERVICE_PURCHASE_ITEM_OPERATION = "getBidPblancListInfoServcPurchsObjPrdct"
DEFAULT_GOODS_PURCHASE_ITEM_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoThngPurchsObjPrdct"
)
DEFAULT_SERVICE_PURCHASE_ITEM_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoServcPurchsObjPrdct"
)
DEFAULT_PURCHASE_ITEM_NUM_OF_ROWS = 999
KST = "Asia/Seoul"
class PurchaseItemPayloadError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class PurchaseItemSourceConfig:
    business_type: str
    source_operation: str
    url_env_name: str
    default_url: str
    task_group_id: str


PURCHASE_ITEM_SOURCE_CONFIGS = (
    PurchaseItemSourceConfig(
        business_type="GOODS",
        source_operation=GOODS_PURCHASE_ITEM_OPERATION,
        url_env_name="NARA_GOODS_PURCHASE_ITEM_URL",
        default_url=DEFAULT_GOODS_PURCHASE_ITEM_URL,
        task_group_id="collect_goods_purchase_items",
    ),
    PurchaseItemSourceConfig(
        business_type="SERVICE",
        source_operation=SERVICE_PURCHASE_ITEM_OPERATION,
        url_env_name="NARA_SERVICE_PURCHASE_ITEM_URL",
        default_url=DEFAULT_SERVICE_PURCHASE_ITEM_URL,
        task_group_id="collect_service_purchase_items",
    ),
)


def get_purchase_item_source_config(business_type: str) -> PurchaseItemSourceConfig:
    normalized = business_type.strip().upper()
    for config in PURCHASE_ITEM_SOURCE_CONFIGS:
        if config.business_type == normalized:
            return config
    raise PurchaseItemPayloadError("purchase-item businessType must be GOODS or SERVICE")


def _required_int(
    payload: dict[str, object], field_name: str, *, minimum: int
) -> int:
    value = payload.get(field_name)
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise PurchaseItemPayloadError(
            f"{field_name} must be an integer greater than or equal to {minimum}"
        )
    return value


def get_purchase_item_total_count(payload_json: dict[str, object]) -> int:
    if is_nara_no_data_response(payload_json):
        return 0
    response = payload_json.get("response")
    if not isinstance(response, dict) or not isinstance(response.get("body"), dict):
        raise PurchaseItemPayloadError("Nara purchase-item response body is missing")
    total_count = response["body"].get("totalCount")
    if isinstance(total_count, bool) or not isinstance(total_count, int) or total_count < 0:
        raise PurchaseItemPayloadError(
            "Nara purchase-item totalCount must be a non-negative integer"
        )
    return total_count


def build_remaining_purchase_item_window_page_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    query_window = collection_plan.get("queryWindow")
    if not isinstance(query_window, dict):
        raise PurchaseItemPayloadError("purchase-item queryWindow is missing")
    page_no = _required_int(collection_plan, "pageNo", minimum=1)
    first_page_no = _required_int(first_page_result, "pageNo", minimum=1)
    if page_no != first_page_no:
        raise PurchaseItemPayloadError("purchase-item first page does not match plan")
    num_of_rows = _required_int(collection_plan, "numOfRows", minimum=1)
    total_count = _required_int(first_page_result, "totalCount", minimum=0)
    _required_int(collection_plan, "collectionRunId", minimum=1)
    page_count = ceil(total_count / num_of_rows) if total_count else 0
    return [
        {**collection_plan, "pageNo": remaining_page_no}
        for remaining_page_no in range(first_page_no + 1, page_count + 1)
    ]


def _base_envelope(
    *,
    config: PurchaseItemSourceConfig,
    collection_mode: str,
    request_key: str,
    request_params: dict[str, object],
    payload_json: dict[str, object],
    collection_run_id: int,
) -> dict[str, object]:
    return {
        "source": SOURCE,
        "operation": config.source_operation,
        "collectionMode": collection_mode,
        "requestKey": request_key,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
        "collectionRunId": collection_run_id,
        "collectionOperation": PURCHASE_ITEM_COLLECTION_OPERATION,
    }


def collect_purchase_item_window_source_payload(
    *,
    config: PurchaseItemSourceConfig,
    nara_base_url: str,
    service_key: str,
    query_window: dict[str, str],
    collection_mode: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
    collection_run_id: int,
) -> dict[str, object]:
    payload_json = fetch_purchase_item_window_page(
        base_url=nara_base_url,
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        timeout_seconds=timeout_seconds,
    )
    request_key = build_request_key(
        operation=config.source_operation,
        inqry_div=InqryDiv.REGISTERED_AT.value,
        inqry_bgn_dt=query_window["inqryBgnDt"],
        inqry_end_dt=query_window["inqryEndDt"],
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    request_params = {
        "inqryDiv": InqryDiv.REGISTERED_AT.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": "json",
    }
    return _base_envelope(
        config=config,
        collection_mode=collection_mode,
        request_key=request_key,
        request_params=request_params,
        payload_json=payload_json,
        collection_run_id=collection_run_id,
    )


def fetch_purchase_item_direct_payload_json(
    *,
    target: dict[str, object],
    nara_base_url: str,
    service_key: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
) -> dict[str, object]:
    get_purchase_item_source_config(str(target["businessType"]))
    return fetch_purchase_item_bid_notice_page(
        base_url=nara_base_url,
        service_key=service_key,
        bid_ntce_no=str(target["bidNtceNo"]),
        bid_ntce_ord=str(target["bidNtceOrd"]),
        page_no=page_no,
        num_of_rows=num_of_rows,
        timeout_seconds=timeout_seconds,
    )


def build_purchase_item_direct_source_payload(
    *,
    target: dict[str, object],
    payload_json: dict[str, object],
    collection_mode: str,
    collection_run_id: int,
    page_no: int,
    target_page_count: int,
    num_of_rows: int,
    manual_collection_request_id: int | None = None,
    manual_processing_token: str | None = None,
) -> dict[str, object]:
    config = get_purchase_item_source_config(str(target["businessType"]))
    direct_request_key = str(target["directRequestKey"])
    request_params = {
        "inqryDiv": InqryDiv.BID_NOTICE_NO.value,
        "bidNtceNo": str(target["bidNtceNo"]),
        "bidNtceOrd": str(target["bidNtceOrd"]),
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": "json",
    }
    envelope = _base_envelope(
        config=config,
        collection_mode=collection_mode,
        request_key=f"{direct_request_key}:page={page_no}",
        request_params=request_params,
        payload_json=payload_json,
        collection_run_id=collection_run_id,
    )
    envelope["collectionTargetId"] = int(target["targetId"])
    envelope["targetPageCount"] = target_page_count
    if manual_collection_request_id is not None:
        envelope["manualCollectionRequestId"] = manual_collection_request_id
    if manual_processing_token is not None:
        envelope["manualProcessingToken"] = manual_processing_token
    return envelope
