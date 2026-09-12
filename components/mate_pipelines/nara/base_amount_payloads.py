"""Build business-typed base-amount source payloads for Mate Backend."""

from dataclasses import dataclass
from math import ceil
from types import MappingProxyType
from typing import Final

import pendulum

from mate_pipelines.nara.client import (
    InqryDiv,
    fetch_bid_price_calculation_a_bid_notice,
    fetch_base_amount_bid_notice,
    fetch_base_amount_window_page,
    is_nara_no_data_response,
)
from mate_pipelines.nara.keys import build_request_key


BASE_AMOUNT_COLLECTION_OPERATION = "BASE_AMOUNT"
BASE_AMOUNT_SOURCE_OPERATION = "BASE_AMOUNT"
A_VALUE_SOURCE_OPERATION = "A_VALUE"
CONSTRUCTION_BASE_AMOUNT_NARA_OPERATION = (
    "getBidPblancListInfoCnstwkBsisAmount"
)
GOODS_BASE_AMOUNT_NARA_OPERATION = "getBidPblancListInfoThngBsisAmount"
SERVICE_BASE_AMOUNT_NARA_OPERATION = "getBidPblancListInfoServcBsisAmount"
DEFAULT_BID_PRICE_CALCULATION_A_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListBidPrceCalclAInfo"
)
BASE_AMOUNT_SOURCE_PAYLOAD_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notice-base-amounts/source-payloads"
)
DEFAULT_CONSTRUCTION_BASE_AMOUNT_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoCnstwkBsisAmount"
)
DEFAULT_GOODS_BASE_AMOUNT_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoThngBsisAmount"
)
DEFAULT_SERVICE_BASE_AMOUNT_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoServcBsisAmount"
)
DEFAULT_BASE_AMOUNT_NUM_OF_ROWS = 999
WINDOW_REQUEST_SCOPE = "WINDOW"
BID_NOTICE_REQUEST_SCOPE = "BID_NOTICE"
KST = "Asia/Seoul"


class BaseAmountPayloadError(RuntimeError):
    """Raised when a source response or page plan breaks the WINDOW contract."""


class BaseAmountTotalCountError(BaseAmountPayloadError):
    """Raised when totalCount cannot safely drive pagination."""


@dataclass(frozen=True, slots=True)
class BaseAmountSourceConfig:
    """업무별 공식 operation과 runtime URL 설정을 묶는다."""

    business_type: str
    nara_operation: str
    url_env_name: str
    default_url: str


BASE_AMOUNT_SOURCE_CONFIGS: Final = (
    BaseAmountSourceConfig(
        business_type="CONSTRUCTION",
        nara_operation=CONSTRUCTION_BASE_AMOUNT_NARA_OPERATION,
        url_env_name="NARA_CONSTRUCTION_BASE_AMOUNT_URL",
        default_url=DEFAULT_CONSTRUCTION_BASE_AMOUNT_URL,
    ),
    BaseAmountSourceConfig(
        business_type="GOODS",
        nara_operation=GOODS_BASE_AMOUNT_NARA_OPERATION,
        url_env_name="NARA_GOODS_BASE_AMOUNT_URL",
        default_url=DEFAULT_GOODS_BASE_AMOUNT_URL,
    ),
    BaseAmountSourceConfig(
        business_type="SERVICE",
        nara_operation=SERVICE_BASE_AMOUNT_NARA_OPERATION,
        url_env_name="NARA_SERVICE_BASE_AMOUNT_URL",
        default_url=DEFAULT_SERVICE_BASE_AMOUNT_URL,
    ),
)
_BASE_AMOUNT_SOURCE_BY_BUSINESS_TYPE: Final = MappingProxyType(
    {config.business_type: config for config in BASE_AMOUNT_SOURCE_CONFIGS}
)


def get_base_amount_source_config(business_type: object) -> BaseAmountSourceConfig:
    """Backend와 DAG에서 받은 업무 유형을 엄격히 검증해 source 전략을 반환한다."""

    if not isinstance(business_type, str):
        raise BaseAmountPayloadError(
            "Base-amount businessType must be CONSTRUCTION, GOODS, or SERVICE"
        )
    try:
        return _BASE_AMOUNT_SOURCE_BY_BUSINESS_TYPE[business_type]
    except KeyError:
        raise BaseAmountPayloadError(
            "Base-amount businessType must be CONSTRUCTION, GOODS, or SERVICE"
        ) from None


def validate_base_amount_target_type(
    business_type: object,
    target_type: object,
) -> tuple[BaseAmountSourceConfig, str]:
    """업무 유형과 BASE_AMOUNT/A_VALUE 조합을 외부 호출 전에 검증한다."""

    config = get_base_amount_source_config(business_type)
    if target_type == BASE_AMOUNT_SOURCE_OPERATION:
        return config, BASE_AMOUNT_SOURCE_OPERATION
    if (
        target_type == A_VALUE_SOURCE_OPERATION
        and config.business_type == "CONSTRUCTION"
    ):
        return config, A_VALUE_SOURCE_OPERATION
    raise BaseAmountPayloadError(
        "Base-amount targetType must be BASE_AMOUNT for every business or "
        "A_VALUE for CONSTRUCTION"
    )


def build_base_amount_window_request_metadata(
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = InqryDiv.REGISTERED_AT,
    response_type: str = "json",
) -> dict[str, object]:
    """Build public request metadata without the Nara service key."""

    return {
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def build_base_amount_bid_notice_request_metadata(
    bid_ntce_no: str,
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = InqryDiv.BID_NOTICE_NO,
    response_type: str = "json",
) -> dict[str, object]:
    """Build safe single-notice request metadata without the service key."""

    return {
        "inqryDiv": inqry_div.value,
        "bidNtceNo": bid_ntce_no,
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def _get_base_amount_response_body(
    payload: dict[str, object],
) -> dict[str, object]:
    response = payload.get("response")
    if not isinstance(response, dict):
        raise BaseAmountPayloadError(
            "Nara base-amount payload does not contain response object"
        )

    body = response.get("body")
    if not isinstance(body, dict):
        raise BaseAmountPayloadError(
            "Nara base-amount payload does not contain body object"
        )

    return body


def get_base_amount_total_count(payload: dict[str, object]) -> int:
    """Return a validated totalCount, treating official no-data as zero."""

    if is_nara_no_data_response(payload):
        return 0

    total_count = _get_base_amount_response_body(payload).get("totalCount")
    if (
        not isinstance(total_count, int)
        or isinstance(total_count, bool)
        or total_count < 0
    ):
        raise BaseAmountTotalCountError(
            "Nara base-amount totalCount must be a non-negative integer"
        )

    return total_count


def _required_int(
    payload: dict[str, object],
    field_name: str,
    *,
    minimum: int,
) -> int:
    value = payload.get(field_name)
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        raise BaseAmountPayloadError(
            f"{field_name} must be an integer greater than or equal to {minimum}"
        )

    return value


def build_remaining_base_amount_window_page_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    """작은 첫 페이지 제어값으로 같은 업무의 page 2+ plan을 만든다."""

    query_window = collection_plan.get("queryWindow")
    if not isinstance(query_window, dict):
        raise BaseAmountPayloadError(
            "Base-amount collection plan does not contain queryWindow object"
        )

    num_of_rows = _required_int(collection_plan, "numOfRows", minimum=1)
    collection_page_no = _required_int(collection_plan, "pageNo", minimum=1)
    first_page_no = _required_int(first_page_result, "pageNo", minimum=1)
    total_count = _required_int(first_page_result, "totalCount", minimum=0)
    if first_page_no != collection_page_no:
        raise BaseAmountPayloadError(
            "Base-amount first page result does not match collection plan pageNo"
        )

    _required_int(collection_plan, "collectionRunId", minimum=1)
    collection_operation = collection_plan.get("collectionOperation")
    if collection_operation != BASE_AMOUNT_COLLECTION_OPERATION:
        raise BaseAmountPayloadError(
            "Base-amount collection plan has invalid collectionOperation"
        )
    business_type = get_base_amount_source_config(
        collection_plan.get("businessType")
    ).business_type

    page_count = ceil(total_count / num_of_rows) if total_count > 0 else 0
    return [
        {
            "queryWindow": query_window,
            "pageNo": page_no,
            "numOfRows": num_of_rows,
            "collectionRunId": collection_plan["collectionRunId"],
            "collectionOperation": collection_operation,
            "businessType": business_type,
        }
        for page_no in range(first_page_no + 1, page_count + 1)
    ]


def collect_base_amount_window_source_payload(
    nara_base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
    collection_run_id: int,
    business_type: str,
    collection_operation: str = BASE_AMOUNT_COLLECTION_OPERATION,
) -> dict[str, object]:
    """업무별 WINDOW 원문 1페이지를 명시적 업무 유형 envelope로 감싼다."""

    config, source_operation = validate_base_amount_target_type(
        business_type,
        BASE_AMOUNT_SOURCE_OPERATION,
    )
    payload = fetch_base_amount_window_page(
        base_url=nara_base_url,
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=InqryDiv.REGISTERED_AT,
        timeout_seconds=timeout_seconds,
    )
    request_key = build_request_key(
        operation=config.nara_operation,
        inqry_div=InqryDiv.REGISTERED_AT.value,
        inqry_bgn_dt=query_window["inqryBgnDt"],
        inqry_end_dt=query_window["inqryEndDt"],
        page_no=page_no,
        num_of_rows=num_of_rows,
    )

    return {
        "requestKey": request_key,
        "collectionRunId": collection_run_id,
        "collectionOperation": collection_operation,
        "sourceOperation": source_operation,
        "businessType": config.business_type,
        "requestScope": WINDOW_REQUEST_SCOPE,
        "pageNo": page_no,
        "requestParams": build_base_amount_window_request_metadata(
            query_window=query_window,
            page_no=page_no,
            num_of_rows=num_of_rows,
        ),
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
        "payload": payload,
    }


def collect_manual_base_amount_source_payload(
    *,
    base_amount_url: str,
    bid_price_calculation_a_url: str,
    service_key: str,
    bid_ntce_no: str,
    bid_ntce_ord: str,
    business_type: str,
    target_type: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
    request_key: str,
    collection_run_id: int,
    bid_notice_id: int,
    manual_request_id: int,
    manual_processing_token: str,
) -> dict[str, object]:
    """검증된 수동 target의 원문을 Backend fencing 정보와 함께 감싼다."""

    config, source_operation = validate_base_amount_target_type(
        business_type,
        target_type,
    )
    if source_operation == BASE_AMOUNT_SOURCE_OPERATION:
        payload = fetch_base_amount_bid_notice(
            base_url=base_amount_url,
            service_key=service_key,
            bid_ntce_no=bid_ntce_no,
            page_no=page_no,
            num_of_rows=num_of_rows,
            timeout_seconds=timeout_seconds,
        )
    else:
        payload = fetch_bid_price_calculation_a_bid_notice(
            base_url=bid_price_calculation_a_url,
            service_key=service_key,
            bid_ntce_no=bid_ntce_no,
            page_no=page_no,
            num_of_rows=num_of_rows,
            timeout_seconds=timeout_seconds,
        )
    return {
        "requestKey": request_key,
        "collectionRunId": collection_run_id,
        "collectionOperation": BASE_AMOUNT_COLLECTION_OPERATION,
        "sourceOperation": source_operation,
        "businessType": config.business_type,
        "requestScope": BID_NOTICE_REQUEST_SCOPE,
        "targetBidNoticeId": bid_notice_id,
        "requestedBidNtceNo": bid_ntce_no,
        "requestedBidNtceOrd": bid_ntce_ord,
        "manualCollectionRequestId": manual_request_id,
        "manualProcessingToken": manual_processing_token,
        "requestParams": build_base_amount_bid_notice_request_metadata(
            bid_ntce_no=bid_ntce_no,
            page_no=page_no,
            num_of_rows=num_of_rows,
        ),
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
        "payload": payload,
    }


def collect_automatic_base_amount_source_payload(
    *,
    base_amount_url: str,
    bid_price_calculation_a_url: str,
    service_key: str,
    bid_ntce_no: str,
    bid_ntce_ord: str,
    business_type: str,
    target_type: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
    request_key: str,
    collection_run_id: int,
    bid_notice_id: int,
    next_check_at: str | None,
) -> dict[str, object]:
    """검산된 snapshot target의 원문을 만든다. 자동 재확인은 예약 시각, owner-fenced INITIAL은 명시 None을 보존한다."""

    config, source_operation = validate_base_amount_target_type(
        business_type,
        target_type,
    )
    if source_operation == BASE_AMOUNT_SOURCE_OPERATION:
        payload = fetch_base_amount_bid_notice(
            base_url=base_amount_url,
            service_key=service_key,
            bid_ntce_no=bid_ntce_no,
            page_no=page_no,
            num_of_rows=num_of_rows,
            timeout_seconds=timeout_seconds,
        )
    else:
        payload = fetch_bid_price_calculation_a_bid_notice(
            base_url=bid_price_calculation_a_url,
            service_key=service_key,
            bid_ntce_no=bid_ntce_no,
            page_no=page_no,
            num_of_rows=num_of_rows,
            timeout_seconds=timeout_seconds,
        )
    return {
        "requestKey": request_key,
        "collectionRunId": collection_run_id,
        "collectionOperation": BASE_AMOUNT_COLLECTION_OPERATION,
        "sourceOperation": source_operation,
        "businessType": config.business_type,
        "requestScope": BID_NOTICE_REQUEST_SCOPE,
        "targetBidNoticeId": bid_notice_id,
        "requestedBidNtceNo": bid_ntce_no,
        "requestedBidNtceOrd": bid_ntce_ord,
        "nextCheckAt": next_check_at,
        "requestParams": build_base_amount_bid_notice_request_metadata(
            bid_ntce_no=bid_ntce_no,
            page_no=page_no,
            num_of_rows=num_of_rows,
        ),
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
        "payload": payload,
    }
