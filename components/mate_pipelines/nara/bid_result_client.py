"""나라장터 낙찰정보서비스 원문 페이지 호출 계층."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

from mate_pipelines.nara.bid_notice_sources import BidNoticeBusinessType
from mate_pipelines.nara.bid_result_sources import (
    MAX_BID_RESULT_NUM_OF_ROWS,
    BidResultRequestKind,
    BidResultSourceConfig,
    BidResultSourcePurpose,
    get_bid_result_source_config,
    validate_bid_result_service_base_url,
)
from mate_pipelines.nara.client import fetch_nara_json
from mate_pipelines.runtime_config import join_url

WINDOW_DATETIME_PATTERN = re.compile(r"[0-9]{12}")


@dataclass(frozen=True, slots=True)
class BidResultFetchedPage:
    source_operation: str
    business_type: BidNoticeBusinessType
    request_params: Mapping[str, object]
    payload_json: dict[str, object]


def fetch_bid_result_window_page(
    *,
    service_base_url: str,
    service_key: str,
    business_type: BidNoticeBusinessType | str,
    query_window: Mapping[str, str],
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
) -> BidResultFetchedPage:
    """개찰 요약의 입력일시 Window 원문 한 페이지를 조회한다."""

    config = get_bid_result_source_config(
        BidResultSourcePurpose.OPENING_SUMMARY,
        business_type,
    )
    _require_request_kind(config, BidResultRequestKind.WINDOW)
    start, end = _validate_query_window(query_window)
    safe_params = {
        "inqryDiv": "1",
        "inqryBgnDt": start,
        "inqryEndDt": end,
        "pageNo": _positive_page_no(page_no),
        "numOfRows": _valid_num_of_rows(num_of_rows),
        "type": "json",
    }
    return _fetch_page(
        config=config,
        business_type=business_type,
        service_base_url=service_base_url,
        service_key=service_key,
        safe_params=safe_params,
        timeout_seconds=timeout_seconds,
    )


def fetch_bid_result_notice_page(
    *,
    purpose: BidResultSourcePurpose | str,
    service_base_url: str,
    service_key: str,
    business_type: BidNoticeBusinessType | str,
    bid_ntce_no: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
) -> BidResultFetchedPage:
    """공고번호로 개찰 요약·최종낙찰·복수예비가격 원문을 조회한다."""

    config = get_bid_result_source_config(purpose, business_type)
    _require_request_kind(config, BidResultRequestKind.BID_NOTICE)
    inqry_div = "2" if config.purpose == BidResultSourcePurpose.RESERVE_PRICE else "4"
    safe_params = {
        "inqryDiv": inqry_div,
        "bidNtceNo": _non_empty_string(bid_ntce_no, "bid_ntce_no"),
        "pageNo": _positive_page_no(page_no),
        "numOfRows": _valid_num_of_rows(num_of_rows),
        "type": "json",
    }
    return _fetch_page(
        config=config,
        business_type=business_type,
        service_base_url=service_base_url,
        service_key=service_key,
        safe_params=safe_params,
        timeout_seconds=timeout_seconds,
    )


def fetch_bid_result_execution_page(
    *,
    purpose: BidResultSourcePurpose | str,
    service_base_url: str,
    service_key: str,
    business_type: BidNoticeBusinessType | str,
    bid_ntce_no: str,
    bid_ntce_ord: str,
    bid_clsfc_no: str,
    request_rbid_no: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
) -> BidResultFetchedPage:
    """특정 결과 실행의 참여업체·유찰·재입찰 원문을 조회한다.

    재입찰 API는 기존 실행 번호를 요청해 다음 재입찰번호를 응답할 수 있다. 따라서
    ``request_rbid_no``는 요청 문맥으로만 보존하고 응답 원문의 번호와 비교하지 않는다.
    """

    config = get_bid_result_source_config(purpose, business_type)
    _require_request_kind(config, BidResultRequestKind.RESULT_EXECUTION)
    safe_params = {
        "bidNtceNo": _non_empty_string(bid_ntce_no, "bid_ntce_no"),
        "bidNtceOrd": _non_empty_string(bid_ntce_ord, "bid_ntce_ord"),
        "bidClsfcNo": _non_empty_string(bid_clsfc_no, "bid_clsfc_no"),
        "rbidNo": _non_empty_string(request_rbid_no, "request_rbid_no"),
        "pageNo": _positive_page_no(page_no),
        "numOfRows": _valid_num_of_rows(num_of_rows),
        "type": "json",
    }
    return _fetch_page(
        config=config,
        business_type=business_type,
        service_base_url=service_base_url,
        service_key=service_key,
        safe_params=safe_params,
        timeout_seconds=timeout_seconds,
    )


def _fetch_page(
    *,
    config: BidResultSourceConfig,
    business_type: BidNoticeBusinessType | str,
    service_base_url: str,
    service_key: str,
    safe_params: dict[str, object],
    timeout_seconds: int,
) -> BidResultFetchedPage:
    normalized_business_type = BidNoticeBusinessType(business_type)
    normalized_service_key = _non_empty_string(service_key, "service_key")
    normalized_timeout = _positive_int(timeout_seconds, "timeout_seconds")
    validate_bid_result_service_base_url(service_base_url)
    request_params = {"serviceKey": normalized_service_key, **safe_params}
    payload_json = fetch_nara_json(
        join_url(service_base_url, config.operation_path),
        request_params,
        normalized_timeout,
    )
    return BidResultFetchedPage(
        source_operation=config.source_operation,
        business_type=normalized_business_type,
        request_params=MappingProxyType(dict(safe_params)),
        payload_json=payload_json,
    )


def _require_request_kind(
    config: BidResultSourceConfig,
    request_kind: BidResultRequestKind,
) -> None:
    if request_kind not in config.request_kinds:
        raise ValueError(
            f"{config.source_operation} does not support {request_kind.value} requests"
        )


def _validate_query_window(query_window: Mapping[str, str]) -> tuple[str, str]:
    start = _non_empty_string(query_window.get("inqryBgnDt"), "inqryBgnDt")
    end = _non_empty_string(query_window.get("inqryEndDt"), "inqryEndDt")
    if WINDOW_DATETIME_PATTERN.fullmatch(start) is None or (
        WINDOW_DATETIME_PATTERN.fullmatch(end) is None
    ):
        raise ValueError("query_window must be a valid YYYYMMDDHHMM range")
    try:
        start_datetime = datetime.strptime(start, "%Y%m%d%H%M")
        end_datetime = datetime.strptime(end, "%Y%m%d%H%M")
    except ValueError:
        raise ValueError("query_window must be a valid YYYYMMDDHHMM range") from None
    if start_datetime > end_datetime:
        raise ValueError("query_window must be a valid YYYYMMDDHHMM range")
    return start, end


def _positive_page_no(value: int) -> int:
    return _positive_int(value, "page_no")


def _valid_num_of_rows(value: int) -> int:
    resolved = _positive_int(value, "num_of_rows")
    if resolved > MAX_BID_RESULT_NUM_OF_ROWS:
        raise ValueError("num_of_rows must be between 1 and 999")
    return resolved


def _positive_int(value: int, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError(f"{field_name} must be a positive integer")
    return value


def _non_empty_string(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{field_name} must be a non-empty string")
    return value.strip()
