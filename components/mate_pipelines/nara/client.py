from enum import StrEnum

import requests

from mate_pipelines.remote_errors import (
    RemoteCallError,
    RemoteErrorType,
    classify_http_status,
)


class NaraApiError(RemoteCallError):
    """기존 호출부 이름을 유지하는 나라장터 전용 공통 오류다."""

    def __init__(
        self,
        message: str,
        *,
        error_type: RemoteErrorType = RemoteErrorType.CONTRACT_ERROR,
        retryable: bool = False,
        http_status: int | None = None,
        result_code: str | None = None,
    ) -> None:
        super().__init__(
            message,
            remote_system="NARA",
            error_type=error_type,
            retryable=retryable,
            http_status=http_status,
            result_code=result_code,
        )


DEFAULT_RESPONSE_TYPE = "json"
SUCCESS_RESULT_CODE = "00"
NO_DATA_RESULT_CODE = "03"
SUCCESS_RESULT_CODES = {SUCCESS_RESULT_CODE, NO_DATA_RESULT_CODE}

RETRYABLE_SERVER_RESULT_CODES = {"01", "02", "04"}
RETRYABLE_TIMEOUT_RESULT_CODES = {"05"}
RETRYABLE_AUTH_RESULT_CODES = {"21"}
NON_RETRYABLE_RATE_LIMIT_RESULT_CODES = {"22"}
INVALID_REQUEST_RESULT_CODES = {"06", "07", "08", "10", "11", "12"}
AUTHENTICATION_RESULT_CODES = {"20", "30", "31", "32", "33"}


class InqryDiv(StrEnum):
    REGISTERED_AT = "1"
    BID_NOTICE_NO = "2"
    CHANGED_AT = "3"


DEFAULT_INQRY_DIV = InqryDiv.REGISTERED_AT
INCREMENTAL_INQRY_DIVS = (InqryDiv.REGISTERED_AT, InqryDiv.CHANGED_AT)


def _classify_nara_result_code(result_code: str) -> tuple[RemoteErrorType, bool]:
    if result_code in RETRYABLE_SERVER_RESULT_CODES:
        return RemoteErrorType.REMOTE_SERVER_ERROR, True
    if result_code in RETRYABLE_TIMEOUT_RESULT_CODES:
        return RemoteErrorType.TIMEOUT, True
    if result_code in RETRYABLE_AUTH_RESULT_CODES:
        return RemoteErrorType.AUTHENTICATION_ERROR, True
    if result_code in NON_RETRYABLE_RATE_LIMIT_RESULT_CODES:
        return RemoteErrorType.RATE_LIMITED, False
    if result_code in INVALID_REQUEST_RESULT_CODES:
        return RemoteErrorType.INVALID_REQUEST, False
    if result_code in AUTHENTICATION_RESULT_CODES:
        return RemoteErrorType.AUTHENTICATION_ERROR, False

    return RemoteErrorType.UNKNOWN_REMOTE_ERROR, True


def _get_nara_result_code(payload: dict[str, object]) -> str:
    response_body = payload.get("response")
    if not isinstance(response_body, dict):
        raise NaraApiError(
            "Nara API response does not contain response object",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    header = response_body.get("header")
    if not isinstance(header, dict):
        raise NaraApiError(
            "Nara API response does not contain header object",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    result_code = header.get("resultCode")
    if not isinstance(result_code, str) or not result_code:
        raise NaraApiError(
            "Nara API response resultCode must be a non-empty string",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )

    return result_code


def is_nara_no_data_response(payload: dict[str, object]) -> bool:
    """공식 resultCode=03 여부만 확인하며 원문 payload는 변경하지 않는다."""

    response_body = payload.get("response")
    if not isinstance(response_body, dict):
        return False
    header = response_body.get("header")
    if not isinstance(header, dict):
        return False

    return header.get("resultCode") == NO_DATA_RESULT_CODE


def count_nara_response_items(payload: dict[str, object]) -> int | None:
    """로그용 현재 page 건수를 안전하게 계산하고, 낯선 구조면 생략한다."""

    if is_nara_no_data_response(payload):
        return 0

    response_body = payload.get("response")
    if not isinstance(response_body, dict):
        return None
    body = response_body.get("body")
    if not isinstance(body, dict):
        return None

    items = body.get("items")
    if isinstance(items, list):
        return len(items)
    if not isinstance(items, dict):
        return None

    item = items.get("item")
    if isinstance(item, list):
        return len(item)
    if isinstance(item, dict):
        return 1

    return None


def _raise_for_nara_error(payload: dict[str, object]) -> None:
    result_code = _get_nara_result_code(payload)
    if result_code in SUCCESS_RESULT_CODES:
        return

    error_type, retryable = _classify_nara_result_code(result_code)
    raise NaraApiError(
        f"Nara API error resultCode={result_code}",
        error_type=error_type,
        retryable=retryable,
        result_code=result_code,
    )


def _fetch_nara_json(
    base_url: str,
    params: dict[str, object],
    timeout_seconds: int,
) -> dict[str, object]:
    try:
        response = requests.get(
            base_url,
            params=params,
            timeout=timeout_seconds,
        )
    except requests.Timeout:
        raise NaraApiError(
            "Nara API request timed out",
            error_type=RemoteErrorType.TIMEOUT,
            retryable=True,
        ) from None
    except requests.ConnectionError:
        raise NaraApiError(
            "Nara API connection failed",
            error_type=RemoteErrorType.CONNECTION_ERROR,
            retryable=True,
        ) from None
    except requests.RequestException:
        raise NaraApiError(
            "Nara API request failed",
            error_type=RemoteErrorType.UNKNOWN_REMOTE_ERROR,
            retryable=True,
        ) from None

    status_code = getattr(response, "status_code", 200)
    if not isinstance(status_code, int):
        raise NaraApiError(
            "Nara API HTTP status must be an integer",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
        )
    if not 200 <= status_code <= 299:
        error_type, retryable = classify_http_status(status_code)
        raise NaraApiError(
            f"Nara API HTTP request failed status={status_code}",
            error_type=error_type,
            retryable=retryable,
            http_status=status_code,
        )

    try:
        payload = response.json()
    except ValueError:
        raise NaraApiError(
            "Nara API response is not valid JSON",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
            http_status=status_code,
        ) from None

    if not isinstance(payload, dict):
        raise NaraApiError(
            "Nara API response is not a JSON object",
            error_type=RemoteErrorType.CONTRACT_ERROR,
            retryable=False,
            http_status=status_code,
        )

    _raise_for_nara_error(payload)
    return payload


def fetch_nara_json(
    base_url: str,
    params: dict[str, object],
    timeout_seconds: int,
) -> dict[str, object]:
    """공통 나라장터 HTTP·오류 계약으로 원문 JSON 한 페이지를 조회한다.

    기존 호출부와 테스트의 private patch 경계를 유지하면서 신규 원천 client가
    같은 transport를 재사용할 수 있도록 제공하는 공개 진입점이다.
    """

    return _fetch_nara_json(base_url, params, timeout_seconds)


def build_bid_notice_list_params(
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    response_type: str = DEFAULT_RESPONSE_TYPE,
) -> dict[str, object]:
    return {
        "serviceKey": service_key,
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def fetch_bid_notice_list_page(
    base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int = 100,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    params = build_bid_notice_list_params(
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=inqry_div,
    )

    return _fetch_nara_json(base_url, params, timeout_seconds)


def fetch_purchase_item_window_page(
    base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int = 999,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    """Fetch one registered-at page from a purchase-item source operation."""

    params = build_bid_notice_list_params(
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=InqryDiv.REGISTERED_AT,
    )
    return _fetch_nara_json(base_url, params, timeout_seconds)


def build_industry_master_params(
    service_key: str,
    page_no: int,
    num_of_rows: int,
    response_type: str = DEFAULT_RESPONSE_TYPE,
) -> dict[str, object]:
    return {
        "serviceKey": service_key,
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def fetch_industry_master_page(
    base_url: str,
    service_key: str,
    page_no: int,
    num_of_rows: int = 999,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    params = build_industry_master_params(
        service_key=service_key,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )

    return _fetch_nara_json(base_url, params, timeout_seconds)


def build_license_limit_params(
    service_key: str,
    bid_ntce_no: str,
    bid_ntce_ord: str,
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = InqryDiv.BID_NOTICE_NO,
    response_type: str = DEFAULT_RESPONSE_TYPE,
) -> dict[str, object]:
    return {
        "serviceKey": service_key,
        "inqryDiv": inqry_div.value,
        "bidNtceNo": bid_ntce_no,
        "bidNtceOrd": bid_ntce_ord,
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def build_license_limit_window_params(
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    response_type: str = DEFAULT_RESPONSE_TYPE,
) -> dict[str, object]:
    return {
        "serviceKey": service_key,
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def build_participation_region_window_params(
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    response_type: str = DEFAULT_RESPONSE_TYPE,
) -> dict[str, object]:
    """참가가능지역 API가 요구하는 1페이지분의 HTTP query parameter를 만든다.

    Airflow의 수집 계획은 ``queryWindow``처럼 내부에서 쓰기 좋은 형태이고,
    이 함수는 그 값을 나라장터가 이해하는 ``inqryBgnDt`` 등의 이름으로 바꾼다.
    ``serviceKey``는 나라장터 호출에만 사용되며 Backend payload에는 포함되지 않는다.
    """
    return {
        "serviceKey": service_key,
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def build_base_amount_window_params(
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    response_type: str = DEFAULT_RESPONSE_TYPE,
) -> dict[str, object]:
    """업무 유형과 무관하게 기초금액 WINDOW 1페이지의 query를 만든다."""

    return {
        "serviceKey": service_key,
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def build_construction_base_amount_window_params(
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    response_type: str = DEFAULT_RESPONSE_TYPE,
) -> dict[str, object]:
    """기존 공사 전용 호출부를 업무 중립 query builder에 위임한다."""

    return build_base_amount_window_params(
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=inqry_div,
        response_type=response_type,
    )


def build_bid_notice_detail_params(
    service_key: str,
    bid_ntce_no: str,
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = InqryDiv.BID_NOTICE_NO,
    response_type: str = DEFAULT_RESPONSE_TYPE,
    *,
    bid_ntce_ord: str | None = None,
) -> dict[str, object]:
    """Build a single-notice request shared by base amount and A-value APIs."""

    params: dict[str, object] = {
        "serviceKey": service_key,
        "inqryDiv": inqry_div.value,
        "bidNtceNo": bid_ntce_no,
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }
    if bid_ntce_ord is not None:
        params["bidNtceOrd"] = bid_ntce_ord
    return params


def fetch_purchase_item_bid_notice_page(
    base_url: str,
    service_key: str,
    bid_ntce_no: str,
    page_no: int = 1,
    num_of_rows: int = 999,
    timeout_seconds: int = 10,
    *,
    bid_ntce_ord: str,
) -> dict[str, object]:
    """Fetch one direct purchase-item page for a bid notice number."""

    params = build_bid_notice_detail_params(
        service_key=service_key,
        bid_ntce_no=bid_ntce_no,
        bid_ntce_ord=bid_ntce_ord,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    return _fetch_nara_json(base_url, params, timeout_seconds)


def fetch_license_limit_page(
    base_url: str,
    service_key: str,
    bid_ntce_no: str,
    bid_ntce_ord: str,
    page_no: int,
    num_of_rows: int = 100,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    params = build_license_limit_params(
        service_key=service_key,
        bid_ntce_no=bid_ntce_no,
        bid_ntce_ord=bid_ntce_ord,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )

    return _fetch_nara_json(base_url, params, timeout_seconds)


def fetch_license_limit_window_page(
    base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int = 100,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    params = build_license_limit_window_params(
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=inqry_div,
    )

    return _fetch_nara_json(base_url, params, timeout_seconds)


def fetch_participation_region_window_page(
    base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int = 999,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    """지정한 시간 구간과 페이지의 참가가능지역 원문 JSON을 조회한다.

    HTTP 상태와 나라장터 ``resultCode``의 재시도 가능 여부는 공통
    ``_fetch_nara_json``에서 판정하므로, DAG Task는 오류 코드를 다시 해석하지 않는다.
    """
    params = build_participation_region_window_params(
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=inqry_div,
    )

    return _fetch_nara_json(base_url, params, timeout_seconds)


def fetch_base_amount_window_page(
    base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int = 999,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    """선택된 업무 유형 endpoint에서 기초금액 WINDOW 원문 1페이지를 조회한다."""

    params = build_base_amount_window_params(
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=inqry_div,
    )

    return _fetch_nara_json(base_url, params, timeout_seconds)


def fetch_construction_base_amount_window_page(
    base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int = 999,
    inqry_div: InqryDiv = DEFAULT_INQRY_DIV,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    """기존 공사 WINDOW 호출부를 업무 중립 transport에 위임한다."""

    return fetch_base_amount_window_page(
        base_url=base_url,
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=inqry_div,
        timeout_seconds=timeout_seconds,
    )


def fetch_base_amount_bid_notice(
    base_url: str,
    service_key: str,
    bid_ntce_no: str,
    page_no: int = 1,
    num_of_rows: int = 999,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    """선택된 업무 유형 endpoint에서 공고 1건의 기초금액 원문을 조회한다."""

    params = build_bid_notice_detail_params(
        service_key=service_key,
        bid_ntce_no=bid_ntce_no,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    return _fetch_nara_json(base_url, params, timeout_seconds)


def fetch_construction_base_amount_bid_notice(
    base_url: str,
    service_key: str,
    bid_ntce_no: str,
    page_no: int = 1,
    num_of_rows: int = 999,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    """기존 공사 단건 호출부를 업무 중립 transport에 위임한다."""

    return fetch_base_amount_bid_notice(
        base_url=base_url,
        service_key=service_key,
        bid_ntce_no=bid_ntce_no,
        page_no=page_no,
        num_of_rows=num_of_rows,
        timeout_seconds=timeout_seconds,
    )


def fetch_bid_price_calculation_a_bid_notice(
    base_url: str,
    service_key: str,
    bid_ntce_no: str,
    page_no: int = 1,
    num_of_rows: int = 999,
    timeout_seconds: int = 10,
) -> dict[str, object]:
    """Fetch bid-price calculation A data for one bid notice."""

    params = build_bid_notice_detail_params(
        service_key=service_key,
        bid_ntce_no=bid_ntce_no,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    return _fetch_nara_json(base_url, params, timeout_seconds)
