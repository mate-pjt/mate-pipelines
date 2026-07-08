from enum import StrEnum

import requests


class NaraApiError(RuntimeError):
    pass


DEFAULT_RESPONSE_TYPE = "json"
SUCCESS_RESULT_CODE = "00"


class InqryDiv(StrEnum):
    REGISTERED_AT = "1"
    BID_NOTICE_NO = "2"
    CHANGED_AT = "3"


DEFAULT_INQRY_DIV = InqryDiv.REGISTERED_AT
INCREMENTAL_INQRY_DIVS = (InqryDiv.REGISTERED_AT, InqryDiv.CHANGED_AT)


def _raise_for_nara_error(payload: dict[str, object]) -> None:
    response_body = payload.get("response")
    if not isinstance(response_body, dict):
        raise NaraApiError("Nara API response does not contain response object")

    header = response_body.get("header")
    if not isinstance(header, dict):
        raise NaraApiError("Nara API response does not contain header object")

    result_code = header.get("resultCode")
    if result_code != SUCCESS_RESULT_CODE:
        result_msg = header.get("resultMsg", "")
        raise NaraApiError(
            f"Nara API error resultCode={result_code} resultMsg={result_msg}"
        )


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

    response = requests.get(
        base_url,
        params=params,
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    payload = response.json()
    _raise_for_nara_error(payload)

    return payload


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

    response = requests.get(
        base_url,
        params=params,
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    payload = response.json()
    _raise_for_nara_error(payload)

    return payload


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

    response = requests.get(
        base_url,
        params=params,
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    payload = response.json()
    _raise_for_nara_error(payload)

    return payload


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

    response = requests.get(
        base_url,
        params=params,
        timeout=timeout_seconds,
    )
    response.raise_for_status()

    payload = response.json()
    _raise_for_nara_error(payload)

    return payload
