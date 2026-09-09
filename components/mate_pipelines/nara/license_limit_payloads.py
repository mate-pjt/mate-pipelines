from math import ceil

import pendulum

from mate_pipelines.nara.client import (
    InqryDiv,
    fetch_license_limit_page,
    fetch_license_limit_window_page,
    is_nara_no_data_response,
)
from mate_pipelines.nara.keys import (
    SOURCE,
    build_license_limit_request_key,
    build_license_limit_window_request_key,
)


LICENSE_LIMIT_OPERATION = "getBidPblancListInfoLicenseLimit"
LICENSE_LIMIT_ENDPOINT_PATH = (
    "/internal/v1/nara/bid-notice-license-limits/source-payloads/ingest"
)
DEFAULT_LICENSE_LIMIT_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoLicenseLimit"
)
DEFAULT_LICENSE_LIMIT_NUM_OF_ROWS = 100
KST = "Asia/Seoul"
WINDOW_REQUEST_SCOPE = "WINDOW"


class LicenseLimitPayloadError(RuntimeError):
    pass


class LicenseLimitTotalCountError(LicenseLimitPayloadError):
    pass


def build_license_limit_request_metadata(
    bid_ntce_no: str,
    bid_ntce_ord: str,
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = InqryDiv.BID_NOTICE_NO,
    response_type: str = "json",
) -> dict[str, object]:
    # backend에는 수집 추적에 필요한 요청 조건만 보낸다. serviceKey는 비밀값이므로 제외한다.
    return {
        "inqryDiv": inqry_div.value,
        "bidNtceNo": bid_ntce_no,
        "bidNtceOrd": bid_ntce_ord,
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def build_license_limit_window_request_metadata(
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv = InqryDiv.REGISTERED_AT,
    response_type: str = "json",
) -> dict[str, object]:
    # window 주수집은 특정 공고 1건이 아니라 시간 범위 안의 면허제한 row들을 조회한다.
    return {
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
        "type": response_type,
    }


def _get_license_limit_response_body(payload_json: dict[str, object]) -> dict[str, object]:
    response = payload_json.get("response")
    if not isinstance(response, dict):
        raise LicenseLimitPayloadError(
            "Nara license-limit payload does not contain response object"
        )

    body = response.get("body")
    if not isinstance(body, dict):
        raise LicenseLimitPayloadError(
            "Nara license-limit payload does not contain body object"
        )

    return body


def get_license_limit_total_count(payload_json: dict[str, object]) -> int:
    if is_nara_no_data_response(payload_json):
        return 0

    body = _get_license_limit_response_body(payload_json)
    total_count = body.get("totalCount")
    if (
        not isinstance(total_count, int)
        or isinstance(total_count, bool)
        or total_count < 0
    ):
        raise LicenseLimitTotalCountError(
            "Nara license-limit totalCount must be a non-negative integer"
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
        raise LicenseLimitPayloadError(
            f"{field_name} must be an integer greater than or equal to {minimum}"
        )

    return value


def build_remaining_license_limit_page_plans(
    first_source_payloads: list[dict[str, object]],
) -> list[dict[str, object]]:
    # 공고마다 면허제한 개수가 다르므로 첫 page 응답의 totalCount로 나머지 page를 계산한다.
    # page 1은 이미 수집되어 backend로 전달되므로 page 2부터 계획한다.
    remaining_plans: list[dict[str, object]] = []

    for source_payload in first_source_payloads:
        payload_json = source_payload.get("payloadJson")
        request_params = source_payload.get("requestParams")
        if not isinstance(payload_json, dict):
            raise LicenseLimitPayloadError(
                "License-limit source payload does not contain payloadJson object"
            )
        if not isinstance(request_params, dict):
            raise LicenseLimitPayloadError(
                "License-limit source payload does not contain requestParams object"
            )

        bid_ntce_no = source_payload.get("bidNtceNo")
        bid_ntce_ord = source_payload.get("bidNtceOrd")
        if not isinstance(bid_ntce_no, str) or not bid_ntce_no:
            raise LicenseLimitPayloadError(
                "License-limit source payload does not contain bidNtceNo"
            )
        if not isinstance(bid_ntce_ord, str) or not bid_ntce_ord:
            raise LicenseLimitPayloadError(
                "License-limit source payload does not contain bidNtceOrd"
            )

        page_no = int(request_params["pageNo"])
        num_of_rows = int(request_params["numOfRows"])
        total_count = get_license_limit_total_count(payload_json)
        page_count = ceil(total_count / num_of_rows) if total_count > 0 else page_no

        for next_page_no in range(page_no + 1, page_count + 1):
            remaining_plans.append(
                {
                    "bidNtceNo": bid_ntce_no,
                    "bidNtceOrd": bid_ntce_ord,
                    "pageNo": next_page_no,
                    "numOfRows": num_of_rows,
                }
            )

    return remaining_plans


def build_remaining_license_limit_window_page_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    # 첫 page Task가 남긴 작은 제어값만 사용해 같은 window의 나머지 page를 계획한다.
    # 나라장터 원문 payloadJson은 이 helper와 XCom을 통과하지 않는다.
    query_window = collection_plan["queryWindow"]
    if not isinstance(query_window, dict):
        raise LicenseLimitPayloadError(
            "License-limit collection plan does not contain queryWindow object"
        )

    num_of_rows = _required_int(collection_plan, "numOfRows", minimum=1)
    collection_page_no = _required_int(collection_plan, "pageNo", minimum=1)
    first_page_no = _required_int(first_page_result, "pageNo", minimum=1)
    total_count = _required_int(first_page_result, "totalCount", minimum=0)
    if first_page_no != collection_page_no:
        raise LicenseLimitPayloadError(
            "License-limit first page result does not match collection plan pageNo"
        )

    _required_int(collection_plan, "collectionRunId", minimum=1)
    collection_operation = collection_plan.get("collectionOperation")
    if not isinstance(collection_operation, str) or not collection_operation:
        raise LicenseLimitPayloadError(
            "License-limit collection plan does not contain collectionOperation"
        )

    page_count = ceil(total_count / num_of_rows) if total_count > 0 else 0

    return [
        {
            "queryWindow": query_window,
            "inqryDiv": collection_plan["inqryDiv"],
            "pageNo": page_no,
            "numOfRows": num_of_rows,
            "collectionRunId": collection_plan["collectionRunId"],
            "collectionOperation": collection_plan["collectionOperation"],
        }
        for page_no in range(first_page_no + 1, page_count + 1)
    ]


def collect_license_limit_source_payload(
    nara_base_url: str,
    service_key: str,
    bid_ntce_no: str,
    bid_ntce_ord: str,
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
) -> dict[str, object]:
    # 공고 1건의 면허제한 원문 한 page를 수집하고 backend ingest API body로 감싼다.
    # 면허제한 해석과 공고-업종 색인 생성은 backend가 담당한다.
    payload_json = fetch_license_limit_page(
        base_url=nara_base_url,
        service_key=service_key,
        bid_ntce_no=bid_ntce_no,
        bid_ntce_ord=bid_ntce_ord,
        page_no=page_no,
        num_of_rows=num_of_rows,
        timeout_seconds=timeout_seconds,
    )

    request_key = build_license_limit_request_key(
        operation=LICENSE_LIMIT_OPERATION,
        bid_ntce_no=bid_ntce_no,
        bid_ntce_ord=bid_ntce_ord,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    request_params = build_license_limit_request_metadata(
        bid_ntce_no=bid_ntce_no,
        bid_ntce_ord=bid_ntce_ord,
        page_no=page_no,
        num_of_rows=num_of_rows,
    )

    return {
        "source": SOURCE,
        "operation": LICENSE_LIMIT_OPERATION,
        "requestKey": request_key,
        "bidNtceNo": bid_ntce_no,
        "bidNtceOrd": bid_ntce_ord,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
    }


def collect_license_limit_window_source_payload(
    nara_base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    timeout_seconds: int,
    collection_run_id: int,
    collection_operation: str,
    inqry_div: InqryDiv | str = InqryDiv.REGISTERED_AT,
) -> dict[str, object]:
    # enrichment DAG의 면허제한 수집은 공고 단건이 아니라 공고 목록과 같은 window를 조회한다.
    normalized_inqry_div = InqryDiv(inqry_div)
    payload_json = fetch_license_limit_window_page(
        base_url=nara_base_url,
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=normalized_inqry_div,
        timeout_seconds=timeout_seconds,
    )

    request_key = build_license_limit_window_request_key(
        operation=LICENSE_LIMIT_OPERATION,
        inqry_bgn_dt=query_window["inqryBgnDt"],
        inqry_end_dt=query_window["inqryEndDt"],
        page_no=page_no,
        num_of_rows=num_of_rows,
    )
    request_params = build_license_limit_window_request_metadata(
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=normalized_inqry_div,
    )

    return {
        "source": SOURCE,
        "operation": LICENSE_LIMIT_OPERATION,
        "requestKey": request_key,
        "requestParams": request_params,
        "payloadJson": payload_json,
        "fetchedAt": pendulum.now(KST).to_iso8601_string(),
        "requestScope": WINDOW_REQUEST_SCOPE,
        "collectionRunId": collection_run_id,
        "collectionOperation": collection_operation,
    }
