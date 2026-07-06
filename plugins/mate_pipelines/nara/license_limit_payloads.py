from math import ceil

import pendulum

from mate_pipelines.nara.client import InqryDiv, fetch_license_limit_page
from mate_pipelines.nara.keys import SOURCE, build_license_limit_request_key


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


class LicenseLimitPayloadError(RuntimeError):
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
    body = _get_license_limit_response_body(payload_json)
    return int(body["totalCount"])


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
