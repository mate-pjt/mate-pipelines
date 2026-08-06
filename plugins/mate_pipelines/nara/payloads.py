from math import ceil

import pendulum

from mate_pipelines.backend.client import build_source_payload_request
from mate_pipelines.nara.bid_notice_sources import CONSTRUCTION_BID_NOTICE_SOURCE
from mate_pipelines.nara.client import (
    InqryDiv,
    fetch_bid_notice_list_page,
    is_nara_no_data_response,
)
from mate_pipelines.nara.keys import SOURCE, build_request_key


BID_NOTICE_LIST_OPERATION = CONSTRUCTION_BID_NOTICE_SOURCE.source_operation
BID_NOTICE_LIST_ENDPOINT_PATH = "/internal/v1/nara/source-payloads"
DEFAULT_BID_NOTICE_LIST_URL = CONSTRUCTION_BID_NOTICE_SOURCE.default_url
KST = "Asia/Seoul"


class BidNoticePayloadError(RuntimeError):
    pass


class BidNoticeTotalCountError(BidNoticePayloadError):
    pass


def build_bid_notice_request_metadata(
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv,
) -> dict[str, object]:
    # backend에 저장할 request metadata만 만든다.
    # serviceKey는 비밀값이므로 나라장터 호출에는 쓰지만 backend payload에는 남기지 않는다.
    return {
        "inqryDiv": inqry_div.value,
        "inqryBgnDt": query_window["inqryBgnDt"],
        "inqryEndDt": query_window["inqryEndDt"],
        "pageNo": page_no,
        "numOfRows": num_of_rows,
    }


def _get_bid_notice_response_body(payload_json: dict[str, object]) -> dict[str, object]:
    response = payload_json.get("response")
    if not isinstance(response, dict):
        raise BidNoticePayloadError(
            "Nara bid notice payload does not contain response object"
        )

    body = response.get("body")
    if not isinstance(body, dict):
        raise BidNoticePayloadError("Nara bid notice payload does not contain body object")

    return body


def get_bid_notice_total_count(payload_json: dict[str, object]) -> int:
    if is_nara_no_data_response(payload_json):
        return 0

    body = _get_bid_notice_response_body(payload_json)
    total_count = body.get("totalCount")
    if (
        not isinstance(total_count, int)
        or isinstance(total_count, bool)
        or total_count < 0
    ):
        raise BidNoticeTotalCountError(
            "Nara bid notice totalCount must be a non-negative integer"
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
        raise BidNoticePayloadError(
            f"{field_name} must be an integer greater than or equal to {minimum}"
        )

    return value


def build_remaining_bid_notice_page_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    # 첫 page Task가 남긴 작은 제어값만 사용해 page 2부터 마지막 page까지 계획한다.
    # 나라장터 원문 payloadJson은 이 helper와 XCom을 통과하지 않는다.
    query_window = collection_plan["queryWindow"]
    if not isinstance(query_window, dict):
        raise BidNoticePayloadError(
            "Bid notice collection plan does not contain queryWindow object"
        )

    num_of_rows = _required_int(collection_plan, "numOfRows", minimum=1)
    collection_page_no = _required_int(collection_plan, "pageNo", minimum=1)
    first_page_no = _required_int(first_page_result, "pageNo", minimum=1)
    total_count = _required_int(first_page_result, "totalCount", minimum=0)
    if first_page_no != collection_page_no:
        raise BidNoticePayloadError(
            "Bid notice first page result does not match collection plan pageNo"
        )

    _required_int(collection_plan, "collectionRunId", minimum=1)
    collection_operation = collection_plan.get("collectionOperation")
    if not isinstance(collection_operation, str) or not collection_operation:
        raise BidNoticePayloadError(
            "Bid notice collection plan does not contain collectionOperation"
        )
    business_type = collection_plan.get("businessType")
    if business_type is not None and (
        not isinstance(business_type, str) or not business_type
    ):
        raise BidNoticePayloadError("businessType must be a non-empty string")

    page_count = ceil(total_count / num_of_rows) if total_count > 0 else 0

    return [
        {
            "queryWindow": query_window,
            **(
                {"businessType": business_type}
                if business_type is not None
                else {}
            ),
            "inqryDiv": collection_plan["inqryDiv"],
            "pageNo": page_no,
            "numOfRows": num_of_rows,
            "collectionRunId": collection_plan["collectionRunId"],
            "collectionOperation": collection_plan["collectionOperation"],
        }
        for page_no in range(first_page_no + 1, page_count + 1)
    ]


def collect_bid_notice_source_payload(
    nara_base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv | str,
    timeout_seconds: int,
    source_operation: str = BID_NOTICE_LIST_OPERATION,
    collection_run_id: int | None = None,
    collection_operation: str | None = None,
) -> dict[str, object]:
    # DAG task가 호출하는 최소 end-to-end helper다.
    # 나라장터 page 1개를 가져오고, 같은 입력값으로 requestKey와 backend request body를 만든다.
    normalized_inqry_div = InqryDiv(inqry_div)
    if not isinstance(source_operation, str) or not source_operation.strip():
        raise BidNoticePayloadError("source_operation must be a non-empty string")

    # 외부 API 호출은 반드시 task 실행 중에만 일어나야 한다.
    # 이 함수는 DAG import 시점에 호출되지 않고 Airflow task 내부에서만 호출된다.
    payload_json = fetch_bid_notice_list_page(
        base_url=nara_base_url,
        service_key=service_key,
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=normalized_inqry_div,
        timeout_seconds=timeout_seconds,
    )

    # requestKey는 retry/backfill 때 같은 요청을 같은 payload로 인식시키는 idempotency key다.
    request_key = build_request_key(
        operation=source_operation,
        inqry_div=normalized_inqry_div.value,
        inqry_bgn_dt=query_window["inqryBgnDt"],
        inqry_end_dt=query_window["inqryEndDt"],
        page_no=page_no,
        num_of_rows=num_of_rows,
    )

    request_params = build_bid_notice_request_metadata(
        query_window=query_window,
        page_no=page_no,
        num_of_rows=num_of_rows,
        inqry_div=normalized_inqry_div,
    )

    # enrichment DAG에서는 collectionRunId/operation을 붙여
    # backend가 이 공고 목록 payload를 특정 collection run의 기준 공고 목록으로 묶게 한다.
    return build_source_payload_request(
        source=SOURCE,
        operation=source_operation,
        collection_mode=query_window["collectionMode"],
        request_key=request_key,
        request_params=request_params,
        payload_json=payload_json,
        fetched_at=pendulum.now(KST).to_iso8601_string(),
        collection_run_id=collection_run_id,
        collection_operation=collection_operation,
    )
