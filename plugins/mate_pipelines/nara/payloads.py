from math import ceil

import pendulum

from mate_pipelines.backend.client import build_source_payload_request
from mate_pipelines.nara.client import (
    InqryDiv,
    fetch_bid_notice_list_page,
    is_nara_no_data_response,
)
from mate_pipelines.nara.keys import SOURCE, build_request_key


BID_NOTICE_LIST_OPERATION = "GET_BID_PBLANC_LIST_INFO_CNSTWK"
BID_NOTICE_LIST_ENDPOINT_PATH = "/internal/v1/nara/source-payloads"
DEFAULT_BID_NOTICE_LIST_URL = (
    "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
    "getBidPblancListInfoCnstwk"
)
KST = "Asia/Seoul"


class BidNoticePayloadError(RuntimeError):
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
    return int(body["totalCount"])


def build_remaining_bid_notice_page_plans(
    collection_plan: dict[str, object],
    first_source_payload: dict[str, object],
) -> list[dict[str, object]]:
    # 첫 page 응답의 totalCount를 기준으로 page 2부터 마지막 page까지 수집 계획을 만든다.
    payload_json = first_source_payload["payloadJson"]
    if not isinstance(payload_json, dict):
        raise BidNoticePayloadError(
            "Bid notice source payload does not contain payloadJson object"
        )

    query_window = collection_plan["queryWindow"]
    if not isinstance(query_window, dict):
        raise BidNoticePayloadError(
            "Bid notice collection plan does not contain queryWindow object"
        )

    num_of_rows = int(collection_plan["numOfRows"])
    first_page_no = int(collection_plan["pageNo"])
    total_count = get_bid_notice_total_count(payload_json)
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


def collect_bid_notice_source_payload(
    nara_base_url: str,
    service_key: str,
    query_window: dict[str, str],
    page_no: int,
    num_of_rows: int,
    inqry_div: InqryDiv | str,
    timeout_seconds: int,
    collection_run_id: int | None = None,
    collection_operation: str | None = None,
) -> dict[str, object]:
    # DAG task가 호출하는 최소 end-to-end helper다.
    # 나라장터 page 1개를 가져오고, 같은 입력값으로 requestKey와 backend request body를 만든다.
    normalized_inqry_div = InqryDiv(inqry_div)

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
        operation=BID_NOTICE_LIST_OPERATION,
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
        operation=BID_NOTICE_LIST_OPERATION,
        collection_mode=query_window["collectionMode"],
        request_key=request_key,
        request_params=request_params,
        payload_json=payload_json,
        fetched_at=pendulum.now(KST).to_iso8601_string(),
        collection_run_id=collection_run_id,
        collection_operation=collection_operation,
    )
