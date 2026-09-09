from mate_pipelines.nara.bid_notice_sources import BidNoticeSourceConfig
from mate_pipelines.nara.payloads import (
    BidNoticePayloadError,
    build_remaining_bid_notice_page_plans,
    collect_bid_notice_source_payload,
    get_bid_notice_total_count,
)


def collect_bid_notice_page_source_payload(
    collection_plan: dict[str, object],
    *,
    source_config: BidNoticeSourceConfig,
    nara_base_url: str,
    service_key: str,
    timeout_seconds: int,
) -> dict[str, object]:
    query_window = collection_plan["queryWindow"]
    if not isinstance(query_window, dict):
        raise ValueError("bid notice collection plan does not contain queryWindow")

    return collect_bid_notice_source_payload(
        nara_base_url=nara_base_url,
        service_key=service_key,
        query_window=query_window,
        page_no=int(collection_plan["pageNo"]),
        num_of_rows=int(collection_plan["numOfRows"]),
        inqry_div=str(collection_plan["inqryDiv"]),
        timeout_seconds=timeout_seconds,
        source_operation=source_config.source_operation,
        collection_run_id=int(collection_plan["collectionRunId"]),
        collection_operation=str(collection_plan["collectionOperation"]),
    )


def build_remaining_bid_notice_plans(
    collection_plan: dict[str, object],
    first_page_result: dict[str, object],
) -> list[dict[str, object]]:
    return build_remaining_bid_notice_page_plans(
        collection_plan,
        first_page_result,
    )


def get_bid_notice_page_total_count(payload_json: dict[str, object]) -> int:
    return get_bid_notice_total_count(payload_json)


__all__ = [
    "BidNoticePayloadError",
    "build_remaining_bid_notice_plans",
    "collect_bid_notice_page_source_payload",
    "get_bid_notice_page_total_count",
]
