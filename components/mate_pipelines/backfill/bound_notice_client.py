"""목록 완료 후 동결된 run 공고만 읽으며 상세 대상이나 실행권을 새로 만들지 않는다."""

import requests

from mate_pipelines.backend.client import BackendCollectionRunError, _build_json_headers, _request_backend_json
from mate_pipelines.backfill.bound_client import _data, _endpoint
from mate_pipelines.backfill.bound_contract import fields, number, require
from mate_pipelines.backfill.bound_detail_client import stage_identity
from mate_pipelines.nara.bid_notice_sources import BID_NOTICE_SOURCE_CONFIGS


def fetch_bound_notice_page(base_url, *, context, after_bid_notice_id=None, auth_token=None):
    """한 run의 정렬된 공고 페이지를 읽고 cursor·업무 범위·행 수 모순은 안전하게 거절한다."""
    stage_identity(context, "BID_NOTICE_LIST")
    if after_bid_notice_id is not None:
        number(after_bid_notice_id)
    params = {"requestId": context.request_id, "targetId": context.target_id, "limit": 1000}
    if after_bid_notice_id is not None:
        params["afterBidNoticeId"] = after_bid_notice_id
    response = _request_backend_json(requests.get, _endpoint(base_url, context, "notices"),
        BackendCollectionRunError, timeout_seconds=10, max_response_bytes=8 * 1024 * 1024,
        expected_success_status=200, headers=_build_json_headers(auth_token), params=params)
    data = fields(_data(response), "runId notices nextAfterBidNoticeId hasNext")
    require(number(data["runId"]) == context.claim.run_id and type(data["hasNext"]) is bool
            and type(data["notices"]) is list and len(data["notices"]) <= 1000)
    selected = {group.source_operation for group in context.plan.groups}
    businesses = {source.business_type.value for source in BID_NOTICE_SOURCE_CONFIGS
                  if source.source_operation in selected}
    previous = after_bid_notice_id or 0
    keys = set()
    for notice in data["notices"]:
        fields(notice, "bidNoticeId bidNtceNo bidNtceOrd businessType")
        identifier = number(notice["bidNoticeId"])
        require(identifier > previous and notice["businessType"] in businesses)
        for name, maximum in (("bidNtceNo", 20), ("bidNtceOrd", 3)):
            value = notice[name]
            require(type(value) is str and 1 <= len(value) <= maximum and value == value.strip())
        key = (notice["bidNtceNo"], notice["bidNtceOrd"])
        require(key not in keys)
        keys.add(key)
        previous = identifier
    if data["hasNext"]:
        require(bool(data["notices"]) and number(data["nextAfterBidNoticeId"]) == previous)
    else:
        require(data["nextAfterBidNoticeId"] is None)
    return data
