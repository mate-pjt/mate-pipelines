"""동결된 목록에서 서버가 선택한 최초 상세 대상만 받아 재확인 예약과 구별한다."""

import re
from datetime import datetime

import requests

from mate_pipelines.backend.client import BackendCollectionRunError, _build_json_headers, _request_backend_json
from mate_pipelines.backfill.bound_client import _data, _endpoint
from mate_pipelines.backfill.bound_contract import fields, number, require
from mate_pipelines.backfill.bound_detail_client import stage_identity
from mate_pipelines.nara.bid_result_sources import BidResultSourcePurpose, get_bid_result_source_config

PHASE_OPERATIONS = {"BASE_AMOUNT": "BASE_AMOUNT", "A_VALUE": "BASE_AMOUNT", "BID_RESULT_SUMMARY": "BID_RESULT"}


def _selected_at(value):
    """선택 시각의 offset과 최대 나노초 표현을 검산하고 원값을 미래 예약 시각으로 변환하지 않는다."""
    require(type(value) is str and re.fullmatch(
        r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})", value) is not None)
    try:
        parsed = datetime.fromisoformat(value)
        require(parsed.utcoffset() is not None)
    except ValueError:
        require(False)


def _validate_targets(data, *, context, phase, notices):
    """초기 marker의 빈 선택·blocked를 분리하고 대상의 source와 실제 run membership을 검산한다."""
    data = fields(
        data, "collectionRunId operation phase selectedAt selectedTargetCount blockedNoticeCount targets duplicate"
    )
    require(number(data["collectionRunId"]) == context.claim.run_id and data["operation"] == PHASE_OPERATIONS[phase]
            and data["phase"] == phase and type(data["duplicate"]) is bool)
    _selected_at(data["selectedAt"])
    require(type(notices) is list and len(notices) <= context.limits.max_total_items)
    members = {notice["bidNoticeId"]: notice for notice in notices}
    require(len(members) == len(notices))
    for name in ("selectedTargetCount", "blockedNoticeCount"):
        require(type(data[name]) is int and 0 <= data[name] <= len(members))
    require(type(data["targets"]) is list and data["selectedTargetCount"] == len(data["targets"]))
    require(data["selectedTargetCount"] + data["blockedNoticeCount"] <= len(members))
    ids, keys, notice_ids = set(), set(), set()
    for target in data["targets"]:
        fields(
            target,
            "targetId bidNoticeId bidNoticeNo bidNoticeOrder businessType sourceOperation requestKey selectionOrigin "
            "nextCheckAt",
        )
        identifier = number(target["targetId"])
        notice_id = number(target["bidNoticeId"])
        require(identifier not in ids and notice_id in members and notice_id not in notice_ids)
        member = members[notice_id]
        require(target["bidNoticeNo"] == member["bidNtceNo"] and target["bidNoticeOrder"] == member["bidNtceOrd"]
                and target["businessType"] == member["businessType"]
                and target["selectionOrigin"] == "INITIAL" and target["nextCheckAt"] is None)
        expected_source = phase
        if phase == "BID_RESULT_SUMMARY":
            expected_source = get_bid_result_source_config(BidResultSourcePurpose.OPENING_SUMMARY,
                target["businessType"]).source_operation
        require(target["sourceOperation"] == expected_source)
        key = target["requestKey"]
        require(type(key) is str and 1 <= len(key) <= 255 and key == key.strip() and key not in keys)
        ids.add(identifier)
        notice_ids.add(notice_id)
        keys.add(key)
    return data


def create_bound_initial_targets(base_url, *, context, phase, notices, auth_token=None):
    """공고·선택 시각을 요청에서 합성하지 않고 같은 owner의 서버 marker만 생성하거나 재사용한다."""
    require(type(phase) is str and phase in PHASE_OPERATIONS)
    body = stage_identity(context, PHASE_OPERATIONS[phase])
    response = _request_backend_json(requests.post, _endpoint(base_url, context, f"initial-targets/{phase}"),
        BackendCollectionRunError, timeout_seconds=10, max_response_bytes=8 * 1024 * 1024,
        expected_success_status=200, headers=_build_json_headers(auth_token), json=body)
    return _validate_targets(_data(response), context=context, phase=phase, notices=notices)
