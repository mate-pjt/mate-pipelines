"""서버 종료와 수집 성공을 구분하고 근거 없는 실패 가산을 만들지 않는다."""

from mate_pipelines.backfill.accepted_pages import plan_missing_page_candidates
from mate_pipelines.backfill.bound_contract import (
    BoundContext,
    fields,
    instant_ns,
    long_string,
    number,
    require,
    validate_context,
)
from mate_pipelines.backfill.coverage import _timestamp, coverage_readiness


def execution_result(context: BoundContext, status: str, *, acknowledged: bool = False) -> dict:
    """XCom에는 실제 identity와 작은 결과만 반환하며 실패 보고 수락을 성공으로 표시하지 않는다."""
    return {"requestId": context.request_id, "targetId": context.target_id, "attemptId": context.attempt_id,
            "runId": context.claim.run_id if context.claim else None, "status": status,
            "terminalAcknowledged": acknowledged, "collectionSucceeded": acknowledged and status == "SUCCEEDED"}


def progress_result(data: dict, context: BoundContext) -> dict | None:
    """비현재 포인터를 먼저 배제하여 새 시도의 성공을 이전 worker에 귀속하지 않는다."""
    if not data["isCurrentAttempt"]:
        return execution_result(context, "SUPERSEDED")
    if data["targetStatus"] in {"SUCCEEDED", "RETRY_WAIT", "NEEDS_REVIEW"}:
        return execution_result(context, data["targetStatus"], acknowledged=True)
    return None


def build_report(context: BoundContext, *, succeeded: bool = False, failures: list | None = None) -> dict:
    """원문·오류 문장 없이 같은 owner의 typed 최종 보고를 한 번 고정한다."""
    require(context.claim is not None)
    report = {"requestId": context.request_id, "targetId": context.target_id, "runId": context.claim.run_id,
        "claimKey": context.claim_key(), "generation": context.claim.generation,
        "outcome": "SUCCEEDED" if succeeded else "FAILED", "failedGroups": list(failures or [])}
    validate_report(report, context)
    return report


def validate_report(report: dict, context: BoundContext) -> None:
    """그룹·owner·형식이 고정된 보고만 전송하고 성공과 실패 근거를 혼합하지 않는다."""
    validate_context(context)
    require(context.claim is not None)
    fields(report, "requestId targetId runId claimKey generation outcome failedGroups")
    require(report["requestId"] == context.request_id and report["targetId"] == context.target_id
            and type(report["runId"]) is int and report["runId"] == context.claim.run_id
            and report["claimKey"] == context.claim_key() and report["generation"] == context.claim.generation)
    require(report["outcome"] in {"SUCCEEDED", "FAILED"} and type(report["failedGroups"]) is list
            and len(report["failedGroups"]) <= len(context.plan.groups))
    seen = set()
    expected = {(g.source_operation, g.query_type) for g in context.plan.groups}
    for entry in report["failedGroups"]:
        fields(entry, "sourceOperation queryType failureKind")
        group = (entry["sourceOperation"], entry["queryType"])
        require(group in expected and group not in seen
                and entry["failureKind"] in {"SOURCE_RETRIES_EXHAUSTED", "NORMALIZATION_FAILED"})
        seen.add(group)
    require(report["outcome"] != "SUCCEEDED" or not seen)


def validate_terminal_response(data: dict, context: BoundContext, report: dict) -> dict:
    """최초 수락과 replay 모두 동일 identity·보고 결과·전체 그룹을 검산한다."""
    fields(data, "requestId targetId attemptId runId generation outcome terminalAt targetStatus groups replay")
    for key, expected in (("requestId", context.request_id), ("targetId", context.target_id),
                          ("attemptId", context.attempt_id), ("generation", context.claim.generation)):
        long_string(data[key])
        require(data[key] == expected)
    require(number(data["runId"]) == context.claim.run_id and type(data["replay"]) is bool
            and data["outcome"] == report["outcome"])
    at = instant_ns(data["terminalAt"])
    require(instant_ns(context.claim.claimed_at) <= at < instant_ns(context.claim.processing_deadline_at))
    require(data["targetStatus"] in {"SUCCEEDED", "RETRY_WAIT", "NEEDS_REVIEW"}
            and (data["targetStatus"] == "SUCCEEDED") == (data["outcome"] == "SUCCEEDED"))
    require(type(data["groups"]) is list and len(data["groups"]) == len(context.plan.groups))
    expected = {(g.source_operation, g.query_type) for g in context.plan.groups}
    seen = set()
    reported = {(g["sourceOperation"], g["queryType"]): g["failureKind"] for g in report["failedGroups"]}
    review_required = False
    verified = 0
    for group in data["groups"]:
        fields(group, "sourceOperation queryType outcome maxConsecutiveFailureCount nextEligibleAt")
        identity = (group["sourceOperation"], group["queryType"])
        require(identity in expected and identity not in seen)
        seen.add(identity)
        require(group["outcome"] in {"VERIFIED", "SOURCE_FAILED", "NORMALIZATION_FAILED", "UNCONFIRMED"})
        count = group["maxConsecutiveFailureCount"]
        require(type(count) is int and 0 <= count <= 2**31 - 1)
        next_at = group["nextEligibleAt"]
        if next_at is not None:
            require(instant_ns(next_at) > at)
        if group["outcome"] == "VERIFIED":
            require(count == 0 and next_at is None)
            require(identity not in reported)
            verified += 1
        if group["outcome"] == "UNCONFIRMED":
            require(next_at is None and identity not in reported)
            review_required = True
        if group["outcome"] in {"SOURCE_FAILED", "NORMALIZATION_FAILED"}:
            expected_kind = (
                "SOURCE_RETRIES_EXHAUSTED" if group["outcome"] == "SOURCE_FAILED" else "NORMALIZATION_FAILED"
            )
            require(reported.get(identity) == expected_kind and count > 0
                    and (next_at is None) == (count >= 4))
            review_required = review_required or count >= 4
        if data["outcome"] == "SUCCEEDED":
            require(group["outcome"] == "VERIFIED")
    if data["outcome"] == "FAILED":
        if context.collection_profile == "LIST_WITH_DETAILS" and verified == len(data["groups"]):
            # 상세 실패는 검증된 목록과 그 실패 횟수를 변경하지 않고 수동 확인 대상으로 닫는다.
            require(not reported and data["targetStatus"] == "NEEDS_REVIEW")
        else:
            require(verified < len(data["groups"]))
            require(data["targetStatus"] == ("NEEDS_REVIEW" if review_required else "RETRY_WAIT"))
    return data


def validate_readiness(data: dict, context: BoundContext) -> dict:
    """기존 readiness의 숫자·그룹·완료 근거를 읽고 INVALID도 실패 근거로 보존한다."""
    fields(
        data,
        "collectionRunId operation sourcePayloadCount pendingPayloadCount processedPayloadCount "
        "partiallyProcessedPayloadCount failedPayloadCount itemCount failedItemCount targetSummary bidResultStage "
        "readyToComplete coverage",
    )
    require(
        number(data["collectionRunId"]) == context.claim.run_id
        and data["operation"] == "BID_NOTICE_LIST"
        and data["targetSummary"] is None
        and data["bidResultStage"] is None
        and type(data["readyToComplete"]) is bool
    )
    for key in (
        "sourcePayloadCount",
        "pendingPayloadCount",
        "processedPayloadCount",
        "partiallyProcessedPayloadCount",
        "failedPayloadCount",
        "itemCount",
        "failedItemCount",
    ):
        require(type(data[key]) is int and 0 <= data[key] <= 2**63 - 1)
    require(
        data["sourcePayloadCount"]
        == sum(
            data[k]
            for k in (
                "pendingPayloadCount",
                "processedPayloadCount",
                "partiallyProcessedPayloadCount",
                "failedPayloadCount",
            )
        )
    )
    require(data["failedItemCount"] <= data["itemCount"])
    coverage = fields(data["coverage"], "status queryProof normalization reason checkedAt verifiedAt groups")
    require(coverage["status"] in {"PENDING", "INVALID", "VERIFIED"})
    _timestamp(coverage["checkedAt"])
    if coverage["verifiedAt"] is not None:
        _timestamp(coverage["verifiedAt"])
    require(type(coverage["groups"]) is list and len(coverage["groups"]) == len(context.plan.groups))
    seen = set()
    for group in coverage["groups"]:
        fields(
            group,
            "sourceOperation queryType queryProof normalization reason expectedPageCount receivedPageCount totalCount",
        )
        identity = (group["sourceOperation"], group["queryType"])
        require(identity in {(g.source_operation, g.query_type) for g in context.plan.groups} and identity not in seen)
        seen.add(identity)
        for key, limit in (("receivedPageCount", 10000), ("expectedPageCount", 10000), ("totalCount", 100000)):
            value = group[key]
            require(value is None and key != "receivedPageCount" or type(value) is int and 0 <= value <= limit)
        if group["queryProof"] == "COMPLETE":
            require(group["totalCount"] is not None and group["expectedPageCount"] == group["receivedPageCount"]
                    == len(context.plan.page_numbers(group["totalCount"])))
    for item in [coverage, *coverage["groups"]]:
        require(item["queryProof"] in {"UNKNOWN", "PENDING", "COMPLETE", "INVALID"}
                and item["normalization"] in {"UNKNOWN", "PENDING", "COMPLETE", "INVALID"}
                and (item["reason"] is None or type(item["reason"]) is str))
    return data


def readiness_report(data: dict, progress: dict, context: BoundContext, source_failures=()) -> dict | None:
    """정상 완료 또는 실제 query완료·정규화실패 조합만 보고하며 단순 FAILED page로 추정하지 않는다."""
    validate_readiness(data, context)
    coverage = data["coverage"]
    if (
        not source_failures
        and coverage["status"] != "INVALID"
        and coverage_readiness(
            data,
            collection_run_id=context.claim.run_id,
            plan=context.plan,
            window=context.window,
            poll_number=1,
            max_polls=300,
        )
    ):
        return build_report(context, succeeded=True)
    if not source_failures and coverage["status"] != "INVALID":
        return None
    candidates = plan_missing_page_candidates(progress["acceptedPageSnapshot"], expected_run_id=context.claim.run_id,
        plan=context.plan, window=context.window, limits=context.limits)
    failed = {
        (g.group.source_operation, g.group.query_type) for g in candidates.groups if g.normalization_recovery_required
    }
    sources = {(g["sourceOperation"], g["queryType"]): g for g in source_failures}
    reports = []
    all_complete = True
    for group in coverage["groups"]:
        identity = (group["sourceOperation"], group["queryType"])
        complete = group["queryProof"] == group["normalization"] == "COMPLETE"
        all_complete = all_complete and complete
        if complete:
            continue
        if identity in sources:
            reports.append(sources[identity])
        elif group["queryProof"] == "COMPLETE" and group["normalization"] == "INVALID" and identity in failed:
            reports.append(
                {
                    "sourceOperation": group["sourceOperation"],
                    "queryType": group["queryType"],
                    "failureKind": "NORMALIZATION_FAILED",
                }
            )
        elif "INVALID" not in (group["queryProof"], group["normalization"]):
            # 원천 소진 그룹 때문에 전체 PENDING이더라도 나머지 접수 그룹의 정규화를 기다린다.
            return None
    if all_complete:
        require(coverage_readiness(data, collection_run_id=context.claim.run_id, plan=context.plan,
            window=context.window, poll_number=1, max_polls=300))
        return build_report(context, succeeded=True)
    return build_report(context, failures=reports)
