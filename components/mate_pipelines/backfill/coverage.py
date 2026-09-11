"""Backend V1 완료 근거를 순수 백필 계획과 대조한다."""

from datetime import datetime

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.planning import BackfillPlan, BackfillWindow


CHECKS = {"UNKNOWN", "PENDING", "COMPLETE", "INVALID"}


class CoverageUnsupportedError(BackendCollectionRunError):
    """구버전·비활성 Backend는 신규 백필의 완료 근거를 제공할 수 없다."""


class CoverageInvalidError(BackendCollectionRunError):
    """잘못된 원본·저장 증거는 같은 실행을 더 기다려도 성공하지 않는다."""


class CoverageReadinessTimeout(BackendCollectionRunError):
    """주입된 조회 횟수 상한에 도달한 대기는 실행 실패로 보고해야 한다."""


def build_coverage_request(plan: BackfillPlan, window: BackfillWindow) -> dict[str, object]:
    """계획에 속한 정확한 window·그룹·페이지 크기를 Backend V1 필드로 변환한다."""
    if window not in plan.windows:
        raise ValueError("window is not in this plan")
    if not 1 <= plan.page_size <= 1000:
        raise ValueError("coverage V1 page_size must be between 1 and 1000")
    return {
        "version": 1,
        "windowStart": window.start.isoformat(),
        "windowEndExclusive": window.end_exclusive.isoformat(),
        "pageSize": plan.page_size,
        "expectedGroups": [
            {"sourceOperation": group.source_operation, "queryType": group.query_type}
            for group in plan.groups
        ],
    }


def _count(value: object, *, nullable: bool = False) -> int | None:
    """미확인 건수와 실제 0건을 분리하고 부정확한 숫자 변환을 금지한다."""
    if value is None and nullable:
        return None
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise BackendCollectionRunError("Backend coverage count is invalid")
    return value


def _timestamp(value: object) -> datetime:
    """서버의 확인 시각은 시간대가 있는 값이어야 하며 로컬 시계로 대체하지 않는다."""
    try:
        parsed = datetime.fromisoformat(value) if isinstance(value, str) else None
        if parsed is None or parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError
    except ValueError:
        raise BackendCollectionRunError("Backend coverage timestamp is invalid") from None
    return parsed


def validate_coverage_run(
    response: dict[str, object], *, plan: BackfillPlan, window: BackfillWindow,
) -> dict[str, object]:
    """원본 호출 전에 Backend가 실제 수락한 불변 계획과 멱등 실행 키를 대조한다."""
    expected = build_coverage_request(plan, window)
    accepted = response.get("coveragePlan")
    if not isinstance(accepted, dict):
        raise CoverageUnsupportedError("Backend accepted coverage plan is unavailable")
    if (response.get("collectionRunKey") != window.run_key
            or _count(response.get("collectionRunId")) < 1):
        raise BackendCollectionRunError("Backend coverage run identity mismatch")
    if (type(accepted.get("version")) is not int or accepted["version"] != 1
            or type(accepted.get("pageSize")) is not int or accepted["pageSize"] != plan.page_size
            or _timestamp(accepted.get("windowStart")) != window.start
            or _timestamp(accepted.get("windowEndExclusive")) != window.end_exclusive):
        raise BackendCollectionRunError("Backend accepted coverage plan mismatch")
    groups = accepted.get("expectedGroups")
    if (not isinstance(groups, list) or len(groups) != len(plan.groups)
            or any(group not in groups for group in expected["expectedGroups"])):
        raise BackendCollectionRunError("Backend accepted coverage groups mismatch")
    return response


def coverage_is_verified(
    coverage: object,
    *,
    plan: BackfillPlan,
    window: BackfillWindow,
    require_persisted: bool = False,
) -> bool:
    """완료 증거와 정규화가 모두 끝난 정확한 그룹 집합만 인증 결과로 인정한다.

    PENDING은 False, INVALID와 미지원·모순 응답은 재시도 불가 오류다.
    verifiedAt은 operation 완료 시 저장되므로 readiness 단계에서는 null일 수 있다.
    """
    expected = build_coverage_request(plan, window)
    if not isinstance(coverage, dict) or coverage.get("status") == "LEGACY_UNVERIFIED":
        raise CoverageUnsupportedError("Backend coverage V1 is unavailable")
    status = coverage.get("status")
    if status == "INVALID":
        raise CoverageInvalidError("Backend coverage is invalid")
    if not isinstance(status, str) or status not in {"PENDING", "VERIFIED"}:
        raise BackendCollectionRunError("Backend coverage status is unsupported")
    _timestamp(coverage.get("checkedAt"))
    if coverage.get("verifiedAt") is not None:
        _timestamp(coverage["verifiedAt"])
    groups = coverage.get("groups")
    if not isinstance(groups, list) or len(groups) != len(plan.groups):
        raise BackendCollectionRunError("Backend coverage groups mismatch")
    identities = []
    complete = coverage.get("queryProof") == coverage.get("normalization") == "COMPLETE"
    for item in [coverage, *groups]:
        if not isinstance(item, dict):
            raise BackendCollectionRunError("Backend coverage group is invalid")
        for field in ("queryProof", "normalization"):
            if not isinstance(item.get(field), str) or item[field] not in CHECKS:
                raise BackendCollectionRunError("Backend coverage check is unsupported")
            if item[field] == "INVALID":
                raise CoverageInvalidError("Backend coverage check is invalid")
        if item.get("reason") is not None and not isinstance(item["reason"], str):
            raise BackendCollectionRunError("Backend coverage reason is invalid")
    for group in groups:
        identity = {"sourceOperation": group.get("sourceOperation"), "queryType": group.get("queryType")}
        if identity not in expected["expectedGroups"] or identity in identities:
            raise BackendCollectionRunError("Backend coverage groups mismatch")
        identities.append(identity)
        received = _count(group.get("receivedPageCount"))
        pages = _count(group.get("expectedPageCount"), nullable=True)
        total = _count(group.get("totalCount"), nullable=True)
        group_complete = group["queryProof"] == group["normalization"] == "COMPLETE"
        if group_complete:
            if total is None or pages is None or pages < 1 or received != pages:
                raise BackendCollectionRunError("Backend coverage complete page evidence is missing")
            try:
                planned_pages = len(plan.page_numbers(total))
            except ValueError:
                raise BackendCollectionRunError("Backend coverage page limit exceeded") from None
            if pages != planned_pages or group.get("reason") is not None:
                raise BackendCollectionRunError("Backend coverage complete page evidence is inconsistent")
        complete = complete and group_complete
    if status == "VERIFIED":
        if not complete or coverage.get("reason") is not None:
            raise BackendCollectionRunError("Backend coverage VERIFIED checks are incomplete")
        if require_persisted and coverage.get("verifiedAt") is None:
            raise BackendCollectionRunError("Backend coverage persisted verification is missing")
        return True
    return False


def coverage_readiness(
    response: dict[str, object],
    *,
    collection_run_id: int,
    plan: BackfillPlan,
    window: BackfillWindow,
    poll_number: int,
    max_polls: int,
) -> bool:
    """동일 실행의 증거·저장 결과를 함께 확인하고 유한 횟수 안에서만 대기한다.

    호출자는 동일 대기의 poll_number를 보존하며 False일 때만 다음 조회를 예약한다.
    이 함수는 HTTP 요청·sleep·새 복구 시도를 만들지 않는다.
    """
    if any(isinstance(value, bool) or not isinstance(value, int) or value < 1
           for value in (collection_run_id, poll_number, max_polls)):
        raise ValueError("run ID and polling bounds must be positive integers")
    if poll_number > max_polls:
        raise CoverageReadinessTimeout("Backend coverage readiness limit reached")
    if (type(response.get("collectionRunId")) is not int
            or response.get("collectionRunId") != collection_run_id
            or response.get("operation") != "BID_NOTICE_LIST"):
        raise BackendCollectionRunError("Backend coverage readiness identity mismatch")
    verified = coverage_is_verified(response.get("coverage"), plan=plan, window=window)
    ready = response.get("readyToComplete")
    if not isinstance(ready, bool):
        raise BackendCollectionRunError("Backend coverage readiness flag is invalid")
    counts = {field: _count(response.get(field)) for field in (
        "sourcePayloadCount", "pendingPayloadCount", "processedPayloadCount",
        "partiallyProcessedPayloadCount", "failedPayloadCount", "failedItemCount",
    )}
    if any(counts[field] for field in ("partiallyProcessedPayloadCount", "failedPayloadCount", "failedItemCount")):
        raise CoverageInvalidError("Backend coverage normalization failed")
    if verified:
        received = sum(group["receivedPageCount"] for group in response["coverage"]["groups"])
        if (not ready or counts["pendingPayloadCount"] != 0 or received < 1
                or counts["processedPayloadCount"] != received or counts["sourcePayloadCount"] != received):
            raise BackendCollectionRunError("Backend coverage storage readiness is inconsistent")
        return True
    if poll_number == max_polls:
        raise CoverageReadinessTimeout("Backend coverage readiness limit reached")
    return False
