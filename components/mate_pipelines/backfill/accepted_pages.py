"""접수 snapshot을 검산해 후속 조정에 사용할 누락 후보만 계산한다."""

import re
from dataclasses import dataclass
from datetime import datetime

from mate_pipelines.backfill.planning import SUPPORTED_GROUPS, BackfillGroup, BackfillPlan, BackfillWindow
from mate_pipelines.backfill.window_execution import WindowExecutionLimits

OPERATION_STATUSES = frozenset({"PENDING", "RUNNING", "COMPLETED", "PARTIALLY_FAILED", "FAILED", "SKIPPED", "ABORTED"})
NORMALIZATION_STATUSES = frozenset(
    {"RECEIVED", "PROCESSING", "RETRY_WAIT", "PROCESSED", "PARTIALLY_PROCESSED", "FAILED"}
)


@dataclass(frozen=True, slots=True)
class AcceptedPage:
    """원문 없이 접수 페이지의 건수와 정규화 상태를 보존한다."""

    page_no: int
    total_count: int
    item_count: int
    normalization_status: str


@dataclass(frozen=True, slots=True)
class GroupPageCandidates:
    """미확인 total과 0건을 구분하고 접수 실패의 별도 복구 필요를 보존한다."""

    group: BackfillGroup
    known_total: int | None
    accepted_pages: tuple[AcceptedPage, ...]
    missing_candidates: tuple[int, ...]
    normalization_recovery_required: bool


@dataclass(frozen=True, slots=True)
class AcceptedPageCandidates:
    """실행권·완료 판단 없이 원래 상태와 후속 조정용 후보를 담는다."""

    run_id: int
    operation_status: str
    groups: tuple[GroupPageCandidates, ...]
    minimum_total_pages: int
    known_total_items: int
    follow_up_reconciliation_required: bool = True


def _integer(value: object, minimum: int, maximum: int) -> int:
    """불리언이나 숫자 문자열을 접수 증거의 정수로 변환하지 않는다."""
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("accepted snapshot integer is invalid")
    return value


def _object(value: object, fields: set[str]) -> dict:
    """현재 snapshot 계약 밖의 원문이나 누락 필드를 묵인하지 않는다."""
    if not isinstance(value, dict) or set(value) != fields:
        raise ValueError("accepted snapshot fields are invalid")
    return value


def _group(value: object) -> BackfillGroup:
    """지원되는 source/query 조합만 계획과 비교한다."""
    value = _object(value, {"sourceOperation", "queryType"})
    if not all(isinstance(item, str) for item in value.values()):
        raise ValueError("accepted snapshot group is invalid")
    group = BackfillGroup(value["sourceOperation"], value["queryType"])
    if group not in SUPPORTED_GROUPS:
        raise ValueError("accepted snapshot group is unsupported")
    return group


def _instant(value: object) -> datetime:
    """시간대가 있는 분 경계를 비교하며 임의 문자열이나 절삭을 허용하지 않는다."""
    if not isinstance(value, str) or re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:00(?:\.0{1,9})?(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])", value,
    ) is None:
        raise ValueError("accepted snapshot timestamp is invalid")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None or parsed.second or parsed.microsecond:
        raise ValueError("accepted snapshot timestamp is invalid")
    return parsed


def plan_missing_page_candidates(
    snapshot: object, *, expected_run_id: int, plan: BackfillPlan,
    window: BackfillWindow, limits: WindowExecutionLimits,
) -> AcceptedPageCandidates:
    """불변 계획과 접수 증거를 검산한 뒤 상한 안의 누락 후보를 반환한다.

    expected_run_id의 실제 attempt 연결 진위는 후속 호출자가 보장해야 한다.
    부재는 현재 snapshot에서 미접수라는 뜻일 뿐 이전 HTTP 종료나 재호출 허가가 아니다.
    실제 재개는 별도 claim·유한 조정·fence·deadline 계약이 필요하다. 이 함수는
    decoded 구조만 제한하며 8MiB raw-byte 제한은 후속 HTTP transport 책임이다.
    """
    _integer(expected_run_id, 1, 2**63 - 1)
    if (
        not isinstance(plan, BackfillPlan)
        or window not in plan.windows
        or not isinstance(limits, WindowExecutionLimits)
    ):
        raise ValueError("candidate plan inputs are invalid")
    _integer(plan.page_size, 1, 1000)
    _integer(plan.limits.max_pages_per_group, 1, 10_000)
    if (
        not 1 <= len(plan.groups) <= 6
        or len(set(plan.groups)) != len(plan.groups)
        or any(g not in SUPPORTED_GROUPS for g in plan.groups)
    ):
        raise ValueError("candidate plan groups are invalid")
    snapshot = _object(snapshot, {"runId", "coveragePlan", "operationStatus", "groups"})
    if _integer(snapshot["runId"], 1, 2**63 - 1) != expected_run_id:
        raise ValueError("accepted snapshot run mismatch")
    status = snapshot["operationStatus"]
    if not isinstance(status, str) or status not in OPERATION_STATUSES:
        raise ValueError("accepted snapshot operation status is unsupported")
    stored = _object(
        snapshot["coveragePlan"], {"version", "windowStart", "windowEndExclusive", "pageSize", "expectedGroups"}
    )
    if (_integer(stored["version"], 1, 1) != 1
            or _integer(stored["pageSize"], 1, 1000) != plan.page_size
            or _instant(stored["windowStart"]) != window.start
            or _instant(stored["windowEndExclusive"]) != window.end_exclusive):
        raise ValueError("accepted snapshot plan mismatch")
    expected = stored["expectedGroups"]
    if not isinstance(expected, list) or len(expected) != len(plan.groups):
        raise ValueError("accepted snapshot expected groups mismatch")
    identities = tuple(_group(group) for group in expected)
    if len(set(identities)) != len(identities) or set(identities) != set(plan.groups):
        raise ValueError("accepted snapshot expected groups mismatch")
    if identities != tuple(sorted(identities, key=lambda group: (group.source_operation, group.query_type))):
        raise ValueError("accepted snapshot expected group order is invalid")
    groups = snapshot["groups"]
    if not isinstance(groups, list) or len(groups) != len(plan.groups):
        raise ValueError("accepted snapshot groups mismatch")
    results = []
    seen = set()
    total_pages = total_items = 0
    previous_group = None
    for entry in groups:
        entry = _object(entry, {"group", "pages"})
        group = _group(entry["group"])
        order = (group.source_operation, group.query_type)
        if group not in plan.groups or group in seen or previous_group is not None and order <= previous_group:
            raise ValueError("accepted snapshot group order or identity is invalid")
        seen.add(group)
        previous_group = order
        pages = entry["pages"]
        if not isinstance(pages, list) or len(pages) > 10_000:
            raise ValueError("accepted snapshot page bounds exceeded")
        accepted = []
        known_total = None
        last_page = 0
        recovery = False
        for page in pages:
            page = _object(page, {"pageNo", "totalCount", "itemCount", "normalizationStatus"})
            number = _integer(page["pageNo"], 1, plan.limits.max_pages_per_group)
            total = _integer(page["totalCount"], 0, 2**63 - 1)
            count = _integer(page["itemCount"], 0, plan.page_size)
            state = page["normalizationStatus"]
            if not isinstance(state, str) or state not in NORMALIZATION_STATUSES:
                raise ValueError("accepted snapshot normalization status is unsupported")
            if number <= last_page or known_total is not None and total != known_total:
                raise ValueError("accepted snapshot duplicate/order/count drift")
            page_count = len(plan.page_numbers(total))
            if number > page_count or count != min(plan.page_size, max(0, total - (number - 1) * plan.page_size)):
                raise ValueError("accepted snapshot page count is inconsistent")
            last_page, known_total = number, total
            recovery = recovery or state in {"FAILED", "PARTIALLY_PROCESSED"}
            accepted.append(AcceptedPage(number, total, count, state))
        count = 1 if known_total is None else len(plan.page_numbers(known_total))
        total_pages += count
        total_items += 0 if known_total is None else known_total
        if total_pages > limits.max_total_pages or total_items > limits.max_total_items:
            raise ValueError("accepted snapshot aggregate limit exceeded")
        received = {page.page_no for page in accepted}
        results.append(GroupPageCandidates(group, known_total, tuple(accepted),
                                          tuple(n for n in range(1, count + 1) if n not in received), recovery))
    return AcceptedPageCandidates(expected_run_id, status, tuple(results), total_pages, total_items)
