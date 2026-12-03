"""범위 시도의 HTTP 증거를 호출자 문맥과 대조하며 쓰기 권한을 만들지 않는다."""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.accepted_pages import plan_missing_page_candidates
from mate_pipelines.backfill.claim_key import build_claim_key
from mate_pipelines.backfill.planning import BackfillPlan, BackfillWindow
from mate_pipelines.backfill.renewal_key import build_renewal_key
from mate_pipelines.backfill.window_execution import WindowExecutionLimits
from mate_pipelines.nara.bid_notice_sources import BID_NOTICE_SOURCE_CONFIGS

LONG_MAX = 2**63 - 1
CLAIM_VALIDITIES = {"NOT_CLAIMED", "VALID", "LEASE_EXPIRED", "PROCESSING_DEADLINE_EXCEEDED"}
RENEW_VALIDITIES = {"VALID", "LEASE_EXPIRED", "HARD_DEADLINE", "RESET", "INACTIVE"}
PROGRESS_VALIDITIES = RENEW_VALIDITIES | {"NOT_CLAIMED"}


def require(condition: bool) -> None:
    """응답이나 비밀값 없이 모순된 wire 계약을 같은 안전한 오류로 닫는다."""
    if not condition:
        raise BackendCollectionRunError("Backend range response contract mismatch")


def fields(value: object, names: str) -> dict:
    """명시 null과 키 누락을 구별하고 모르는 필드를 묵인하지 않는다."""
    require(type(value) is dict and set(value) == set(names.split()))
    return value


def long_string(value: object, *, zero: bool = False) -> int:
    """Long identity의 문자열 표현을 숫자 강제 변환 없이 검산한다."""
    require(type(value) is str and re.fullmatch(r"0|[1-9][0-9]{0,18}", value) is not None)
    number = int(value)
    require((0 if zero else 1) <= number <= LONG_MAX)
    return number


def number(value: object, maximum: int = LONG_MAX) -> int:
    """기존 runId와 attemptNumber만 정확한 양의 JSON 정수로 받는다."""
    require(type(value) is int and 1 <= value <= maximum)
    return value


def uuid_string(value: object) -> str:
    """서버가 출력하는 표준 소문자 UUID만 identity로 비교한다."""
    require(type(value) is str and len(value) == 36)
    try:
        require(str(UUID(value)) == value)
    except ValueError:
        require(False)
    return value


def instant_ns(value: object) -> int:
    """UTC Instant의 나노초를 절삭하지 않고 정수로 비교한다.

    원래 문자열은 응답에 그대로 남긴다. 날짜만 표준 datetime으로 검산하고
    Java Instant의 0/3/6/9자리 소수는 별도로 정수 나노초에 합산한다.
    """
    require(type(value) is str)
    match = re.fullmatch(
        r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]{3}|[0-9]{6}|[0-9]{9}))?Z", value
    )
    require(match is not None)
    try:
        stamp = datetime.strptime(match[1], "%Y-%m-%dT%H:%M:%S").replace(tzinfo=UTC)
    except ValueError:
        require(False)
    delta = stamp - datetime(1970, 1, 1, tzinfo=UTC)
    return (delta.days * 86400 + delta.seconds) * 10**9 + int((match[2] or "").ljust(9, "0"))


@dataclass(frozen=True, slots=True)
class ClaimExpectation:
    """이미 검산해 보유한 최초 claim 원값으로 replay의 불변 연결을 대조한다."""

    run_id: int
    generation: str
    claimed_at: str
    lease_expires_at: str
    processing_deadline_at: str


@dataclass(frozen=True, slots=True)
class BoundContext:
    """서버가 발급한 대상과 최초 claim 소유 task의 고정 입력을 호출자가 제공한다."""

    request_id: str
    target_id: str
    attempt_id: str
    attempt_number: int
    dag_run_id: str
    logical_task_id: str
    map_index: int
    prepared_at: str
    queue_deadline_at: str
    plan: BackfillPlan
    window: BackfillWindow
    limits: WindowExecutionLimits
    claim: ClaimExpectation | None = None
    collection_profile: str = "LIST_ONLY"
    expected_operations: tuple[str, ...] = ("BID_NOTICE_LIST",)

    def claim_key(self) -> str:
        """downstream의 현재 task ID 대신 최초 소유자의 동일 claim key를 복원한다."""
        return build_claim_key(
            dag_run_id=self.dag_run_id, logical_task_id=self.logical_task_id, map_index=self.map_index
        )


def validate_context(context: BoundContext) -> None:
    """명시적 소비자 identity와 계획 없이 응답을 입양하거나 요청하지 않는다."""
    require(type(context) is BoundContext)
    for value in (context.request_id, context.target_id, context.attempt_id):
        long_string(value)
    number(context.attempt_number, 2**31 - 1)
    context.claim_key()
    require(instant_ns(context.prepared_at) < instant_ns(context.queue_deadline_at))
    require(isinstance(context.plan, BackfillPlan) and context.window in context.plan.windows)
    require(isinstance(context.limits, WindowExecutionLimits))
    require(type(context.expected_operations) is tuple
            and context.expected_operations == profile_operations(context.collection_profile, context.plan))
    if context.claim is not None:
        require(type(context.claim) is ClaimExpectation)
        number(context.claim.run_id)
        long_string(context.claim.generation)
        require(instant_ns(context.prepared_at) <= instant_ns(context.claim.claimed_at)
                < instant_ns(context.claim.lease_expires_at) <= instant_ns(context.claim.processing_deadline_at))


def profile_operations(profile: object, plan: BackfillPlan) -> tuple[str, ...]:
    """서버 프로필의 고정 단계 순서를 선택 업무와 대조하며 미지원 상세 단계를 추정하지 않는다."""
    require(type(profile) is str and profile in {"LIST_ONLY", "LIST_WITH_DETAILS"})
    if profile == "LIST_ONLY":
        return ("BID_NOTICE_LIST",)
    sources = {source.source_operation: source.business_type.value for source in BID_NOTICE_SOURCE_CONFIGS}
    require(bool(plan.groups) and all(group.source_operation in sources for group in plan.groups))
    operations = ["BID_NOTICE_LIST", "LICENSE_LIMIT", "PARTICIPATION_REGION", "BASE_AMOUNT"]
    if any(sources[group.source_operation] in {"GOODS", "SERVICE"} for group in plan.groups):
        operations.append("PURCHASE_ITEM")
    return (*operations, "BID_RESULT")


def read_profile(data: dict, plan: BackfillPlan) -> tuple[str, tuple[str, ...]]:
    """두 새 필드가 모두 없는 구서버만 목록 전용으로 읽고 누락·순서·중복 모순은 거절한다."""
    present = {"collectionProfile", "expectedOperations"}.intersection(data)
    if not present:
        return "LIST_ONLY", ("BID_NOTICE_LIST",)
    require(present == {"collectionProfile", "expectedOperations"})
    operations = profile_operations(data["collectionProfile"], plan)
    require(type(data["expectedOperations"]) is list and data["expectedOperations"] == list(operations))
    return data["collectionProfile"], operations


def _profile_response_fields(data: object, names: str) -> dict:
    """명시된 프로필 확장 두 필드 외에는 기존 strict 응답 경계를 유지한다."""
    require(type(data) is dict)
    present = {"collectionProfile", "expectedOperations"}.intersection(data)
    require(not present or present == {"collectionProfile", "expectedOperations"})
    return fields(data, names + (" collectionProfile expectedOperations" if present else ""))


def validate_plan(value: object, context: BoundContext) -> None:
    """wire의 정렬된 불변 계획을 기존 순수 snapshot 검산기로 대조한다."""
    groups = [{"group": {"sourceOperation": g.source_operation, "queryType": g.query_type}, "pages": []}
              for g in sorted(context.plan.groups, key=lambda g: (g.source_operation, g.query_type))]
    try:
        plan_missing_page_candidates(
            {"runId": 1, "coveragePlan": value, "operationStatus": "PENDING", "groups": groups},
            expected_run_id=1,
            plan=context.plan,
            window=context.window,
            limits=context.limits,
        )
    except (ValueError, TypeError, KeyError):
        require(False)


def validate_common(data: dict, context: BoundContext) -> None:
    """응답의 준비 identity와 최초 시각을 기대 문맥에 고정한다."""
    validate_context(context)
    for name, expected in (
        ("requestId", context.request_id),
        ("targetId", context.target_id),
        ("attemptId", context.attempt_id),
    ):
        long_string(data[name])
        require(data[name] == expected)
    require(number(data["attemptNumber"], 2**31 - 1) == context.attempt_number)
    require(type(data["dagRunId"]) is str and data["dagRunId"] == context.dag_run_id)
    require(instant_ns(data["preparedAt"]) == instant_ns(context.prepared_at)
            and instant_ns(data["queueDeadlineAt"]) == instant_ns(context.queue_deadline_at)
            and instant_ns(data["asOf"]) >= instant_ns(context.prepared_at))
    validate_plan(data["coveragePlan"], context)
    require(read_profile(data, context.plan) == (context.collection_profile, context.expected_operations))


def validate_claim(data: dict, context: BoundContext, current_expiry: object) -> tuple[int, int]:
    """최초 claim과 가변 lease를 구분하고 run·key·generation·마감 관계를 검산한다."""
    run_id = number(data["runId"])
    claim = fields(data["claim"], "claimKey generation claimedAt leaseExpiresAt processingDeadlineAt")
    require(uuid_string(claim["claimKey"]) == context.claim_key())
    long_string(claim["generation"])
    claimed, initial, hard = (instant_ns(claim[k]) for k in ("claimedAt", "leaseExpiresAt", "processingDeadlineAt"))
    current = instant_ns(current_expiry)
    require(instant_ns(context.prepared_at) <= claimed < instant_ns(context.queue_deadline_at)
            and claimed < initial <= current <= hard and claimed <= instant_ns(data["asOf"]))
    if context.claim is not None:
        expected = context.claim
        require(run_id == expected.run_id and claim["generation"] == expected.generation
                and claimed == instant_ns(expected.claimed_at) and initial == instant_ns(expected.lease_expires_at)
                and hard == instant_ns(expected.processing_deadline_at))
    return current, hard


def validate_validity(value: object, *, as_of: int, current: int, hard: int, claim: bool = False) -> None:
    """서버의 시간 상태를 나노초 경계와 비교하되 예약·reset의 쓰기 권한은 추정하지 않는다."""
    require(type(value) is str and value in (CLAIM_VALIDITIES if claim else RENEW_VALIDITIES))
    if value in {"RESET", "INACTIVE"}:
        return
    expected = ("PROCESSING_DEADLINE_EXCEEDED" if claim else "HARD_DEADLINE") if as_of >= hard else (
        "LEASE_EXPIRED" if as_of >= current else "VALID")
    require(value == expected)


def validate_claim_response(data: object, context: BoundContext) -> dict:
    """claim의 실제 CLAIMED 연결만 검산하며 만료 replay도 새 허가로 바꾸지 않는다."""
    data = _profile_response_fields(
        data,
        "requestId targetId attemptId attemptNumber dagRunId coveragePlan attemptStatus runId preparedAt "
        "queueDeadlineAt claim claimValidity asOf currentLeaseExpiresAt",
    )
    validate_common(data, context)
    require(data["attemptStatus"] == "CLAIMED")
    current, hard = validate_claim(data, context, data["currentLeaseExpiresAt"])
    validate_validity(data["claimValidity"], as_of=instant_ns(data["asOf"]), current=current, hard=hard, claim=True)
    return data


def validate_operation_states(data: dict, context: BoundContext) -> None:
    """DB에 등록된 단계 순서만 복원하며 접수 건수로 단계 성공이나 재호출 허가를 추정하지 않는다."""
    if "operationStates" not in data:
        require(context.collection_profile == "LIST_ONLY")
        return
    states = data["operationStates"]
    if data["runId"] is None:
        require(states is None)
        return
    require(type(states) is list and len(states) == len(context.expected_operations))
    statuses = {"PENDING", "RUNNING", "COMPLETED", "PARTIALLY_FAILED", "FAILED", "SKIPPED", "ABORTED"}
    for state, operation in zip(states, context.expected_operations, strict=True):
        fields(state, "operation status")
        require(state["operation"] == operation and type(state["status"]) is str and state["status"] in statuses)


def validate_progress_response(data: object, context: BoundContext) -> dict:
    """조회 사실만 반환하며 빈 접수·과거 포인터를 새 실행 허가로 해석하지 않는다."""
    require(type(data) is dict)
    state_field = " operationStates" if "operationStates" in data else ""
    data = _profile_response_fields(
        data,
        "requestId targetId attemptId attemptNumber dagRunId attemptStatus targetStatus isCurrentAttempt coveragePlan "
        "preparedAt queueDeadlineAt runId claim lease currentValidity asOf acceptedPageSnapshot"
        + state_field,
    )
    validate_common(data, context)
    validate_operation_states(data, context)
    require(
        type(data["isCurrentAttempt"]) is bool
        and data["targetStatus"] in ("QUEUED", "RUNNING", "RETRY_WAIT", "SUCCEEDED", "NEEDS_REVIEW")
    )
    require(type(data["currentValidity"]) is str and data["currentValidity"] in PROGRESS_VALIDITIES)
    if data["attemptStatus"] == "PREPARED":
        require(context.claim is None and data["currentValidity"] == "NOT_CLAIMED"
                and all(data[k] is None for k in ("runId", "claim", "lease", "acceptedPageSnapshot")))
        return data
    require(data["attemptStatus"] == "CLAIMED")
    lease = fields(
        data["lease"], "currentLeaseExpiresAt lastRenewalSequence lastRenewalKey lastRenewedAt nextRenewalSequence"
    )
    current, hard = validate_claim(data, context, lease["currentLeaseExpiresAt"])
    claim = data["claim"]
    last = long_string(lease["lastRenewalSequence"], zero=True)
    if last == LONG_MAX:
        require(lease["nextRenewalSequence"] is None)
    else:
        require(long_string(lease["nextRenewalSequence"]) == last + 1)
    if last == 0:
        require(lease["lastRenewalKey"] is None and lease["lastRenewedAt"] is None
                and current == instant_ns(claim["leaseExpiresAt"]))
    else:
        require(uuid_string(lease["lastRenewalKey"]) == build_renewal_key(attempt_id=long_string(context.attempt_id),
            generation=long_string(claim["generation"]), renewal_sequence=last))
        require(instant_ns(claim["claimedAt"]) <= instant_ns(lease["lastRenewedAt"]) <= instant_ns(data["asOf"])
                and instant_ns(lease["lastRenewedAt"]) < current)
    validate_validity(data["currentValidity"], as_of=instant_ns(data["asOf"]), current=current, hard=hard)
    if data["currentValidity"] == "VALID":
        require(data["isCurrentAttempt"] and data["targetStatus"] == "RUNNING")
    if not data["isCurrentAttempt"] or data["targetStatus"] != "RUNNING":
        require(data["currentValidity"] == "INACTIVE")
    try:
        plan_missing_page_candidates(data["acceptedPageSnapshot"], expected_run_id=data["runId"],
            plan=context.plan, window=context.window, limits=context.limits)
    except (ValueError, TypeError, KeyError):
        require(False)
    return data


def validate_renewal_response(data: object, context: BoundContext, sequence: str) -> dict:
    """마지막 갱신 원값과 현재 상태를 검산하며 replay를 쓰기 허가로 반환하지 않는다."""
    validate_context(context)
    require(context.claim is not None)
    data = fields(
        data,
        "attemptId generation renewalSequence renewalKey grantedAt grantedLeaseExpiresAt replay currentLeaseExpiresAt "
        "currentValidity asOf",
    )
    for name, expected in (
        ("attemptId", context.attempt_id),
        ("generation", context.claim.generation),
        ("renewalSequence", sequence),
    ):
        long_string(data[name])
        require(data[name] == expected)
    expected_key = build_renewal_key(
        attempt_id=long_string(context.attempt_id),
        generation=long_string(context.claim.generation),
        renewal_sequence=long_string(sequence),
    )
    require(uuid_string(data["renewalKey"]) == expected_key and type(data["replay"]) is bool)
    granted, expiry, current, as_of = (
        instant_ns(data[k]) for k in ("grantedAt", "grantedLeaseExpiresAt", "currentLeaseExpiresAt", "asOf")
    )
    hard = instant_ns(context.claim.processing_deadline_at)
    require(instant_ns(context.claim.claimed_at) <= granted <= as_of and granted < expiry
            and expiry == current and instant_ns(context.claim.lease_expires_at) <= current <= hard)
    validate_validity(data["currentValidity"], as_of=as_of, current=current, hard=hard)
    return data
