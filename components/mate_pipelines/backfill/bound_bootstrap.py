"""명시된 세 identity와 인증된 서버 준비 계획으로만 bound 문맥을 만든다."""

from datetime import datetime

from mate_pipelines.backfill.bound_contract import (
    BoundContext,
    ClaimExpectation,
    fields,
    long_string,
    read_profile,
    require,
    validate_progress_response,
)
from mate_pipelines.backfill.planning import BackfillGroup, PlanningLimits, plan_range
from mate_pipelines.backfill.window_execution import WindowExecutionLimits


def bound_identity(conf: object, dag_run_id: str) -> dict | None:
    """예약된 실행이나 일부 bound 입력은 legacy로 우회하지 않고 정확히 검산한다."""
    require(type(conf) is dict and type(dag_run_id) is str)
    keys = {"requestId", "targetId", "attemptId"}
    if not keys.intersection(conf) and not dag_run_id.startswith("mate_range_attempt_"):
        return None
    require(set(conf) == keys)
    for value in conf.values():
        long_string(value)
    require(dag_run_id == f"mate_range_attempt_{conf['attemptId']}")
    return dict(conf)


def bootstrap_context(data: dict, *, identity: dict, dag_run_id: str) -> BoundContext:
    """서버 계획을 유한 단일 window로 검산하고 실제 dagRunId·최초 worker identity를 고정한다."""
    require(bound_identity(identity, dag_run_id) == identity and type(data) is dict)
    for key, value in identity.items():
        require(data.get(key) == value)
    require(data.get("dagRunId") == dag_run_id)
    stored = fields(data.get("coveragePlan"), "version windowStart windowEndExclusive pageSize expectedGroups")
    require(type(stored["expectedGroups"]) is list and 1 <= len(stored["expectedGroups"]) <= 6)
    groups = [fields(value, "sourceOperation queryType") for value in stored["expectedGroups"]]
    try:
        start = datetime.fromisoformat(stored["windowStart"])
        end = datetime.fromisoformat(stored["windowEndExclusive"])
        plan = plan_range(start, end, request_id=identity["requestId"], attempt_id=identity["attemptId"],
            page_size=stored["pageSize"], limits=PlanningLimits(1, 1, 1000, 10000),
            eligible_end_exclusive=end, groups=[BackfillGroup(g["sourceOperation"], g["queryType"]) for g in groups])
        profile, operations = read_profile(data, plan)
        context = BoundContext(identity["requestId"], identity["targetId"], identity["attemptId"],
            data["attemptNumber"], dag_run_id, "execute_bound_attempt", -1,
            data["preparedAt"], data["queueDeadlineAt"], plan, plan.windows[0], WindowExecutionLimits(60000, 100000),
            collection_profile=profile, expected_operations=operations)
        validate_progress_response(data, context)
    except (ValueError, TypeError, KeyError):
        require(False)
    return context


def claim_expectation(data: dict) -> ClaimExpectation:
    """검산을 마친 claim 원값을 보존하며 현재 갱신 lease를 최초 lease로 바꾸지 않는다."""
    claim = data["claim"]
    return ClaimExpectation(data["runId"], claim["generation"], claim["claimedAt"],
                            claim["leaseExpiresAt"], claim["processingDeadlineAt"])
