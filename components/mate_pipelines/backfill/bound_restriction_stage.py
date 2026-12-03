"""면허·지역의 접수, worker 대기, owner 단계 종료를 서로 다른 사실로 조정한다."""

from mate_pipelines.backend.client import TERMINAL_OPERATION_STATUSES
from mate_pipelines.backfill import bound_detail_client
from mate_pipelines.backfill.bound_contract import require
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.backfill.bound_restriction_execution import (
    RegionChangedScopeUnsupported,
    collect_bound_restrictions,
)


def _state(progress, operation):
    """검산된 progress의 해당 단계 상태만 사용하고 전체 run이나 접수 count로 대체하지 않는다."""
    states = progress.get("operationStates")
    require(type(states) is list)
    matches = [state for state in states if state["operation"] == operation]
    require(len(matches) == 1)
    return matches[0]["status"]


def _failure(*, context, runtime, operation, lease, code):
    """완료 응답 유실은 실제 상태부터 확인하고 원문·예외 대신 고정 단계 실패를 기록한다."""
    progress = lease.reconcile()
    status = _state(progress, operation)
    if status in TERMINAL_OPERATION_STATUSES:
        return {"operation": operation, "operationStatus": status}
    lease.check()
    return bound_detail_client.fail_bound_operation(runtime.backend_base_url, context=context,
        operation=operation, auth_token=runtime.auth_token, error_code=code)


def execute_bound_restriction_stage(*, context, runtime, operation, notices, lease, collect_with_retry):
    """완료 단계는 건너뛰고 정확 접수 집합이 없는 재개 단계만 실패로 닫아 나머지 상세를 보존한다."""
    require(operation in {"LICENSE_LIMIT", "PARTICIPATION_REGION"})
    lease.check()
    status = _state(lease.reconcile(), operation)
    if status in TERMINAL_OPERATION_STATUSES:
        return {"operation": operation, "operationStatus": status}
    require(status in {"PENDING", "RUNNING"})
    code = "BOUND_DETAIL_COLLECTION_FAILED"
    try:
        lease.check()
        ready = bound_detail_client.fetch_bound_operation_readiness(runtime.backend_base_url,
            context=context, operation=operation, auth_token=runtime.auth_token)
        if ready["sourcePayloadCount"] > 0:
            # 저장된 옛 페이지와 새로 조회한 total을 섞지 않는다. count만으로 전체 페이지 접수를 알 수 없다.
            code = "BOUND_DETAIL_EVIDENCE_UNCONFIRMED"
            raise RuntimeError("Bound detail page evidence is incomplete")
        collect_bound_restrictions(context=context, runtime=runtime, operation=operation, notices=notices,
            assert_claim_active=lease.check, collect_with_retry=collect_with_retry)
        for poll in range(300):
            lease.check()
            ready = bound_detail_client.fetch_bound_operation_readiness(runtime.backend_base_url,
                context=context, operation=operation, auth_token=runtime.auth_token)
            if ready["readyToComplete"]:
                lease.check()
                return bound_detail_client.complete_bound_operation(runtime.backend_base_url,
                    context=context, operation=operation, auth_token=runtime.auth_token)
            if poll < 299:
                lease.pause(5)
    except BoundExecutionStopped:
        raise
    except RegionChangedScopeUnsupported:
        code = "REGION_CHANGED_SCOPE_UNSUPPORTED"
    except Exception:  # noqa: S110 - 확인 불가는 아래 실패 처리로 넘긴다
        pass
    return _failure(context=context, runtime=runtime, operation=operation, lease=lease, code=code)
