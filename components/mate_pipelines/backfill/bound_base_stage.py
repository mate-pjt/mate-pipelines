"""초기 기초금액과 A값을 서버 선택 순서대로 수집하고 원문 처리와 단계 완료를 구분한다."""

from mate_pipelines.backend.client import TERMINAL_OPERATION_STATUSES
from mate_pipelines.backfill import bound_detail_client
from mate_pipelines.backfill.bound_contract import require
from mate_pipelines.backfill.bound_initial_base_page import collect_bound_initial_base_page
from mate_pipelines.backfill.bound_initial_target_client import create_bound_initial_targets
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.backfill.bound_restriction_stage import _failure, _state
from mate_pipelines.backfill.bound_target_client import report_bound_target_failure
from mate_pipelines.nara.client import NaraApiError


class _SourceFailure(RuntimeError):
    """원천 재시도 소진만 표시하며 접수 응답 유실과 구분한다."""


def _collect_phase(*, marker, context, runtime, lease, collect_with_retry):
    """중복 marker의 원천을 다시 조회하지 않고 최초 선택의 원천 실패만 개별 기록한다."""
    require(marker["blockedNoticeCount"] == 0)
    if marker["duplicate"]:
        return

    def source_retry(call):
        """fetch 경계 안의 최종 실패만 원천 실패로 표시하고 lease 중단은 전파한다."""
        from mate_pipelines.backfill.bound_execution import SourceRetriesExhausted
        try:
            return collect_with_retry(call)
        except BoundExecutionStopped:
            raise
        except (NaraApiError, SourceRetriesExhausted):
            raise _SourceFailure("Bound base source failed") from None

    for target in marker["targets"]:
        lease.check()
        try:
            collect_bound_initial_base_page(context=context, runtime=runtime, target=target,
                assert_claim_active=lease.check, collect_with_retry=source_retry)
        except _SourceFailure:
            lease.check()
            report_bound_target_failure(context=context, runtime=runtime, operation="BASE_AMOUNT", target=target)


def _wait(*, context, runtime, lease, final_markers=None):
    """처리 중 원문이 사라질 때까지 기다리며 최종 단계는 두 marker와 대상 집합까지 검산한다."""
    for poll in range(300):
        lease.check()
        ready = bound_detail_client.fetch_bound_operation_readiness(runtime.backend_base_url,
            context=context, operation="BASE_AMOUNT", auth_token=runtime.auth_token)
        if ready["pendingPayloadCount"] == 0:
            if final_markers is None:
                # A 선택 API가 BASE target별 원문 도착·최종 job 상태를 별도로 검산한다.
                return ready
            selected = sum(marker["selectedTargetCount"] for marker in final_markers)
            summary = ready.get("targetSummary")
            require(summary is not None and summary["selectedTargetCount"] == selected
                and summary["missingTargetCount"] == 0)
            if selected == 0:
                require(ready["sourcePayloadCount"] == 0)
            if ready["readyToComplete"]:
                return ready
        if poll < 299:
            lease.pause(5)
    raise RuntimeError("Bound base worker evidence is incomplete")


def execute_bound_base_stage(*, context, runtime, notices, lease, collect_with_retry):
    """BASE 처리 후 A 적용 대상을 선택하며 불명 재개는 해당 단계만 검토 필요로 종료한다."""
    lease.check()
    status = _state(lease.reconcile(), "BASE_AMOUNT")
    if status in TERMINAL_OPERATION_STATUSES:
        return {"operation": "BASE_AMOUNT", "operationStatus": status}
    require(status in {"PENDING", "RUNNING"})
    try:
        lease.check()
        base = create_bound_initial_targets(runtime.backend_base_url, context=context, phase="BASE_AMOUNT",
            notices=notices, auth_token=runtime.auth_token)
        _collect_phase(
            marker=base, context=context, runtime=runtime, lease=lease, collect_with_retry=collect_with_retry
        )
        _wait(context=context, runtime=runtime, lease=lease)
        lease.check()
        a_value = create_bound_initial_targets(runtime.backend_base_url, context=context, phase="A_VALUE",
            notices=notices, auth_token=runtime.auth_token)
        _collect_phase(
            marker=a_value, context=context, runtime=runtime, lease=lease, collect_with_retry=collect_with_retry
        )
        _wait(context=context, runtime=runtime, lease=lease, final_markers=(base, a_value))
        lease.check()
        return bound_detail_client.complete_bound_operation(runtime.backend_base_url,
            context=context, operation="BASE_AMOUNT", auth_token=runtime.auth_token)
    except BoundExecutionStopped:
        raise
    except Exception:
        return _failure(context=context, runtime=runtime, operation="BASE_AMOUNT", lease=lease,
            code="BOUND_DETAIL_EVIDENCE_UNCONFIRMED")
