"""기존 결과 SUMMARY 처리 뒤 detail marker와 대상 수집을 owner 단계로 연결한다."""

from mate_pipelines.backend.client import TERMINAL_OPERATION_STATUSES
from mate_pipelines.backfill import bound_detail_client, bound_target_client
from mate_pipelines.backfill.bound_contract import require
from mate_pipelines.backfill.bound_initial_target_client import create_bound_initial_targets
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.backfill.bound_restriction_stage import _failure, _state
from mate_pipelines.backfill.bound_result_pages import (
    BoundResultSourceFailure,
    collect_bound_result_pages,
    initial_summary_target,
)


def _collect(targets, *, context, runtime, lease, collect_with_retry):
    """선택된 기존 target만 수집하며 최종 원천 실패는 정확한 실패 page로 개별 기록한다."""
    for target in targets:
        lease.check()
        try:
            collect_bound_result_pages(context=context, runtime=runtime, target=target,
                assert_claim_active=lease.check, collect_with_retry=collect_with_retry)
        except BoundResultSourceFailure as error:
            lease.check()
            bound_target_client.report_bound_target_failure(context=context, runtime=runtime,
                operation="BID_RESULT", target=target, failed_page_no=error.page_no,
                error_type=error.error_type.value, retryable=error.retryable)


def _wait(*, context, runtime, lease, summary_only):
    """원문 worker와 target 상태를 함께 기다리며 detail marker 부재를 0건으로 추정하지 않는다."""
    for poll in range(300):
        lease.check()
        ready = bound_target_client.fetch_bound_result_readiness(context=context, runtime=runtime)
        stage = ready["bidResultStage"]
        if summary_only:
            summary = stage["summary"]
            if summary["targets"]["pendingTargetCount"] == 0 and summary["payloads"]["pendingPayloadCount"] == 0:
                require(stage["readyToFinalizeDetailTargets"] or stage["detailTargetsFinalized"])
                return ready
        elif ready["readyToComplete"]:
            return ready
        if poll < 299:
            lease.pause(5)
    raise RuntimeError("Bound result worker evidence is incomplete")


def _targets(*, context, runtime, lease):
    """기존 unresolved cursor의 대상들을 한 번 고정하고 중복이나 전체 상한을 거절한다."""
    targets, ids, after = [], set(), None
    while True:
        lease.check()
        page = bound_target_client.fetch_bound_result_targets(context=context, runtime=runtime, after_target_id=after)
        for target in page["targets"]:
            require(target["targetId"] not in ids)
            ids.add(target["targetId"])
            targets.append({**target, "collectionRunId": context.claim.run_id})
        require(len(targets) <= context.limits.max_total_items)
        if not page["hasNext"]:
            return targets
        cursor = page["nextAfterTargetId"]
        require(after is None or cursor > after)
        after = cursor


def execute_bound_result_stage(*, context, runtime, notices, lease, collect_with_retry):
    """초기 SUMMARY와 detail marker를 순서대로 처리하고 부분 접수 재개는 새 total과 섞지 않는다."""
    lease.check()
    status = _state(lease.reconcile(), "BID_RESULT")
    if status in TERMINAL_OPERATION_STATUSES:
        return {"operation": "BID_RESULT", "operationStatus": status}
    require(status in {"PENDING", "RUNNING"})
    try:
        lease.check()
        marker = create_bound_initial_targets(runtime.backend_base_url, context=context,
            phase="BID_RESULT_SUMMARY", notices=notices, auth_token=runtime.auth_token)
        require(marker["blockedNoticeCount"] == 0)
        if marker["duplicate"]:
            lease.check()
            ready = bound_target_client.fetch_bound_result_readiness(context=context, runtime=runtime)
            require(ready["bidResultStage"]["summary"]["targets"]["pendingTargetCount"] == 0)
        else:
            _collect([initial_summary_target(context, target) for target in marker["targets"]],
                context=context, runtime=runtime, lease=lease, collect_with_retry=collect_with_retry)
        _wait(context=context, runtime=runtime, lease=lease, summary_only=True)
        lease.check()
        detail = bound_target_client.create_bound_target_snapshot(
            context=context, runtime=runtime, operation="BID_RESULT"
        )
        targets = _targets(context=context, runtime=runtime, lease=lease)
        # unresolved에 부분 접수 target이 남을 수 있다. 중복 marker에서는 저장 페이지를 새 응답과 합치지 않는다.
        require(not detail["duplicate"] or not targets)
        _collect(targets, context=context, runtime=runtime, lease=lease, collect_with_retry=collect_with_retry)
        _wait(context=context, runtime=runtime, lease=lease, summary_only=False)
        lease.check()
        return bound_detail_client.complete_bound_operation(runtime.backend_base_url,
            context=context, operation="BID_RESULT", auth_token=runtime.auth_token)
    except BoundExecutionStopped:
        raise
    except Exception:
        return _failure(context=context, runtime=runtime, operation="BID_RESULT", lease=lease,
            code="BOUND_DETAIL_EVIDENCE_UNCONFIRMED")
