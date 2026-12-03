"""기존 구매 대상 snapshot과 정상화 결과를 같은 범위 단계로 조정한다."""

from mate_pipelines.backend.client import TERMINAL_OPERATION_STATUSES
from mate_pipelines.backfill import bound_detail_client, bound_target_client
from mate_pipelines.backfill.bound_contract import require
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.backfill.bound_purchase_pages import BoundPurchaseSourceFailure, collect_bound_purchase_pages
from mate_pipelines.backfill.bound_restriction_stage import _failure, _state


def execute_bound_purchase_stage(*, context, runtime, notices, lease, collect_with_retry):
    """기존 target만 수집하고 중복 marker의 미확정 원문을 다시 조회해 전체 접수로 만들지 않는다."""
    lease.check()
    status = _state(lease.reconcile(), "PURCHASE_ITEM")
    if status in TERMINAL_OPERATION_STATUSES:
        return {"operation": "PURCHASE_ITEM", "operationStatus": status}
    require(status in {"PENDING", "RUNNING"})
    try:
        lease.check()
        marker = bound_target_client.create_bound_target_snapshot(
            context=context, runtime=runtime, operation="PURCHASE_ITEM"
        )
        lease.check()
        targets = bound_target_client.fetch_bound_purchase_targets(context=context, runtime=runtime)
        require(not marker["duplicate"] or not targets)
        if not marker["duplicate"]:
            require(len(targets) == marker["selectedTargetCount"])
        frozen = {notice["bidNoticeId"]: notice for notice in notices}
        for target in targets:
            notice = frozen.get(target["bidNoticeId"])
            require(
                notice is not None
                and all(target[key] == notice[key] for key in ("bidNtceNo", "bidNtceOrd", "businessType"))
            )
            lease.check()
            try:
                collect_bound_purchase_pages(context=context, runtime=runtime, target=target,
                    lease=lease, collect_with_retry=collect_with_retry)
            except BoundPurchaseSourceFailure:
                lease.check()
                bound_target_client.report_bound_target_failure(context=context, runtime=runtime,
                    operation="PURCHASE_ITEM", target=target)
        for poll in range(300):
            lease.check()
            ready = bound_detail_client.fetch_bound_operation_readiness(runtime.backend_base_url,
                context=context, operation="PURCHASE_ITEM", auth_token=runtime.auth_token)
            if ready["readyToComplete"]:
                lease.check()
                return bound_detail_client.complete_bound_operation(runtime.backend_base_url,
                    context=context, operation="PURCHASE_ITEM", auth_token=runtime.auth_token)
            if poll < 299:
                lease.pause(5)
    except BoundExecutionStopped:
        raise
    except Exception:  # noqa: S110 - 확인 불가는 아래 실패 처리로 넘긴다
        pass
    return _failure(context=context, runtime=runtime, operation="PURCHASE_ITEM", lease=lease,
        code="BOUND_DETAIL_EVIDENCE_UNCONFIRMED")
