"""목록 근거 이후의 고정 상세 단계를 조정하며 개별 실패와 전체 성공을 구별한다."""

from mate_pipelines.backend.client import TERMINAL_OPERATION_STATUSES
from mate_pipelines.backfill.bound_contract import require, validate_operation_states
from mate_pipelines.backfill.bound_detail_client import complete_bound_operation
from mate_pipelines.backfill.bound_notice_client import fetch_bound_notice_page
from mate_pipelines.backfill.bound_restriction_stage import execute_bound_restriction_stage
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped


def _states(context, lease):
    """실제 등록 단계만 읽어 복원하며 접수나 로컬 실행 결과를 DB 완료로 바꾸지 않는다."""
    lease.check()
    progress = lease.reconcile()
    validate_operation_states(progress, context)
    return {state["operation"]: state["status"] for state in progress["operationStates"]}


def _notices(context, runtime, lease):
    """동결된 공고 집합만 cursor로 읽고 반복·중복·전체 상한 위반은 원천 호출 전에 닫는다."""
    rows, seen, after = [], set(), None
    while True:
        lease.check()
        page = fetch_bound_notice_page(runtime.backend_base_url, context=context,
            after_bid_notice_id=after, auth_token=runtime.auth_token)
        for notice in page["notices"]:
            key = (notice["bidNtceNo"], notice["bidNtceOrd"])
            require(key not in seen)
            seen.add(key)
        rows.extend(page["notices"])
        require(len(rows) <= context.limits.max_total_items)
        if not page["hasNext"]:
            return rows
        require(after is None or page["nextAfterBidNoticeId"] > after)
        after = page["nextAfterBidNoticeId"]


def execute_bound_details(*, context, runtime, lease, collect_with_retry, execute_target_stage):
    """목록 readiness 성공을 확인한 호출자 아래에서 고정 상세 순서를 실행하고 실제 전 단계 완료만 성공으로 반환한다.

    대상형 단계는 기존 typed collector/target 계약을 소유한 driver에 맡긴다. 미공개·정상빈·부분 실패를
    조정자가 재분류하지 않으며 한 단계의 이미 확정된 실패는 나머지 독립 상세 수집을 막지 않는다.
    """
    require(context.collection_profile == "LIST_WITH_DETAILS" and callable(execute_target_stage))
    states = _states(context, lease)
    if states["BID_NOTICE_LIST"] not in TERMINAL_OPERATION_STATUSES:
        lease.check()
        try:
            result = complete_bound_operation(runtime.backend_base_url, context=context,
                operation="BID_NOTICE_LIST", auth_token=runtime.auth_token)
        except BoundExecutionStopped:
            raise
        except Exception:
            # 동일 완료의 응답만 유실됐다면 실제 DB 완료를 읽어 이어가며 목록을 다시 수집하지 않는다.
            if _states(context, lease)["BID_NOTICE_LIST"] != "COMPLETED":
                raise
        else:
            if result["operationStatus"] != "COMPLETED":
                return False
    elif states["BID_NOTICE_LIST"] != "COMPLETED":
        return False
    notices = _notices(context, runtime, lease)
    for operation in context.expected_operations[1:]:
        states = _states(context, lease)
        if states[operation] in TERMINAL_OPERATION_STATUSES:
            continue
        if operation in {"LICENSE_LIMIT", "PARTICIPATION_REGION"}:
            execute_bound_restriction_stage(context=context, runtime=runtime, operation=operation,
                notices=notices, lease=lease, collect_with_retry=collect_with_retry)
        else:
            require(operation in {"BASE_AMOUNT", "PURCHASE_ITEM", "BID_RESULT"})
            execute_target_stage(context=context, runtime=runtime, operation=operation,
                notices=notices, lease=lease, collect_with_retry=collect_with_retry)
    return all(status == "COMPLETED" for status in _states(context, lease).values())
