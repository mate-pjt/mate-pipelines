"""승인된 단일 bound target만 재개하며 Backend가 다음 논리 시도를 소유한다."""

from dataclasses import replace
from time import monotonic

from mate_pipelines.backend.client import BackendIngestionError
from mate_pipelines.backfill import bound_client
from mate_pipelines.backfill.accepted_pages import plan_missing_page_candidates
from mate_pipelines.backfill.bound_bootstrap import bound_identity, claim_expectation
from mate_pipelines.backfill.bound_contract import require
from mate_pipelines.backfill.bound_detail_execution import execute_bound_details
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped, BoundLease
from mate_pipelines.backfill.bound_terminal import build_report, execution_result, progress_result, readiness_report
from mate_pipelines.backfill.page_runtime import sync_window_page
from mate_pipelines.nara.client import NaraApiError
from mate_pipelines.remote_errors import RemoteErrorType


def _execute_target_stage(*, operation, **kwargs):
    """프로필이 고정한 대상형 단계만 기존 typed driver로 전달한다."""
    from mate_pipelines.backfill.bound_base_stage import execute_bound_base_stage
    from mate_pipelines.backfill.bound_purchase_stage import execute_bound_purchase_stage
    from mate_pipelines.backfill.bound_result_stage import execute_bound_result_stage
    drivers = {"BASE_AMOUNT": execute_bound_base_stage, "PURCHASE_ITEM": execute_bound_purchase_stage,
        "BID_RESULT": execute_bound_result_stage}
    require(operation in drivers)
    return drivers[operation](**kwargs)


class SourceRetriesExhausted(RuntimeError):
    """실제 retryable 원천 호출 세 번이 모두 실패한 경우만 나타낸다."""

    def __init__(self, message="Source retry limit reached", *, error_type=RemoteErrorType.UNKNOWN_REMOTE_ERROR,
                 retryable=False):
        """고정 내부 메시지와 최종 원천 오류의 닫힌 분류만 보존하며 외부 메시지·원문·URL은 복사하지 않는다."""
        require(isinstance(error_type, RemoteErrorType) and type(retryable) is bool)
        super().__init__(message)
        self.error_type = error_type
        self.retryable = retryable


def collect_source_with_retry(call, lease):
    """원천 오류만 최대3회 반복하고 Backend·형식·한도 오류는 가산하지 않는다."""
    for attempt in range(3):
        lease.check()
        try:
            return call()
        except NaraApiError as error:
            if not error.retryable:
                raise
            if attempt == 2:
                raise SourceRetriesExhausted(error_type=error.error_type, retryable=error.retryable) from None
            lease.pause(attempt + 1)


def _candidates(progress, context):
    """모든 접수 상태를 건너뛰며 현재 snapshot을 신규 호출 허가 자체로 사용하지 않는다."""
    return plan_missing_page_candidates(progress["acceptedPageSnapshot"], expected_run_id=context.claim.run_id,
        plan=context.plan, window=context.window, limits=context.limits)


def _accepted(progress, context, group, page_no):
    """응답유실 뒤 같은 실제 페이지가 접수됐는지만 읽고 없는 것을 재호출 허가로 바꾸지 않는다."""
    return any(page.page_no == page_no for item in _candidates(progress, context).groups
               if item.group == group for page in item.accepted_pages)


def _reconcile_delivery(lease, context, group, page_no):
    """ingress 응답유실은 최대3회 읽기로 조정하고 미확인 원문을 다시 수집하지 않는다."""
    for _ in range(3):
        try:
            progress = lease.reconcile()
            ended = progress_result(progress, context)
            if ended or _accepted(progress, context, group, page_no):
                return progress, ended
        except Exception:
            continue
    raise BoundExecutionStopped("Backend page acceptance remains unconfirmed")


def _submit_terminal(report, *, context, runtime, lease):
    """동일 보고만 재전송하고 조회로 확인된 현재 종료는 추가 POST 없이 반환한다."""
    for _ in range(3):
        try:
            lease.check(final=True)
            response = bound_client.post_attempt_terminal(runtime.backend_base_url, context=context, report=report,
                timeout_seconds=10, auth_token=runtime.auth_token)
            return execution_result(context, response["targetStatus"], acknowledged=True)
        except Exception:
            try:
                progress = lease.reconcile()
                ended = progress_result(progress, context)
                if ended:
                    return ended
            except Exception:
                pass
    return execution_result(context, "UNCONFIRMED_UNACKNOWLEDGED")


def _collect_and_report(*, context, runtime, lease, progress, failures):
    """접수되지 않은 페이지만 처리하고 typed source 실패 외 원인은 미확인으로 종료한다."""
    owner = {"attemptId": context.attempt_id, "claimKey": context.claim_key(), "generation": context.claim.generation}
    while True:
        lease.check()
        ended = progress_result(progress, context)
        if ended:
            return ended
        pending = [(item.group, page) for item in _candidates(progress, context).groups
                   if item.group not in failures for page in item.missing_candidates]
        if not pending:
            break
        group, page_no = pending[0]
        try:
            sync_window_page(plan=context.plan, window=context.window, group=group, page_no=page_no,
                collection_run_id=context.claim.run_id, runtime=runtime, assert_claim_active=lease.check,
                range_ownership=owner, collect_with_retry=lambda call: collect_source_with_retry(call, lease))
        except SourceRetriesExhausted:
            failures[group] = {"sourceOperation": group.source_operation, "queryType": group.query_type,
                               "failureKind": "SOURCE_RETRIES_EXHAUSTED"}
            continue
        except BackendIngestionError:
            progress, ended = _reconcile_delivery(lease, context, group, page_no)
            if ended:
                return ended
            continue
        progress, ended = _reconcile_delivery(lease, context, group, page_no)
        if ended:
            return ended
    for poll in range(300):
        lease.check()
        progress = lease.reconcile()
        ended = progress_result(progress, context)
        if ended:
            return ended
        lease.check()
        ready = bound_client.fetch_bound_readiness(runtime.backend_base_url, context=context,
            timeout_seconds=10, auth_token=runtime.auth_token)
        if ready["coverage"]["status"] == "INVALID":
            # readiness 이후 확정된 실패 근거와 현재 시도 여부를 다시 읽는다.
            progress = lease.reconcile()
            ended = progress_result(progress, context)
            if ended:
                return ended
        report = readiness_report(ready, progress, context, source_failures=list(failures.values()))
        if report is not None:
            if report["outcome"] == "SUCCEEDED" and context.collection_profile == "LIST_WITH_DETAILS":
                # 목록 검증 성공과 전체 상세 성공은 다른 사실이다. 상세 실패로 목록 실패 횟수를 가산하지 않는다.
                succeeded = execute_bound_details(context=context, runtime=runtime, lease=lease,
                    collect_with_retry=lambda call: collect_source_with_retry(call, lease),
                    execute_target_stage=_execute_target_stage)
                report = build_report(context, succeeded=succeeded)
            return _submit_terminal(report, context=context, runtime=runtime, lease=lease)
        if poll < 299:
            lease.pause(5)
    return _submit_terminal(
        build_report(context, failures=list(failures.values())), context=context, runtime=runtime, lease=lease
    )


def execute_bound_attempt(*, conf, dag_run_id, runtime, enabled=False, clock=monotonic, lease_factory=BoundLease):
    """서버 계획·owner를 복원한 한 시도만 실행하고 확인 불가도 작은 결과로 반환한다."""
    started = clock()
    identity = bound_identity(conf, dag_run_id)
    require(identity is not None and enabled is True)
    require(runtime.source_timeout_seconds == runtime.backend_timeout_seconds == 10)
    context = None
    try:
        sent = clock()
        context, progress = bound_client.fetch_bootstrap_progress(runtime.backend_base_url, identity=identity,
            dag_run_id=dag_run_id, timeout_seconds=10, auth_token=runtime.auth_token)
        if progress["claim"] is not None:
            context = replace(context, claim=claim_expectation(progress))
        ended = progress_result(progress, context)
        if ended:
            return ended
        if clock() >= started + 1770:
            raise BoundExecutionStopped("Local task budget reached")
        if progress["attemptStatus"] == "PREPARED":
            try:
                claimed = bound_client.claim_attempt(runtime.backend_base_url, context=context,
                    timeout_seconds=10, auth_token=runtime.auth_token)
                context = replace(context, claim=claim_expectation(claimed))
            except Exception:
                # 최초 응답유실은 같은 key progress로만 복원한다. 새 run/claim key를 만들지 않는다.
                pass
            sent = clock()
            progress = bound_client.fetch_attempt_progress(runtime.backend_base_url, context=context,
                timeout_seconds=10, auth_token=runtime.auth_token)
            require(progress["claim"] is not None)
            context = replace(context, claim=claim_expectation(progress))
        ended = progress_result(progress, context)
        if ended:
            return ended
        require(context.claim is not None)
        fetch_progress = lambda: bound_client.fetch_attempt_progress(runtime.backend_base_url, context=context,
            timeout_seconds=10, auth_token=runtime.auth_token)
        renew = lambda sequence: bound_client.renew_attempt_lease(runtime.backend_base_url, context=context,
            renewal_sequence=sequence, timeout_seconds=10, auth_token=runtime.auth_token)
        with lease_factory(context=context, progress=progress, request_started=sent, task_started=started,
                           fetch_progress=fetch_progress, renew=renew, clock=clock) as lease:
            failures = {}
            try:
                return _collect_and_report(
                    context=context, runtime=runtime, lease=lease, progress=progress, failures=failures
                )
            except Exception:
                return _submit_terminal(
                    build_report(context, failures=list(failures.values())),
                    context=context,
                    runtime=runtime,
                    lease=lease,
                )
    except Exception:
        if context is not None:
            return execution_result(context, "UNCONFIRMED_UNACKNOWLEDGED")
        return {
            **identity,
            "runId": None,
            "status": "UNCONFIRMED_UNACKNOWLEDGED",
            "terminalAcknowledged": False,
            "collectionSucceeded": False,
        }
