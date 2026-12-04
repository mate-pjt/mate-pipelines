import logging
from collections.abc import Callable
from dataclasses import dataclass, fields
from time import perf_counter
from typing import TypeVar

from airflow.sdk import get_current_context
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.pipeline_logging import (
    PipelineEventCode,
    PipelineLogContext,
    log_pipeline_event,
)
from mate_pipelines.remote_errors import RemoteCallError, RemoteErrorType

ResultT = TypeVar("ResultT")


@dataclass(frozen=True, slots=True)
class FinalRemoteCallFailure:
    """A sanitized final remote failure that a task must report downstream."""

    remote_system: str
    error_type: RemoteErrorType


def _merge_log_context(
    base_context: PipelineLogContext,
    additional_context: PipelineLogContext | None = None,
    *,
    elapsed_ms: int | None = None,
) -> PipelineLogContext:
    """승인된 PipelineLogContext 필드만 합쳐 새 컨텍스트를 만든다."""

    values = {
        field.name: getattr(base_context, field.name)
        for field in fields(PipelineLogContext)
    }
    if additional_context is not None:
        for field in fields(PipelineLogContext):
            value = getattr(additional_context, field.name)
            if value is not None:
                values[field.name] = value
    if elapsed_ms is not None:
        values["elapsed_ms"] = elapsed_ms

    return PipelineLogContext(**values)


def _current_attempts() -> tuple[int, int]:
    """현재 Task의 실제 retry 설정을 기준으로 실행 횟수를 계산한다."""

    airflow_context = get_current_context()
    task_instance = airflow_context["task_instance"]
    current_task = airflow_context["task"]

    attempt = int(task_instance.try_number)
    retries = int(current_task.retries or 0)
    return attempt, retries + 1


def execute_remote_call(
    *,
    action: Callable[[], ResultT],
    logger: logging.Logger,
    success_event_code: PipelineEventCode,
    success_message: str,
    context: PipelineLogContext,
    success_context_builder: Callable[[ResultT], PipelineLogContext] | None = None,
) -> ResultT:
    """외부 호출 한 번을 실행하고 Airflow retry 판단에 필요한 로그만 남긴다.

    HTTP status나 나라장터 resultCode는 여기서 다시 해석하지 않는다. client가
    만든 RemoteCallError의 retryable 값만 사용하고, 그 밖의 코드 오류는 잡지
    않아 실제 개발 버그가 외부 시스템 장애로 보이지 않게 한다.
    """

    started_at = perf_counter()
    try:
        result = action()
    except RemoteCallError as error:
        attempt, max_attempts = _current_attempts()
        will_retry = error.retryable and attempt < max_attempts
        failure_context = _merge_log_context(
            context,
            PipelineLogContext(
                remote_system=error.remote_system,
                error_type=error.error_type,
                http_status=error.http_status,
                retryable=error.retryable,
                will_retry=will_retry,
                attempt=attempt,
                max_attempts=max_attempts,
            ),
            elapsed_ms=int((perf_counter() - started_at) * 1000),
        )
        log_pipeline_event(
            logger,
            PipelineEventCode.REMOTE_REQUEST_FAILED,
            "remote_request_failed",
            context=failure_context,
            level=logging.WARNING if will_retry else logging.ERROR,
        )

        if error.retryable:
            # Airflow가 현재 Task의 retry_delay와 retries 설정대로 다시 실행한다.
            raise

        # 영구 오류는 남아 있는 retry를 소비하지 않고 즉시 최종 실패시킨다.
        raise AirflowFailException(str(error)) from error

    additional_context = (
        success_context_builder(result)
        if success_context_builder is not None
        else None
    )
    success_context = _merge_log_context(
        context,
        additional_context,
        elapsed_ms=int((perf_counter() - started_at) * 1000),
    )
    log_pipeline_event(
        logger,
        success_event_code,
        success_message,
        context=success_context,
    )

    return result


def execute_remote_call_with_final_failure_outcome(
    *,
    action: Callable[[], ResultT],
    logger: logging.Logger,
    success_event_code: PipelineEventCode,
    success_message: str,
    context: PipelineLogContext,
    success_context_builder: Callable[[ResultT], PipelineLogContext] | None = None,
) -> ResultT | FinalRemoteCallFailure:
    """Keep Airflow retries, but return a safe outcome after the final remote failure.

    ``execute_remote_call`` remains the single logging and classification boundary.
    Retryable errors are re-raised while attempts remain. A final retryable error or
    a permanent ``RemoteCallError`` is reduced to enum-backed fields only. All other
    exceptions continue to fail the task so programming errors are never reported as
    remote-system failures.
    """

    try:
        return execute_remote_call(
            action=action,
            logger=logger,
            success_event_code=success_event_code,
            success_message=success_message,
            context=context,
            success_context_builder=success_context_builder,
        )
    except RemoteCallError as error:
        attempt, max_attempts = _current_attempts()
        if attempt < max_attempts:
            raise

        return FinalRemoteCallFailure(
            remote_system=error.remote_system,
            error_type=error.error_type,
        )
    except AirflowFailException as error:
        cause = error.__cause__
        if not isinstance(cause, RemoteCallError):
            raise

        return FinalRemoteCallFailure(
            remote_system=cause.remote_system,
            error_type=cause.error_type,
        )
