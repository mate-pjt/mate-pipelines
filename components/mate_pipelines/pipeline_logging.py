import logging
from dataclasses import dataclass, fields
from enum import StrEnum
from types import MappingProxyType
from typing import Final

from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.timezone_aware import TimezoneAware

from mate_pipelines.remote_errors import RemoteErrorType


PIPELINE_LOGGER_PREFIX: Final = "mate.pipeline"


def get_pipeline_logger(module_name: str) -> logging.Logger:
    """Airflow task handler에 연결된 Mate 파이프라인 logger를 반환한다."""

    return logging.getLogger(f"{PIPELINE_LOGGER_PREFIX}.{module_name}")


class PipelineEventCode(StrEnum):
    """운영자가 파이프라인의 진행 상태를 구분할 때 사용하는 안정적인 코드다."""

    COLLECTION_RUN_CREATED = "COLLECTION_RUN_CREATED"
    SOURCE_PAGE_COLLECTED = "SOURCE_PAGE_COLLECTED"
    SOURCE_PAYLOAD_ACCEPTED = "SOURCE_PAYLOAD_ACCEPTED"
    PROCESSING_READINESS_CHECKED = "PROCESSING_READINESS_CHECKED"
    INDUSTRY_SYNC_COMPLETED = "INDUSTRY_SYNC_COMPLETED"
    COLLECTION_OPERATION_COMPLETED = "COLLECTION_OPERATION_COMPLETED"
    COLLECTION_OPERATION_FAILED = "COLLECTION_OPERATION_FAILED"
    MANUAL_REQUESTS_RESOLVED = "MANUAL_REQUESTS_RESOLVED"
    MANUAL_REQUEST_CLAIMED = "MANUAL_REQUEST_CLAIMED"
    MANUAL_REQUEST_OWNERSHIP_LOST = "MANUAL_REQUEST_OWNERSHIP_LOST"
    MANUAL_NARA_FAILURE_REPORTED = "MANUAL_NARA_FAILURE_REPORTED"
    BASE_AMOUNT_RECHECK_RUN_CREATED = "BASE_AMOUNT_RECHECK_RUN_CREATED"
    BASE_AMOUNT_RECHECK_TARGET_RECORDED = "BASE_AMOUNT_RECHECK_TARGET_RECORDED"
    PURCHASE_ITEM_TARGETS_SNAPSHOTTED = "PURCHASE_ITEM_TARGETS_SNAPSHOTTED"
    PURCHASE_ITEM_UNRESOLVED_FETCHED = "PURCHASE_ITEM_UNRESOLVED_FETCHED"
    PURCHASE_ITEM_TARGET_FAILED = "PURCHASE_ITEM_TARGET_FAILED"
    BID_RESULT_DETAIL_TARGETS_SNAPSHOTTED = "BID_RESULT_DETAIL_TARGETS_SNAPSHOTTED"
    BID_RESULT_UNRESOLVED_FETCHED = "BID_RESULT_UNRESOLVED_FETCHED"
    BID_RESULT_TARGET_FAILED = "BID_RESULT_TARGET_FAILED"
    REMOTE_REQUEST_FAILED = "REMOTE_REQUEST_FAILED"


# Python 코드에서는 snake_case를 사용하고, 로그 출력 시에만 계약된 camelCase로 변환한다.
PIPELINE_LOG_FIELD_NAMES: Final = MappingProxyType(
    {
        "operation": "operation",
        "remote_system": "remoteSystem",
        "collection_run_id": "collectionRunId",
        "request_key": "requestKey",
        "target_id": "targetId",
        "business_type": "businessType",
        "query_type": "queryType",
        "manual_request_id": "manualRequestId",
        "target_type": "targetType",
        "page_no": "pageNo",
        "status": "status",
        "elapsed_ms": "elapsedMs",
        "item_count": "itemCount",
        "succeeded_item_count": "succeededItemCount",
        "failed_item_count": "failedItemCount",
        "pending_count": "pendingCount",
        "selected_target_count": "selectedTargetCount",
        "source_payload_received_target_count": "sourcePayloadReceivedTargetCount",
        "external_call_failed_target_count": "externalCallFailedTargetCount",
        "missing_target_count": "missingTargetCount",
        "source_payload_count": "sourcePayloadCount",
        "pending_payload_count": "pendingPayloadCount",
        "processed_payload_count": "processedPayloadCount",
        "partially_processed_payload_count": "partiallyProcessedPayloadCount",
        "failed_payload_count": "failedPayloadCount",
        "final_deferred_relation_item_count": "finalDeferredRelationItemCount",
        "error_type": "errorType",
        "http_status": "httpStatus",
        "retryable": "retryable",
        "will_retry": "willRetry",
        "attempt": "attempt",
        "max_attempts": "maxAttempts",
    }
)


@dataclass(frozen=True, slots=True, kw_only=True)
class PipelineLogContext:
    """로그에 넣을 수 있는 업무 필드를 제한해 비밀값의 우발적 노출을 줄인다."""

    operation: str | None = None
    remote_system: str | None = None
    collection_run_id: int | None = None
    request_key: str | None = None
    target_id: int | None = None
    business_type: str | None = None
    query_type: str | None = None
    manual_request_id: int | None = None
    target_type: str | None = None
    page_no: int | None = None
    status: str | None = None
    elapsed_ms: int | None = None
    item_count: int | None = None
    succeeded_item_count: int | None = None
    failed_item_count: int | None = None
    pending_count: int | None = None
    selected_target_count: int | None = None
    source_payload_received_target_count: int | None = None
    external_call_failed_target_count: int | None = None
    missing_target_count: int | None = None
    source_payload_count: int | None = None
    pending_payload_count: int | None = None
    processed_payload_count: int | None = None
    partially_processed_payload_count: int | None = None
    failed_payload_count: int | None = None
    final_deferred_relation_item_count: int | None = None
    error_type: RemoteErrorType | None = None
    http_status: int | None = None
    retryable: bool | None = None
    will_retry: bool | None = None
    attempt: int | None = None
    max_attempts: int | None = None

    def to_log_extra(self) -> dict[str, object]:
        extra: dict[str, object] = {}
        for field in fields(self):
            value = getattr(self, field.name)
            if value is not None:
                extra[PIPELINE_LOG_FIELD_NAMES[field.name]] = value

        return extra


def log_pipeline_event(
    logger: logging.Logger,
    event_code: PipelineEventCode,
    message: str,
    *,
    context: PipelineLogContext | None = None,
    level: int = logging.INFO,
) -> None:
    """표준 logging.extra에 승인된 Mate 업무 필드만 추가한다."""

    extra: dict[str, object] = {"eventCode": event_code.value}
    if context is not None:
        extra.update(context.to_log_extra())

    logger.log(level, message, extra=extra)


def _format_log_value(value: object) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    if isinstance(value, StrEnum):
        return value.value

    # 한 이벤트가 여러 로그 줄로 위장되지 않도록 개행 문자를 이스케이프한다.
    return str(value).replace("\r", "\\r").replace("\n", "\\n")


class MateTaskFormatter(TimezoneAware):
    """Airflow 기본 task 로그 뒤에 Mate의 승인된 업무 필드만 덧붙인다."""

    def format(self, record: logging.LogRecord) -> str:
        rendered_message = super().format(record)
        field_names = ("eventCode", *PIPELINE_LOG_FIELD_NAMES.values())
        rendered_fields = [
            f"{field_name}={_format_log_value(value)}"
            for field_name in field_names
            if (value := getattr(record, field_name, None)) is not None
        ]

        if not rendered_fields:
            return rendered_message

        return f"{rendered_message} | {' '.join(rendered_fields)}"


class MateFileTaskHandler(FileTaskHandler):
    """Airflow 3.2가 handler formatter 설정을 제거한 뒤에도 Mate formatter를 유지한다."""

    def __init__(
        self,
        base_log_folder: str,
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        mate_formatter_config: dict[str, object] | None = None,
    ) -> None:
        super().__init__(
            base_log_folder=base_log_folder,
            max_bytes=max_bytes,
            backup_count=backup_count,
            delay=delay,
        )

        formatter_options = dict(mate_formatter_config or {})
        formatter_options.pop("class", None)
        formatter_options.pop("()", None)
        if "format" in formatter_options:
            formatter_options["fmt"] = formatter_options.pop("format")

        self.setFormatter(MateTaskFormatter(**formatter_options))
