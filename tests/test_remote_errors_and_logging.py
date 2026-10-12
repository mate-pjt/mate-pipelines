import logging
import os
import unittest
from pathlib import Path
from runpy import run_path
from unittest.mock import Mock

from mate_pipelines.pipeline_logging import (
    MateTaskFormatter,
    PipelineEventCode,
    PipelineLogContext,
    get_pipeline_logger,
    log_pipeline_event,
)
from mate_pipelines.remote_errors import RemoteErrorType, classify_http_status


PROJECT_ROOT = Path(__file__).resolve().parents[1]


class RemoteErrorClassificationTests(unittest.TestCase):
    def test_classify_http_status_covers_retry_and_immediate_failure_boundaries(self):
        cases = (
            (408, RemoteErrorType.TIMEOUT, True),
            (429, RemoteErrorType.RATE_LIMITED, True),
            (500, RemoteErrorType.REMOTE_SERVER_ERROR, True),
            (599, RemoteErrorType.REMOTE_SERVER_ERROR, True),
            (400, RemoteErrorType.INVALID_REQUEST, False),
            (401, RemoteErrorType.AUTHENTICATION_ERROR, False),
            (403, RemoteErrorType.AUTHENTICATION_ERROR, False),
            (404, RemoteErrorType.INVALID_REQUEST, False),
            (300, RemoteErrorType.UNKNOWN_REMOTE_ERROR, True),
        )

        for status_code, error_type, retryable in cases:
            with self.subTest(status_code=status_code):
                self.assertEqual(
                    classify_http_status(status_code),
                    (error_type, retryable),
                )


class PipelineLoggingTests(unittest.TestCase):
    def test_industry_completion_formats_one_deferred_count_without_payload_or_worker_aliases(self):
        for outcome, count, level in (("FULL", 0, logging.INFO), ("PARTIAL", 3, logging.WARNING)):
            context = PipelineLogContext(operation="getIndstrytyBaseLawrgltInfoList",
                request_key="industry-sync:12", status=outcome, final_deferred_relation_item_count=count)
            self.assertEqual(context.to_log_extra(), {"operation": "getIndstrytyBaseLawrgltInfoList",
                "requestKey": "industry-sync:12", "status": outcome, "finalDeferredRelationItemCount": count})
            logger = get_pipeline_logger("industry-completion-test")
            with self.assertLogs(logger, level="INFO") as captured:
                log_pipeline_event(logger, PipelineEventCode.INDUSTRY_SYNC_COMPLETED,
                    f"industry_sync_{outcome.lower()}", context=context, level=level)
            self.assertEqual(len(captured.records), 1)
            record = captured.records[0]
            record.payloadJson = "synthetic-raw-secret"
            record.authorization = "synthetic-auth-secret"
            record.acceptedRelationPairCount = 10
            rendered = MateTaskFormatter(fmt="%(levelname)s:%(message)s").format(record)
            self.assertEqual(rendered,
                f"{logging.getLevelName(level)}:industry_sync_{outcome.lower()} | eventCode=INDUSTRY_SYNC_COMPLETED "
                f"operation=getIndstrytyBaseLawrgltInfoList requestKey=industry-sync:12 status={outcome} "
                f"finalDeferredRelationItemCount={count}")

    def test_airflow_log_config_routes_mate_logger_to_task_handler(self):
        config_path = PROJECT_ROOT / "config" / "log_config.py"
        if not config_path.exists():
            config_path = Path(os.environ["AIRFLOW_HOME"]) / "config" / "log_config.py"
        logging_config = run_path(str(config_path))["LOGGING_CONFIG"]

        self.assertEqual(
            logging_config["handlers"]["task"]["class"],
            "mate_pipelines.pipeline_logging.MateFileTaskHandler",
        )
        self.assertEqual(
            logging_config["loggers"]["mate.pipeline"]["handlers"],
            ["task"],
        )
        self.assertFalse(logging_config["loggers"]["mate.pipeline"]["propagate"])
        self.assertEqual(
            get_pipeline_logger("nara.enrichment").name,
            "mate.pipeline.nara.enrichment",
        )

    def test_pipeline_log_context_exposes_only_approved_fields(self):
        context = PipelineLogContext(
            operation="BID_NOTICE_LIST",
            remote_system="NARA",
            collection_run_id=101,
            request_key="NARA:request:1",
            business_type="GOODS",
            query_type="CHANGED_AT",
            page_no=1,
            retryable=True,
            will_retry=False,
        )

        self.assertEqual(
            context.to_log_extra(),
            {
                "operation": "BID_NOTICE_LIST",
                "remoteSystem": "NARA",
                "collectionRunId": 101,
                "requestKey": "NARA:request:1",
                "businessType": "GOODS",
                "queryType": "CHANGED_AT",
                "pageNo": 1,
                "retryable": True,
                "willRetry": False,
            },
        )
        with self.assertRaises(TypeError):
            PipelineLogContext(service_key="secret")
        with self.assertRaises(TypeError):
            PipelineLogContext(authorization="Bearer secret")
        with self.assertRaises(TypeError):
            PipelineLogContext(payload_json={"secret": "raw"})

    def test_pipeline_log_context_maps_readiness_counts_without_raw_payload(self):
        context = PipelineLogContext(
            source_payload_count=3,
            pending_payload_count=1,
            processed_payload_count=1,
            partially_processed_payload_count=1,
            failed_payload_count=0,
            item_count=20,
            failed_item_count=2,
        )

        self.assertEqual(
            context.to_log_extra(),
            {
                "sourcePayloadCount": 3,
                "pendingPayloadCount": 1,
                "processedPayloadCount": 1,
                "partiallyProcessedPayloadCount": 1,
                "failedPayloadCount": 0,
                "itemCount": 20,
                "failedItemCount": 2,
            },
        )
        self.assertNotIn("payloadJson", context.to_log_extra())

    def test_log_pipeline_event_uses_structured_extra_without_secret_fields(self):
        logger = Mock(spec=logging.Logger)

        log_pipeline_event(
            logger,
            PipelineEventCode.REMOTE_REQUEST_FAILED,
            "remote_request_failed",
            context=PipelineLogContext(
                remote_system="NARA",
                error_type=RemoteErrorType.TIMEOUT,
                retryable=True,
            ),
            level=logging.WARNING,
        )

        logger.log.assert_called_once_with(
            logging.WARNING,
            "remote_request_failed",
            extra={
                "eventCode": "REMOTE_REQUEST_FAILED",
                "remoteSystem": "NARA",
                "errorType": RemoteErrorType.TIMEOUT,
                "retryable": True,
            },
        )
        extra = logger.log.call_args.kwargs["extra"]
        self.assertNotIn("serviceKey", extra)
        self.assertNotIn("Authorization", extra)
        self.assertNotIn("payloadJson", extra)

    def test_formatter_preserves_plain_airflow_log_without_structured_suffix(self):
        formatter = MateTaskFormatter(fmt="%(levelname)s:%(message)s")
        record = logging.LogRecord(
            name="airflow.task",
            level=logging.INFO,
            pathname=__file__,
            lineno=1,
            msg="task started",
            args=(),
            exc_info=None,
        )

        self.assertEqual(formatter.format(record), "INFO:task started")

    def test_formatter_renders_structured_fields_and_escapes_newlines(self):
        formatter = MateTaskFormatter(fmt="%(message)s")
        record = logging.LogRecord(
            name="mate.pipeline",
            level=logging.WARNING,
            pathname=__file__,
            lineno=1,
            msg="remote failed",
            args=(),
            exc_info=None,
        )
        record.eventCode = PipelineEventCode.REMOTE_REQUEST_FAILED.value
        record.operation = "BID\nNOTICE"
        record.errorType = RemoteErrorType.TIMEOUT
        record.retryable = True
        record.willRetry = False

        rendered = formatter.format(record)

        self.assertEqual(
            rendered,
            "remote failed | eventCode=REMOTE_REQUEST_FAILED "
            "operation=BID\\nNOTICE errorType=TIMEOUT retryable=true willRetry=false",
        )
        self.assertNotIn("\n", rendered)


if __name__ == "__main__":
    unittest.main()
