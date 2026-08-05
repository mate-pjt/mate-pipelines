import logging
import unittest
from unittest.mock import Mock, patch

from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.pipeline_logging import PipelineEventCode, PipelineLogContext
from mate_pipelines.remote_errors import RemoteCallError, RemoteErrorType
from mate_pipelines.task_execution import (
    FinalRemoteCallFailure,
    _current_attempts,
    execute_remote_call,
    execute_remote_call_with_final_failure_outcome,
)


class TaskExecutionTests(unittest.TestCase):
    def setUp(self):
        self.logger = Mock(spec=logging.Logger)
        self.context = PipelineLogContext(
            operation="BID_NOTICE_LIST",
            remote_system="NARA",
            collection_run_id=101,
            page_no=2,
        )

    @patch("mate_pipelines.task_execution.log_pipeline_event")
    @patch("mate_pipelines.task_execution.perf_counter", side_effect=[10.0, 10.125])
    def test_execute_remote_call_returns_result_and_logs_success(
        self,
        perf_counter,
        log_pipeline_event,
    ):
        result = {"status": "RECEIVED", "itemCount": 4}

        actual = execute_remote_call(
            action=Mock(return_value=result),
            logger=self.logger,
            success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
            success_message="source_payload_accepted",
            context=self.context,
            success_context_builder=lambda value: PipelineLogContext(
                status=value["status"],
                item_count=value["itemCount"],
            ),
        )

        self.assertIs(actual, result)
        logged_context = log_pipeline_event.call_args.kwargs["context"]
        self.assertEqual(logged_context.operation, "BID_NOTICE_LIST")
        self.assertEqual(logged_context.collection_run_id, 101)
        self.assertEqual(logged_context.status, "RECEIVED")
        self.assertEqual(logged_context.item_count, 4)
        self.assertEqual(logged_context.elapsed_ms, 125)
        log_pipeline_event.assert_called_once_with(
            self.logger,
            PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
            "source_payload_accepted",
            context=logged_context,
        )

    @patch("mate_pipelines.task_execution.log_pipeline_event")
    @patch("mate_pipelines.task_execution._current_attempts", return_value=(1, 3))
    @patch("mate_pipelines.task_execution.perf_counter", side_effect=[20.0, 20.250])
    def test_execute_remote_call_propagates_retryable_error_for_airflow_retry(
        self,
        perf_counter,
        current_attempts,
        log_pipeline_event,
    ):
        remote_error = RemoteCallError(
            "Nara API request timed out",
            remote_system="NARA",
            error_type=RemoteErrorType.TIMEOUT,
            retryable=True,
        )

        with self.assertRaises(RemoteCallError) as raised:
            execute_remote_call(
                action=Mock(side_effect=remote_error),
                logger=self.logger,
                success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
                success_message="source_page_collected",
                context=self.context,
            )

        self.assertIs(raised.exception, remote_error)
        failure_context = log_pipeline_event.call_args.kwargs["context"]
        self.assertEqual(failure_context.error_type, RemoteErrorType.TIMEOUT)
        self.assertTrue(failure_context.retryable)
        self.assertTrue(failure_context.will_retry)
        self.assertEqual(failure_context.attempt, 1)
        self.assertEqual(failure_context.max_attempts, 3)
        self.assertEqual(failure_context.elapsed_ms, 250)
        self.assertEqual(log_pipeline_event.call_args.kwargs["level"], logging.WARNING)

    @patch("mate_pipelines.task_execution.log_pipeline_event")
    @patch("mate_pipelines.task_execution._current_attempts", return_value=(3, 3))
    @patch("mate_pipelines.task_execution.perf_counter", side_effect=[25.0, 25.100])
    def test_execute_remote_call_logs_retryable_error_as_final_on_last_attempt(
        self,
        perf_counter,
        current_attempts,
        log_pipeline_event,
    ):
        remote_error = RemoteCallError(
            "Nara API rate limited",
            remote_system="NARA",
            error_type=RemoteErrorType.RATE_LIMITED,
            retryable=True,
            http_status=429,
        )

        with self.assertRaises(RemoteCallError) as raised:
            execute_remote_call(
                action=Mock(side_effect=remote_error),
                logger=self.logger,
                success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
                success_message="source_page_collected",
                context=self.context,
            )

        self.assertIs(raised.exception, remote_error)
        failure_context = log_pipeline_event.call_args.kwargs["context"]
        self.assertFalse(failure_context.will_retry)
        self.assertEqual(failure_context.attempt, 3)
        self.assertEqual(failure_context.max_attempts, 3)
        self.assertEqual(log_pipeline_event.call_args.kwargs["level"], logging.ERROR)

    @patch("mate_pipelines.task_execution.log_pipeline_event")
    @patch("mate_pipelines.task_execution._current_attempts", return_value=(1, 3))
    @patch("mate_pipelines.task_execution.perf_counter", side_effect=[30.0, 30.050])
    def test_execute_remote_call_converts_non_retryable_error_to_immediate_failure(
        self,
        perf_counter,
        current_attempts,
        log_pipeline_event,
    ):
        remote_error = RemoteCallError(
            "Backend rejected request",
            remote_system="MATE_BACKEND",
            error_type=RemoteErrorType.INVALID_REQUEST,
            retryable=False,
            http_status=400,
        )

        with self.assertRaises(AirflowFailException) as raised:
            execute_remote_call(
                action=Mock(side_effect=remote_error),
                logger=self.logger,
                success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
                success_message="source_payload_accepted",
                context=self.context,
            )

        self.assertIs(raised.exception.__cause__, remote_error)
        failure_context = log_pipeline_event.call_args.kwargs["context"]
        self.assertEqual(failure_context.remote_system, "MATE_BACKEND")
        self.assertEqual(failure_context.error_type, RemoteErrorType.INVALID_REQUEST)
        self.assertEqual(failure_context.http_status, 400)
        self.assertFalse(failure_context.retryable)
        self.assertFalse(failure_context.will_retry)
        self.assertEqual(log_pipeline_event.call_args.kwargs["level"], logging.ERROR)

    @patch("mate_pipelines.task_execution.log_pipeline_event")
    @patch("mate_pipelines.task_execution._current_attempts")
    def test_execute_remote_call_propagates_general_code_error_without_remote_log(
        self,
        current_attempts,
        log_pipeline_event,
    ):
        code_error = ValueError("invalid local state")

        with self.assertRaises(ValueError) as raised:
            execute_remote_call(
                action=Mock(side_effect=code_error),
                logger=self.logger,
                success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
                success_message="source_page_collected",
                context=self.context,
            )

        self.assertIs(raised.exception, code_error)
        current_attempts.assert_not_called()
        log_pipeline_event.assert_not_called()

    @patch("mate_pipelines.task_execution.log_pipeline_event")
    def test_execute_remote_call_propagates_success_context_builder_error(
        self,
        log_pipeline_event,
    ):
        builder_error = ValueError("invalid success response")

        with self.assertRaises(ValueError) as raised:
            execute_remote_call(
                action=Mock(return_value={"status": "RECEIVED"}),
                logger=self.logger,
                success_event_code=PipelineEventCode.SOURCE_PAYLOAD_ACCEPTED,
                success_message="source_payload_accepted",
                context=self.context,
                success_context_builder=Mock(side_effect=builder_error),
            )

        self.assertIs(raised.exception, builder_error)
        log_pipeline_event.assert_not_called()

    @patch("mate_pipelines.task_execution.get_current_context")
    def test_current_attempts_reads_airflow_task_retry_contract(self, get_current_context):
        get_current_context.return_value = {
            "task_instance": Mock(try_number=2),
            "task": Mock(retries=3),
        }

        self.assertEqual(_current_attempts(), (2, 4))

    @patch("mate_pipelines.task_execution.get_current_context")
    def test_current_attempts_propagates_missing_airflow_context(self, get_current_context):
        context_error = RuntimeError("Current context was requested but no context was found")
        get_current_context.side_effect = context_error

        with self.assertRaises(RuntimeError) as raised:
            _current_attempts()

        self.assertIs(raised.exception, context_error)

    @patch("mate_pipelines.task_execution.get_current_context")
    def test_current_attempts_rejects_non_numeric_try_number(self, get_current_context):
        get_current_context.return_value = {
            "task_instance": Mock(try_number="invalid"),
            "task": Mock(retries=3),
        }

        with self.assertRaises(ValueError):
            _current_attempts()

    @patch("mate_pipelines.task_execution._current_attempts", side_effect=[(1, 3), (1, 3)])
    @patch("mate_pipelines.task_execution.log_pipeline_event")
    def test_final_failure_outcome_keeps_retryable_error_before_last_attempt(
        self, log_pipeline_event, current_attempts
    ):
        error = RemoteCallError(
            "temporary",
            remote_system="NARA",
            error_type=RemoteErrorType.TIMEOUT,
            retryable=True,
        )
        with self.assertRaises(RemoteCallError):
            execute_remote_call_with_final_failure_outcome(
                action=Mock(side_effect=error),
                logger=self.logger,
                success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
                success_message="source_page_collected",
                context=self.context,
            )

    @patch("mate_pipelines.task_execution._current_attempts", side_effect=[(3, 3), (3, 3)])
    @patch("mate_pipelines.task_execution.log_pipeline_event")
    def test_final_failure_outcome_sanitizes_last_retryable_error(
        self, log_pipeline_event, current_attempts
    ):
        outcome = execute_remote_call_with_final_failure_outcome(
            action=Mock(
                side_effect=RemoteCallError(
                    "secret-bearing details",
                    remote_system="NARA",
                    error_type=RemoteErrorType.RATE_LIMITED,
                    retryable=True,
                )
            ),
            logger=self.logger,
            success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
            success_message="source_page_collected",
            context=self.context,
        )
        self.assertEqual(
            outcome,
            FinalRemoteCallFailure("NARA", RemoteErrorType.RATE_LIMITED),
        )
        self.assertFalse(hasattr(outcome, "message"))

    @patch("mate_pipelines.task_execution._current_attempts", return_value=(1, 3))
    @patch("mate_pipelines.task_execution.log_pipeline_event")
    def test_final_failure_outcome_sanitizes_permanent_remote_error_immediately(
        self, log_pipeline_event, current_attempts
    ):
        outcome = execute_remote_call_with_final_failure_outcome(
            action=Mock(
                side_effect=RemoteCallError(
                    "invalid request",
                    remote_system="NARA",
                    error_type=RemoteErrorType.INVALID_REQUEST,
                    retryable=False,
                )
            ),
            logger=self.logger,
            success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
            success_message="source_page_collected",
            context=self.context,
        )
        self.assertEqual(
            outcome,
            FinalRemoteCallFailure("NARA", RemoteErrorType.INVALID_REQUEST),
        )

    @patch("mate_pipelines.task_execution.log_pipeline_event")
    def test_final_failure_outcome_does_not_hide_programming_errors(self, log_pipeline_event):
        with self.assertRaisesRegex(ValueError, "broken code"):
            execute_remote_call_with_final_failure_outcome(
                action=Mock(side_effect=ValueError("broken code")),
                logger=self.logger,
                success_event_code=PipelineEventCode.SOURCE_PAGE_COLLECTED,
                success_message="source_page_collected",
                context=self.context,
            )


if __name__ == "__main__":
    unittest.main()
