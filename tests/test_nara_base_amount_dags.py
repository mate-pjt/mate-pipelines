import os
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.remote_errors import RemoteErrorType
from mate_pipelines.task_execution import FinalRemoteCallFailure


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))


def load_dag(filename, dag_id):
    dagbag = DagBag(dag_folder=str(DAG_FOLDER / filename), include_examples=False)
    return dagbag, dagbag.get_dag(dag_id)


def task_setting(task, name):
    value = getattr(task, name, None)
    if value is not None:
        return value
    return getattr(task, "partial_kwargs", {}).get(name)


class BaseAmountDagShapeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.window_bag, cls.window = load_dag(
            "nara_bid_notice_base_amount_window_sync.py", "mate-base-amount-window"
        )
        cls.manual_bag, cls.manual = load_dag(
            "nara_bid_notice_base_amount_manual.py", "mate-base-amount-manual"
        )
        cls.recheck_bag, cls.recheck = load_dag(
            "nara_bid_notice_base_amount_recheck.py", "mate-base-amount-recheck"
        )

    def test_all_three_dags_import_with_expected_schedules(self):
        for bag in (self.window_bag, self.manual_bag, self.recheck_bag):
            self.assertEqual(bag.import_errors, {})
        self.assertIn("*/5 * * * *", repr(self.window.timetable))
        self.assertIn("4-59/5 * * * *", repr(self.manual.timetable))
        self.assertIn("2-59/5 * * * *", repr(self.recheck.timetable))
        self.assertEqual(self.window.max_active_runs, 1)
        self.assertEqual(self.manual.max_active_runs, 4)
        self.assertEqual(self.recheck.max_active_runs, 1)
        self.assertFalse(self.window.catchup)
        self.assertFalse(self.manual.catchup)
        self.assertFalse(self.recheck.catchup)

    def test_nara_tasks_use_shared_pool_retry_policy_and_priorities(self):
        cases = (
            (self.window, "sync_first_base_amount_page", 50),
            (self.window, "sync_remaining_base_amount_page", 50),
            (self.manual, "process_manual_request.collect_and_post_source", 100),
            (self.recheck, "sync_recheck_target", 10),
        )
        for dag, task_id, priority in cases:
            with self.subTest(dag_id=dag.dag_id, task_id=task_id):
                task = dag.task_dict[task_id]
                self.assertEqual(task_setting(task, "pool"), "nara_api")
                self.assertEqual(task_setting(task, "priority_weight"), priority)
                self.assertEqual(str(task_setting(task, "weight_rule")), "absolute")
                self.assertEqual(task_setting(task, "retries"), 2)
                self.assertTrue(task_setting(task, "retry_exponential_backoff"))

    def test_raw_source_tasks_do_not_push_xcom(self):
        for dag, task_id in (
            (self.window, "sync_remaining_base_amount_page"),
            (self.recheck, "sync_recheck_target"),
        ):
            with self.subTest(task_id=task_id):
                self.assertFalse(task_setting(dag.task_dict[task_id], "do_xcom_push"))

    def test_readiness_is_reschedule_and_precedes_completion(self):
        cases = (
            (self.window, "wait_for_base_amount_readiness", "complete_base_amount_operation"),
            (
                self.manual,
                "process_manual_request.wait_for_readiness",
                "process_manual_request.complete_operation",
            ),
            (self.recheck, "wait_for_recheck_readiness", "complete_recheck_operation"),
        )
        for dag, sensor_id, complete_id in cases:
            with self.subTest(dag_id=dag.dag_id):
                sensor = dag.task_dict[sensor_id]
                self.assertEqual(sensor.mode, "reschedule")
                self.assertEqual(sensor.timeout, 30 * 60)
                self.assertIn(complete_id, sensor.downstream_task_ids)

    def test_window_failure_finalizer_observes_required_execution(self):
        finalizer = self.window.task_dict["choose_base_amount_finalization_path"]
        self.assertEqual(finalizer.trigger_rule.value, "all_done")
        self.assertIn(
            "fail_base_amount_operation",
            finalizer.downstream_task_ids,
        )
        self.assertIn("skip_base_amount_failure", finalizer.downstream_task_ids)

    def test_recheck_status_assertion_and_failure_finalizer_are_connected(self):
        readiness = self.recheck.task_dict["wait_for_recheck_readiness"]
        assertion = self.recheck.task_dict["assert_recheck_complete_status"]
        finalizer = self.recheck.task_dict["choose_recheck_finalization_path"]
        self.assertEqual(readiness.trigger_rule.value, "all_done")
        self.assertIn(finalizer.task_id, assertion.downstream_task_ids)
        self.assertEqual(finalizer.trigger_rule.value, "all_done")
        self.assertEqual(
            finalizer.downstream_task_ids,
            {"fail_recheck_operation", "skip_recheck_failure"},
        )


class BaseAmountDagCallableTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.window = load_dag(
            "nara_bid_notice_base_amount_window_sync.py", "mate-base-amount-window"
        )[1]
        cls.manual = load_dag(
            "nara_bid_notice_base_amount_manual.py", "mate-base-amount-manual"
        )[1]
        cls.recheck = load_dag(
            "nara_bid_notice_base_amount_recheck.py", "mate-base-amount-recheck"
        )[1]

    def test_window_builds_ten_minute_overlap_and_deterministic_key(self):
        callable_ = self.window.task_dict["build_collection_window"].python_callable
        context = {
            "params": {
                "window_minutes": 5,
                "overlap_minutes": 5,
                "window_start": "",
                "window_end": "",
                "collection_mode": "INCREMENTAL",
                "num_of_rows": 999,
            },
            "logical_date": pendulum.datetime(2026, 8, 5, 9, 5, tz="Asia/Seoul"),
        }
        with patch.dict(callable_.__globals__, {"get_current_context": Mock(return_value=context)}):
            first = callable_()
            second = callable_()
        self.assertEqual(first, second)
        self.assertEqual(first["queryWindow"]["inqryBgnDt"], "202608050855")
        self.assertEqual(first["queryWindow"]["inqryEndDt"], "202608050904")
        self.assertTrue(first["collectionRunKey"].startswith("NARA:BASE_AMOUNT:"))

    def test_window_backend_log_context_reads_operation_status(self):
        task_callable = self.window.task_dict[
            "complete_base_amount_operation"
        ].python_callable
        context_builder = task_callable.__globals__["_backend_response_log_context"]

        context = context_builder(
            {
                "runStatus": "PARTIALLY_FAILED",
                "operationStatus": "PARTIALLY_FAILED",
            }
        )

        self.assertEqual(context.status, "PARTIALLY_FAILED")

    def test_manual_direct_request_wins_and_invalid_id_is_rejected(self):
        callable_ = self.manual.task_dict["resolve_manual_request_ids"].python_callable
        direct_context = {"dag_run": Mock(conf={"manualRequestId": 9})}
        fetch_pending = Mock(return_value=[10])
        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(return_value=direct_context),
                "fetch_pending_base_amount_manual_request_ids": fetch_pending,
            },
        ):
            self.assertEqual(callable_(), [9])
        fetch_pending.assert_not_called()

        with patch.dict(
            callable_.__globals__,
            {"get_current_context": Mock(return_value={"dag_run": Mock(conf={"manualRequestId": "9"})})},
        ):
            self.assertEqual(callable_(), [9])

        for value in (True, 0, -1, 1.5, "not-a-number"):
            with self.subTest(value=value), patch.dict(
                callable_.__globals__,
                {"get_current_context": Mock(return_value={"dag_run": Mock(conf={"manualRequestId": value})})},
            ):
                with self.assertRaises(AirflowFailException):
                    callable_()

    def test_recheck_zero_targets_short_circuit_and_failed_status_surfaces(self):
        create = self.recheck.task_dict["create_recheck_run"].python_callable
        backend_create = Mock(
            return_value={
                "collectionRunId": None,
                "selectedTargetCount": 0,
                "targets": [],
            }
        )
        with patch.dict(
            create.__globals__,
            {
                "create_base_amount_recheck_run": backend_create,
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
            },
        ):
            result = create(
                {
                    "collectionRunKey": "key",
                    "windowStart": "start",
                    "windowEnd": "end",
                    "limit": 100,
                }
            )
        self.assertEqual(result, [])

        readiness = self.recheck.task_dict[
            "wait_for_recheck_readiness"
        ].python_callable
        complete = self.recheck.task_dict["complete_recheck_operation"].python_callable
        backend_call = Mock()
        with patch.dict(
            readiness.__globals__,
            {
                "fetch_collection_operation_readiness": backend_call,
                "complete_base_amount_recheck_operation": backend_call,
            },
        ):
            self.assertTrue(readiness([]).is_done)
            self.assertEqual(complete([]), {"operationStatus": "EMPTY"})
        backend_call.assert_not_called()

        assertion = self.recheck.task_dict["assert_recheck_complete_status"].python_callable
        assertion({"operationStatus": "COMPLETED"})
        assertion({"operationStatus": "PARTIALLY_FAILED"})
        assertion({"operationStatus": "EMPTY"})
        with self.assertRaises(AirflowFailException):
            assertion({"operationStatus": "FAILED"})

    def test_recheck_finalizer_uses_backend_terminal_tasks_as_authority(self):
        callable_ = self.recheck.task_dict[
            "choose_recheck_finalization_path"
        ].python_callable
        task_instance = Mock()
        task_instance.dag_id = self.recheck.dag_id
        task_instance.run_id = "run-1"
        task_instance.xcom_pull.return_value = [{"collectionRunId": 101}]
        task_instance.get_task_states.return_value = {
            "run-1": {
                "wait_for_recheck_readiness": TaskInstanceState.SUCCESS,
                "complete_recheck_operation": TaskInstanceState.SUCCESS,
            }
        }

        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(
                    return_value={"task_instance": task_instance}
                )
            },
        ):
            self.assertEqual(callable_(), "skip_recheck_failure")

        queried_task_ids = set(
            task_instance.get_task_states.call_args.kwargs["task_ids"]
        )
        self.assertEqual(
            queried_task_ids,
            {"wait_for_recheck_readiness", "complete_recheck_operation"},
        )
        self.assertNotIn("sync_recheck_target", queried_task_ids)
        self.assertNotIn("assert_recheck_complete_status", queried_task_ids)

    def test_recheck_finalizer_fails_only_for_readiness_or_complete_failure(self):
        callable_ = self.recheck.task_dict[
            "choose_recheck_finalization_path"
        ].python_callable
        failure_states = (
            {
                "wait_for_recheck_readiness": TaskInstanceState.FAILED,
                "complete_recheck_operation": TaskInstanceState.UPSTREAM_FAILED,
            },
            {
                "wait_for_recheck_readiness": TaskInstanceState.SUCCESS,
                "complete_recheck_operation": TaskInstanceState.FAILED,
            },
        )

        for states in failure_states:
            with self.subTest(states=states):
                task_instance = Mock()
                task_instance.dag_id = self.recheck.dag_id
                task_instance.run_id = "run-1"
                task_instance.xcom_pull.return_value = [{"collectionRunId": 101}]
                task_instance.get_task_states.return_value = {"run-1": states}
                with patch.dict(
                    callable_.__globals__,
                    {
                        "get_current_context": Mock(
                            return_value={"task_instance": task_instance}
                        )
                    },
                ):
                    self.assertEqual(callable_(), "fail_recheck_operation")

    def test_recheck_zero_targets_skip_failure_without_state_query(self):
        callable_ = self.recheck.task_dict[
            "choose_recheck_finalization_path"
        ].python_callable
        task_instance = Mock()
        task_instance.xcom_pull.return_value = []
        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(
                    return_value={"task_instance": task_instance}
                )
            },
        ):
            self.assertEqual(callable_(), "skip_recheck_failure")
        task_instance.get_task_states.assert_not_called()

    def test_window_preserves_first_page_before_total_count_validation(self):
        callable_ = self.window.task_dict["sync_first_base_amount_page"].python_callable
        sync_page = callable_.__globals__["sync_base_amount_page"]
        events = []
        source = {"payload": {"response": {"header": {"resultCode": "00"}}}}

        with patch.dict(
            sync_page.__globals__,
            {
                "collect_base_amount_window_source_payload": Mock(return_value=source),
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
                "_post_source_payload": Mock(side_effect=lambda payload: events.append("posted")),
                "get_base_amount_total_count": Mock(
                    side_effect=lambda payload: (
                        events.append("validated"),
                        (_ for _ in ()).throw(
                            sync_page.__globals__["BaseAmountPayloadError"](
                                "malformed totalCount"
                            )
                        ),
                    )[1]
                ),
            },
        ):
            with self.assertRaisesRegex(
                AirflowFailException, "response contract is invalid"
            ):
                sync_page(
                    {
                        "queryWindow": {"inqryBgnDt": "202608050000", "inqryEndDt": "202608050009"},
                        "pageNo": 1,
                        "numOfRows": 999,
                        "collectionRunId": 101,
                        "collectionOperation": "BASE_AMOUNT",
                    }
                )

        self.assertEqual(events, ["posted", "validated"])

    def test_manual_unclaimed_request_never_calls_nara(self):
        callable_ = self.manual.task_dict[
            "process_manual_request.collect_and_post_source"
        ].python_callable
        collect = Mock()
        with patch.dict(
            callable_.__globals__,
            {"collect_manual_base_amount_source_payload": collect},
        ):
            result = callable_({"requestId": 9, "claimed": False})

        self.assertEqual(result, {"status": "NOT_CLAIMED", "requestId": 9})
        collect.assert_not_called()

    def test_recheck_readiness_waits_and_rejects_missing_or_failed_results(self):
        callable_ = self.recheck.task_dict["wait_for_recheck_readiness"].python_callable
        targets = [{"collectionRunId": 101}, {"collectionRunId": 101}]
        base = {
            "pendingPayloadCount": 0,
            "failedPayloadCount": 0,
            "readyToComplete": True,
            "targetSummary": {
                "selectedTargetCount": 2,
                "sourcePayloadReceivedTargetCount": 2,
                "externalCallFailedTargetCount": 0,
                "missingTargetCount": 0,
            },
        }

        def invoke(payload):
            with patch.dict(
                callable_.__globals__,
                {
                    "fetch_collection_operation_readiness": Mock(return_value=payload),
                    "execute_remote_call": lambda **kwargs: kwargs["action"](),
                },
            ):
                return callable_(targets)

        self.assertTrue(invoke(base).is_done)
        self.assertFalse(invoke({**base, "pendingPayloadCount": 1, "readyToComplete": False}).is_done)
        with self.assertRaises(AirflowFailException):
            invoke({**base, "failedPayloadCount": 1})
        with self.assertRaises(AirflowFailException):
            invoke(
                {
                    **base,
                    "targetSummary": {**base["targetSummary"], "missingTargetCount": 1},
                }
            )
        with self.assertRaises(AirflowFailException):
            invoke(
                {
                    **base,
                    "targetSummary": {**base["targetSummary"], "selectedTargetCount": 3},
                }
            )

    def test_recheck_final_nara_failure_is_recorded_without_canceling_other_targets(self):
        callable_ = self.recheck.task_dict["sync_recheck_target"].python_callable
        report_failure = Mock(
            return_value={"technicalStatus": "RETRY_WAIT", "requestKey": "key-1"}
        )
        target = {
            "collectionRunId": 101,
            "bidNoticeId": 55,
            "bidNtceNo": "20260805001",
            "bidNtceOrd": "00",
            "targetType": "BASE_AMOUNT",
            "nextCheckAt": "2026-08-05T00:00:00+09:00",
            "requestKey": "key-1",
        }
        with patch.dict(
            os.environ,
            {
                "NARA_BASE_AMOUNT_NUM_OF_ROWS": "999",
                "NARA_BASE_AMOUNT_TIMEOUT_SECONDS": "10",
            },
            clear=False,
        ), patch.dict(
            callable_.__globals__,
            {
                "execute_remote_call_with_final_failure_outcome": Mock(
                    return_value=FinalRemoteCallFailure(
                        "NARA", RemoteErrorType.TIMEOUT
                    )
                ),
                "report_base_amount_automatic_collection_failure": report_failure,
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
            },
        ):
            self.assertIsNone(callable_(target))

        report_failure.assert_called_once()
        self.assertEqual(report_failure.call_args.kwargs["request_key"], "key-1")
        self.assertEqual(report_failure.call_args.kwargs["error_code"], "NARA_TIMEOUT")


if __name__ == "__main__":
    unittest.main()
