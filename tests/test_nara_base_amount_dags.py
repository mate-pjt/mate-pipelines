import os
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.base_amount import (
    manual_flow,
    manual_runtime,
    recheck_flow,
    recheck_runtime,
    shared_runtime,
    window_flow,
    window_runtime,
)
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


def edge_signature(dag):
    return {
        (upstream_task_id, task.task_id)
        for task in dag.tasks
        for upstream_task_id in task.upstream_task_ids
    }


def param_values(dag):
    return {
        name: getattr(param, "value", param)
        for name, param in dag.params.items()
    }


WINDOW_GROUP_IDS = ("construction", "goods", "service")
WINDOW_GROUP_EDGES = {
    ("create_collection_run", "build_first_base_amount_page_plan"),
    ("create_collection_run", "wait_for_base_amount_readiness"),
    ("create_collection_run", "complete_base_amount_operation"),
    ("create_collection_run", "choose_base_amount_finalization_path"),
    ("build_first_base_amount_page_plan", "sync_first_base_amount_page"),
    ("build_first_base_amount_page_plan", "build_remaining_base_amount_page_plans"),
    ("build_first_base_amount_page_plan", "choose_base_amount_finalization_path"),
    ("sync_first_base_amount_page", "build_remaining_base_amount_page_plans"),
    ("sync_first_base_amount_page", "wait_for_base_amount_readiness"),
    ("sync_first_base_amount_page", "choose_base_amount_finalization_path"),
    ("build_remaining_base_amount_page_plans", "sync_remaining_base_amount_page"),
    ("build_remaining_base_amount_page_plans", "choose_base_amount_finalization_path"),
    ("sync_remaining_base_amount_page", "wait_for_base_amount_readiness"),
    ("sync_remaining_base_amount_page", "choose_base_amount_finalization_path"),
    ("wait_for_base_amount_readiness", "complete_base_amount_operation"),
    ("wait_for_base_amount_readiness", "choose_base_amount_finalization_path"),
    ("complete_base_amount_operation", "choose_base_amount_finalization_path"),
    ("choose_base_amount_finalization_path", "fail_base_amount_operation"),
    ("choose_base_amount_finalization_path", "skip_base_amount_failure"),
}
WINDOW_EDGES = {
    ("build_collection_window", f"{group_id}.create_collection_run")
    for group_id in WINDOW_GROUP_IDS
} | {
    (f"{group_id}.{upstream}", f"{group_id}.{downstream}")
    for group_id in WINDOW_GROUP_IDS
    for upstream, downstream in WINDOW_GROUP_EDGES
}

RECHECK_EDGES = {
    ("build_recheck_window", "create_recheck_run"),
    ("build_recheck_window", "choose_recheck_finalization_path"),
    ("create_recheck_run", "sync_recheck_target"),
    ("create_recheck_run", "wait_for_recheck_readiness"),
    ("create_recheck_run", "complete_recheck_operation"),
    ("create_recheck_run", "choose_recheck_finalization_path"),
    ("sync_recheck_target", "wait_for_recheck_readiness"),
    ("sync_recheck_target", "choose_recheck_finalization_path"),
    ("wait_for_recheck_readiness", "complete_recheck_operation"),
    ("wait_for_recheck_readiness", "choose_recheck_finalization_path"),
    ("complete_recheck_operation", "assert_recheck_complete_status"),
    ("complete_recheck_operation", "choose_recheck_finalization_path"),
    ("assert_recheck_complete_status", "choose_recheck_finalization_path"),
    ("choose_recheck_finalization_path", "fail_recheck_operation"),
    ("choose_recheck_finalization_path", "skip_recheck_failure"),
}

MANUAL_EDGES = {
    ("resolve_manual_request_ids", "process_manual_request.claim"),
    ("process_manual_request.claim", "process_manual_request.collect_and_post_source"),
    ("process_manual_request.claim", "process_manual_request.report_nara_failure_if_needed"),
    ("process_manual_request.claim", "process_manual_request.wait_for_readiness"),
    ("process_manual_request.claim", "process_manual_request.complete_operation"),
    (
        "process_manual_request.collect_and_post_source",
        "process_manual_request.report_nara_failure_if_needed",
    ),
    (
        "process_manual_request.report_nara_failure_if_needed",
        "process_manual_request.wait_for_readiness",
    ),
    (
        "process_manual_request.report_nara_failure_if_needed",
        "process_manual_request.complete_operation",
    ),
    (
        "process_manual_request.report_nara_failure_if_needed",
        "process_manual_request.assert_final_outcome",
    ),
    ("process_manual_request.wait_for_readiness", "process_manual_request.complete_operation"),
    ("process_manual_request.complete_operation", "process_manual_request.assert_final_outcome"),
}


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

    def test_all_three_dags_preserve_metadata(self):
        cases = (
            (
                self.window_bag,
                self.window,
                "mate-base-amount-window",
                "*/5 * * * *",
                1,
                "Collect construction, goods, and service base amounts from Nara.",
                {
                    "window_minutes": 5,
                    "overlap_minutes": 5,
                    "window_start": "",
                    "window_end": "",
                    "num_of_rows": "",
                },
                {"mate", "nara", "bid-notice", "base-amount"},
            ),
            (
                self.recheck_bag,
                self.recheck,
                "mate-base-amount-recheck",
                "2-59/5 * * * *",
                1,
                "Recheck business-typed base amounts and construction A-values.",
                {"limit": 100},
                {"mate", "nara", "bid-notice", "base-amount", "recheck"},
            ),
            (
                self.manual_bag,
                self.manual,
                "mate-base-amount-manual",
                "4-59/5 * * * *",
                4,
                "Process manual base-amount and A-value collection requests.",
                {},
                {"mate", "nara", "bid-notice", "base-amount", "manual"},
            ),
        )

        for bag, dag, dag_id, schedule, max_active_runs, description, params, tags in cases:
            with self.subTest(dag_id=dag_id):
                self.assertEqual(bag.import_errors, {})
                self.assertEqual(dag.dag_id, dag_id)
                self.assertIn(schedule, repr(dag.timetable))
                self.assertEqual(dag.max_active_runs, max_active_runs)
                self.assertFalse(dag.catchup)
                self.assertEqual(dag.description, description)
                self.assertEqual(
                    dag.start_date,
                    pendulum.datetime(2026, 1, 1, tz="Asia/Seoul"),
                )
                self.assertEqual(dag.default_args, {"owner": "mate-pipelines", "retries": 1})
                self.assertEqual(param_values(dag), params)
                self.assertEqual(set(dag.tags), tags)

    def test_all_three_dags_preserve_exact_task_and_dependency_signatures(self):
        for dag, expected_edges in (
            (self.window, WINDOW_EDGES),
            (self.recheck, RECHECK_EDGES),
            (self.manual, MANUAL_EDGES),
        ):
            with self.subTest(dag_id=dag.dag_id):
                self.assertEqual(edge_signature(dag), expected_edges)
                expected_task_ids = {
                    task_id
                    for edge in expected_edges
                    for task_id in edge
                }
                self.assertEqual(set(dag.task_dict), expected_task_ids)

    def test_dynamic_mapping_and_manual_task_group_identity_are_preserved(self):
        for group_id in WINDOW_GROUP_IDS:
            with self.subTest(group_id=group_id):
                self.assertEqual(
                    type(
                        self.window.task_dict[
                            f"{group_id}.sync_remaining_base_amount_page"
                        ]
                    ).__name__,
                    "DecoratedMappedOperator",
                )
                self.assertEqual(
                    self.window.task_group.children[group_id].group_id,
                    group_id,
                )
        self.assertEqual(
            type(self.recheck.task_dict["sync_recheck_target"]).__name__,
            "DecoratedMappedOperator",
        )
        manual_group = self.manual.task_group.children["process_manual_request"]
        self.assertEqual(type(manual_group).__name__, "MappedTaskGroup")
        self.assertEqual(manual_group.group_id, "process_manual_request")
        self.assertNotIn("choose_base_amount_finalization_path", self.manual.task_dict)
        self.assertNotIn("choose_recheck_finalization_path", self.manual.task_dict)

    def test_nara_tasks_use_shared_pool_retry_policy_and_priorities(self):
        cases = tuple(
            (self.window, f"{group_id}.{task_id}", 50)
            for group_id in WINDOW_GROUP_IDS
            for task_id in (
                "sync_first_base_amount_page",
                "sync_remaining_base_amount_page",
            )
        ) + (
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

    def test_xcom_and_terminal_assertion_contracts_are_preserved(self):
        cases = tuple(
            (self.window, f"{group_id}.{task_id}")
            for group_id in WINDOW_GROUP_IDS
            for task_id in (
                "sync_remaining_base_amount_page",
                "complete_base_amount_operation",
            )
        ) + (
            (self.recheck, "sync_recheck_target"),
            (self.recheck, "assert_recheck_complete_status"),
            (self.recheck, "fail_recheck_operation"),
            (self.recheck, "skip_recheck_failure"),
            (self.manual, "process_manual_request.complete_operation"),
            (self.manual, "process_manual_request.assert_final_outcome"),
        )
        for dag, task_id in cases:
            with self.subTest(task_id=task_id):
                self.assertFalse(task_setting(dag.task_dict[task_id], "do_xcom_push"))

        for group_id in WINDOW_GROUP_IDS:
            self.assertTrue(
                task_setting(
                    self.window.task_dict[
                        f"{group_id}.sync_first_base_amount_page"
                    ],
                    "do_xcom_push",
                )
            )
        self.assertTrue(
            task_setting(self.recheck.task_dict["complete_recheck_operation"], "do_xcom_push")
        )
        self.assertEqual(
            task_setting(self.recheck.task_dict["assert_recheck_complete_status"], "retries"),
            0,
        )
        self.assertEqual(
            task_setting(
                self.manual.task_dict["process_manual_request.assert_final_outcome"],
                "retries",
            ),
            0,
        )

    def test_readiness_is_reschedule_and_precedes_completion(self):
        cases = tuple(
            (
                self.window,
                f"{group_id}.wait_for_base_amount_readiness",
                f"{group_id}.complete_base_amount_operation",
            )
            for group_id in WINDOW_GROUP_IDS
        ) + (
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
                self.assertEqual(sensor.poke_interval, 60)
                self.assertEqual(sensor.timeout, 30 * 60)
                self.assertFalse(sensor.soft_fail)
                self.assertIn(complete_id, sensor.downstream_task_ids)

        for group_id in WINDOW_GROUP_IDS:
            self.assertEqual(
                self.window.task_dict[
                    f"{group_id}.wait_for_base_amount_readiness"
                ].trigger_rule.value,
                "none_failed_min_one_success",
            )
        self.assertEqual(
            self.recheck.task_dict["wait_for_recheck_readiness"].trigger_rule.value,
            "all_done",
        )
        self.assertEqual(
            self.manual.task_dict[
                "process_manual_request.wait_for_readiness"
            ].trigger_rule.value,
            "all_success",
        )

    def test_window_failure_finalizer_observes_required_execution(self):
        self.assertEqual(
            window_flow.WINDOW_TASK_GROUP_IDS,
            {
                "CONSTRUCTION": "construction",
                "GOODS": "goods",
                "SERVICE": "service",
            },
        )
        for group_id in WINDOW_GROUP_IDS:
            with self.subTest(group_id=group_id):
                finalizer = self.window.task_dict[
                    f"{group_id}.choose_base_amount_finalization_path"
                ]
                self.assertEqual(finalizer.trigger_rule.value, "all_done")
                self.assertEqual(
                    finalizer.downstream_task_ids,
                    {
                        f"{group_id}.fail_base_amount_operation",
                        f"{group_id}.skip_base_amount_failure",
                    },
                )

        for upstream, downstream in WINDOW_EDGES:
            if upstream != "build_collection_window":
                self.assertEqual(
                    upstream.split(".", 1)[0],
                    downstream.split(".", 1)[0],
                )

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

    def test_parse_is_deterministic_and_has_no_runtime_config_or_http_side_effects(self):
        script = textwrap.dedent(
            """
            import os
            from contextlib import ExitStack
            from unittest.mock import patch

            from airflow.dag_processing.dagbag import DagBag

            dags = (
                ("nara_bid_notice_base_amount_window_sync.py", "mate-base-amount-window"),
                ("nara_bid_notice_base_amount_recheck.py", "mate-base-amount-recheck"),
                ("nara_bid_notice_base_amount_manual.py", "mate-base-amount-manual"),
            )

            def load_signatures():
                signatures = []
                for filename, dag_id in dags:
                    bag = DagBag(
                        dag_folder=os.path.join(os.environ["TEST_DAG_FOLDER"], filename),
                        include_examples=False,
                    )
                    assert bag.import_errors == {}, bag.import_errors
                    dag = bag.get_dag(dag_id)
                    signatures.append(
                        (
                            dag_id,
                            repr(dag.timetable),
                            tuple(
                                sorted(
                                    (
                                        task.task_id,
                                        tuple(sorted(task.upstream_task_ids)),
                                        tuple(sorted(task.downstream_task_ids)),
                                    )
                                    for task in dag.tasks
                                )
                            ),
                        )
                    )
                return signatures

            with ExitStack() as stack:
                for getter in (
                    "get_env",
                    "get_env_int",
                    "get_optional_env",
                    "get_required_env",
                ):
                    stack.enter_context(
                        patch(
                            f"mate_pipelines.runtime_config.{getter}",
                            side_effect=AssertionError(f"parse-time {getter} call"),
                        )
                    )
                stack.enter_context(
                    patch(
                        "requests.sessions.Session.request",
                        side_effect=AssertionError("parse-time HTTP call"),
                    )
                )
                first = load_signatures()
                second = load_signatures()

            assert first == second
            print("PARSE_OK")
            """
        )
        result = subprocess.run(  # noqa: S603 - 고정 인자만 쓰는 호출
            [sys.executable, "-c", script],
            check=False,
            capture_output=True,
            text=True,
            env={**os.environ, "TEST_DAG_FOLDER": str(DAG_FOLDER)},
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertIn("PARSE_OK", result.stdout)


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

    def test_window_builds_shared_overlap_and_business_specific_deterministic_keys(self):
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
        with patch.object(window_flow, "get_current_context", return_value=context):
            first = callable_()
            second = callable_()
        self.assertEqual(first, second)
        self.assertEqual(first["queryWindow"]["inqryBgnDt"], "202608050855")
        self.assertEqual(first["queryWindow"]["inqryEndDt"], "202608050904")
        contexts = {
            business_type: window_runtime.build_business_window_collection_context(
                first,
                business_type,
            )
            for business_type in ("CONSTRUCTION", "GOODS", "SERVICE")
        }
        self.assertEqual(
            contexts["CONSTRUCTION"]["collectionRunKey"],
            "NARA:BASE_AMOUNT:INCREMENTAL:202608050855:202608050904",
        )
        self.assertEqual(
            contexts["GOODS"]["collectionRunKey"],
            "NARA:BASE_AMOUNT:GOODS:INCREMENTAL:202608050855:202608050904",
        )
        self.assertEqual(
            contexts["SERVICE"]["collectionRunKey"],
            "NARA:BASE_AMOUNT:SERVICE:INCREMENTAL:202608050855:202608050904",
        )
        for business_type, collection_context in contexts.items():
            collection_context["collectionRunId"] = 101
            page_plan = window_runtime.build_first_window_page_plan(
                collection_context
            )
            self.assertEqual(page_plan["businessType"], business_type)
            self.assertEqual(page_plan["collectionRunId"], 101)

    def test_window_backfill_context_keeps_business_runs_separate(self):
        params = {
            "window_minutes": 5,
            "overlap_minutes": 5,
            "window_start": "2026-08-05T00:00:00+09:00",
            "window_end": "2026-08-05T00:09:00+09:00",
            "num_of_rows": "999",
        }
        logical_date = pendulum.datetime(2026, 8, 5, 9, 5, tz="Asia/Seoul")

        first = window_runtime.build_window_collection_context(params, logical_date)
        second = window_runtime.build_window_collection_context(params, logical_date)
        self.assertEqual(first, second)
        self.assertEqual(first["queryWindow"]["collectionMode"], "BACKFILL")
        self.assertEqual(first["queryWindow"]["inqryBgnDt"], "202608050000")
        self.assertEqual(first["queryWindow"]["inqryEndDt"], "202608050009")

        keys = {
            business_type: window_runtime.build_business_window_collection_context(
                first,
                business_type,
            )["collectionRunKey"]
            for business_type in ("CONSTRUCTION", "GOODS", "SERVICE")
        }
        self.assertEqual(len(set(keys.values())), 3)
        self.assertEqual(
            keys["CONSTRUCTION"],
            "NARA:BASE_AMOUNT:BACKFILL:202608050000:202608050009",
        )
        self.assertEqual(
            keys["GOODS"],
            "NARA:BASE_AMOUNT:GOODS:BACKFILL:202608050000:202608050009",
        )
        self.assertEqual(
            keys["SERVICE"],
            "NARA:BASE_AMOUNT:SERVICE:BACKFILL:202608050000:202608050009",
        )

        for invalid_params in (
            {**params, "window_end": ""},
            {**params, "window_start": ""},
            {
                **params,
                "window_start": "2026-08-05T00:10:00+09:00",
                "window_end": "2026-08-05T00:09:00+09:00",
            },
        ):
            with self.subTest(invalid_params=invalid_params):
                with self.assertRaises(ValueError):
                    window_runtime.build_window_collection_context(
                        invalid_params,
                        logical_date,
                    )

    def test_shared_backend_log_context_reads_operation_status(self):
        context = shared_runtime.backend_status_context(
            {
                "runStatus": "PARTIALLY_FAILED",
                "operationStatus": "PARTIALLY_FAILED",
            }
        )

        self.assertEqual(context.status, "PARTIALLY_FAILED")

    def test_manual_direct_request_wins_and_invalid_id_is_rejected(self):
        fetch_pending = Mock(return_value=[10])
        with patch.object(
            manual_runtime,
            "fetch_pending_base_amount_manual_request_ids",
            fetch_pending,
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ):
            self.assertEqual(manual_runtime.resolve_manual_request_ids_runtime(9), [9])
            self.assertEqual(manual_runtime.resolve_manual_request_ids_runtime("9"), [9])
        fetch_pending.assert_not_called()

        for value in (True, 0, -1, 1.5, "not-a-number"):
            with self.subTest(value=value):
                with self.assertRaises(AirflowFailException):
                    manual_runtime.resolve_manual_request_ids_runtime(value)

    def test_flow_tasks_delegate_to_mode_runtime_boundaries(self):
        window_plan = {"pageNo": 1}
        window_result = {"pageNo": 1, "totalCount": 0}
        with patch.object(
            window_flow,
            "sync_window_page",
            return_value=window_result,
        ) as sync_window_page:
            callable_ = self.window.task_dict[
                "construction.sync_first_base_amount_page"
            ].python_callable
            self.assertEqual(callable_(window_plan), window_result)
        sync_window_page.assert_called_once_with(window_plan)

        target = {"collectionRunId": 101}
        with patch.object(
            recheck_flow,
            "sync_recheck_target_runtime",
        ) as sync_recheck_target:
            callable_ = self.recheck.task_dict["sync_recheck_target"].python_callable
            self.assertIsNone(callable_(target))
        sync_recheck_target.assert_called_once_with(target)

        claim_context = {"requestId": 9, "claimed": False}
        outcome = {"status": "NOT_CLAIMED", "requestId": 9}
        with patch.object(
            manual_flow,
            "collect_and_post_manual_source",
            return_value=outcome,
        ) as collect_manual_source:
            callable_ = self.manual.task_dict[
                "process_manual_request.collect_and_post_source"
            ].python_callable
            self.assertEqual(callable_(claim_context), outcome)
        collect_manual_source.assert_called_once_with(claim_context)

    def test_recheck_zero_targets_short_circuit_and_failed_status_surfaces(self):
        backend_create = Mock(
            return_value={
                "collectionRunId": None,
                "selectedTargetCount": 0,
                "targets": [],
            }
        )
        with patch.object(
            recheck_runtime,
            "create_base_amount_recheck_run",
            backend_create,
        ), patch.object(
            recheck_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ), patch.dict(
            os.environ,
            {"MATE_BACKEND_BASE_URL": "http://backend"},
            clear=False,
        ):
            result = recheck_runtime.create_recheck_targets(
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
        with patch.object(
            recheck_flow,
            "is_recheck_ready",
            side_effect=AssertionError("empty target list must not poll Backend"),
        ):
            self.assertTrue(readiness([]).is_done)
        with patch.object(
            recheck_runtime,
            "complete_base_amount_recheck_operation",
            side_effect=AssertionError("empty target list must not complete Backend"),
        ):
            self.assertEqual(
                recheck_runtime.complete_recheck_targets([]),
                {"operationStatus": "EMPTY"},
            )

        recheck_runtime.assert_recheck_terminal_status(
            {"operationStatus": "COMPLETED"}
        )
        recheck_runtime.assert_recheck_terminal_status(
            {"operationStatus": "PARTIALLY_FAILED"}
        )
        recheck_runtime.assert_recheck_terminal_status({"operationStatus": "EMPTY"})
        with self.assertRaises(AirflowFailException):
            recheck_runtime.assert_recheck_terminal_status(
                {"operationStatus": "FAILED"}
            )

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

        with patch.object(
            recheck_flow,
            "get_current_context",
            return_value={"task_instance": task_instance},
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
                with patch.object(
                    recheck_flow,
                    "get_current_context",
                    return_value={"task_instance": task_instance},
                ):
                    self.assertEqual(callable_(), "fail_recheck_operation")

    def test_recheck_zero_targets_skip_failure_without_state_query(self):
        callable_ = self.recheck.task_dict[
            "choose_recheck_finalization_path"
        ].python_callable
        task_instance = Mock()
        task_instance.xcom_pull.return_value = []
        with patch.object(
            recheck_flow,
            "get_current_context",
            return_value={"task_instance": task_instance},
        ):
            self.assertEqual(callable_(), "skip_recheck_failure")
        task_instance.get_task_states.assert_not_called()

    def test_window_finalizer_handles_mapped_state_keys_and_zero_length_mapping(self):
        task_group_id = "goods"
        callable_ = self.window.task_dict[
            f"{task_group_id}.choose_base_amount_finalization_path"
        ].python_callable
        required_non_mapped = {
            f"{task_group_id}.{task_id}": TaskInstanceState.SUCCESS
            for task_id in (
                "create_collection_run",
                "build_first_base_amount_page_plan",
                "sync_first_base_amount_page",
                "build_remaining_base_amount_page_plans",
                "wait_for_base_amount_readiness",
                "complete_base_amount_operation",
            )
        }

        cases = (
            (
                {
                    **required_non_mapped,
                    f"{task_group_id}.sync_remaining_base_amount_page_0": TaskInstanceState.SUCCESS,
                },
                f"{task_group_id}.skip_base_amount_failure",
            ),
            (
                {
                    **required_non_mapped,
                    f"{task_group_id}.sync_remaining_base_amount_page": TaskInstanceState.SKIPPED,
                },
                f"{task_group_id}.skip_base_amount_failure",
            ),
            (
                {
                    **required_non_mapped,
                    f"{task_group_id}.sync_remaining_base_amount_page_0": TaskInstanceState.FAILED,
                },
                f"{task_group_id}.fail_base_amount_operation",
            ),
            (
                {
                    key: value
                    for key, value in required_non_mapped.items()
                    if key
                    != f"{task_group_id}.complete_base_amount_operation"
                },
                f"{task_group_id}.fail_base_amount_operation",
            ),
        )
        for states, expected_path in cases:
            with self.subTest(states=states, expected_path=expected_path):
                task_instance = Mock(dag_id=self.window.dag_id, run_id="run-1")
                task_instance.get_task_states.return_value = {"run-1": states}
                with patch.object(
                    window_flow,
                    "get_current_context",
                    return_value={"task_instance": task_instance},
                ):
                    self.assertEqual(callable_(), expected_path)
                self.assertEqual(
                    set(
                        task_instance.get_task_states.call_args.kwargs[
                            "task_ids"
                        ]
                    ),
                    {
                        f"{task_group_id}.{task_id}"
                        for task_id in window_flow.REQUIRED_GROUP_EXECUTION_TASK_IDS
                    },
                )

    def test_window_preserves_first_page_before_total_count_validation(self):
        events = []
        source = {"payload": {"response": {"header": {"resultCode": "00"}}}}

        def invalid_total_count(payload):
            events.append("validated")
            raise window_runtime.BaseAmountPayloadError("malformed totalCount")

        with patch.object(
            window_runtime,
            "collect_base_amount_window_source_payload",
            return_value=source,
        ), patch.object(
            window_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ), patch.object(
            window_runtime,
            "post_source_payload_to_backend",
            side_effect=lambda **kwargs: events.append("posted"),
        ), patch.object(
            window_runtime,
            "get_base_amount_total_count",
            side_effect=invalid_total_count,
        ), patch.dict(
            os.environ,
            {
                "MATE_BACKEND_BASE_URL": "http://backend",
                "NARA_SERVICE_KEY": "test-key",
            },
            clear=False,
        ):
            with self.assertRaisesRegex(
                AirflowFailException, "response contract is invalid"
            ):
                window_runtime.sync_window_page(
                    {
                        "queryWindow": {
                            "inqryBgnDt": "202608050000",
                            "inqryEndDt": "202608050009",
                        },
                        "pageNo": 1,
                        "numOfRows": 999,
                        "collectionRunId": 101,
                        "collectionOperation": "BASE_AMOUNT",
                        "businessType": "GOODS",
                    }
                )

        self.assertEqual(events, ["posted", "validated"])

    def test_window_runtime_selects_each_business_endpoint_and_returns_only_control_data(self):
        raw_payload = {
            "response": {
                "header": {"resultCode": "00"},
                "body": {
                    "totalCount": 2,
                    "items": {
                        "item": [
                            {"bidClsfcNo": "1", "bssamt": "100"},
                            {"bidClsfcNo": "2", "bssamt": "200"},
                        ]
                    },
                },
            }
        }
        endpoints = {
            "CONSTRUCTION": "https://nara.test/construction-base",
            "GOODS": "https://nara.test/goods-base",
            "SERVICE": "https://nara.test/service-base",
        }
        env = {
            "MATE_BACKEND_BASE_URL": "http://backend",
            "NARA_SERVICE_KEY": "test-key",
            "NARA_CONSTRUCTION_BASE_AMOUNT_URL": endpoints["CONSTRUCTION"],
            "NARA_GOODS_BASE_AMOUNT_URL": endpoints["GOODS"],
            "NARA_SERVICE_BASE_AMOUNT_URL": endpoints["SERVICE"],
        }

        collector = Mock(
            side_effect=lambda **kwargs: {
                "businessType": kwargs["business_type"],
                "requestKey": f"key-{kwargs['business_type']}",
                "collectionRunId": kwargs["collection_run_id"],
                "requestParams": {"pageNo": kwargs["page_no"]},
                "payload": raw_payload,
            }
        )
        posted_payloads = []
        with patch.dict(os.environ, env, clear=False), patch.object(
            window_runtime,
            "collect_base_amount_window_source_payload",
            collector,
        ), patch.object(
            window_runtime,
            "post_source_payload_to_backend",
            side_effect=lambda **kwargs: posted_payloads.append(
                kwargs["request_payload"]
            ),
        ), patch.object(
            window_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ):
            results = {}
            for index, business_type in enumerate(endpoints, start=1):
                with self.subTest(business_type=business_type):
                    results[business_type] = window_runtime.sync_window_page(
                        {
                            "queryWindow": {
                                "inqryBgnDt": "202608050000",
                                "inqryEndDt": "202608050009",
                            },
                            "pageNo": 1,
                            "numOfRows": 999,
                            "collectionRunId": 100 + index,
                            "collectionOperation": "BASE_AMOUNT",
                            "businessType": business_type,
                        }
                    )

        self.assertEqual(
            [call.kwargs["nara_base_url"] for call in collector.call_args_list],
            list(endpoints.values()),
        )
        self.assertEqual(
            [call.kwargs["business_type"] for call in collector.call_args_list],
            list(endpoints),
        )
        self.assertEqual(
            results,
            {
                "CONSTRUCTION": {"pageNo": 1, "totalCount": 2},
                "GOODS": {"pageNo": 1, "totalCount": 2},
                "SERVICE": {"pageNo": 1, "totalCount": 2},
            },
        )
        self.assertTrue(
            all("payload" not in control for control in results.values())
        )
        self.assertEqual(
            [payload["businessType"] for payload in posted_payloads],
            list(endpoints),
        )
        self.assertTrue(all(payload["payload"] is raw_payload for payload in posted_payloads))

    def test_window_failure_finalizer_uses_only_its_qualified_run_context(self):
        task_group_id = "service"
        callable_ = self.window.task_dict[
            f"{task_group_id}.fail_base_amount_operation"
        ].python_callable
        task_instance = Mock()
        task_instance.xcom_pull.return_value = {
            "collectionRunId": 303,
            "businessType": "SERVICE",
        }

        with patch.object(
            window_flow,
            "get_current_context",
            return_value={"task_instance": task_instance},
        ), patch.object(window_flow, "fail_window_operation") as fail_operation:
            with self.assertRaisesRegex(
                AirflowFailException,
                "finalized as failed",
            ):
                callable_()

        task_instance.xcom_pull.assert_called_once_with(
            task_ids="service.create_collection_run"
        )
        fail_operation.assert_called_once_with(303)

    def test_window_failure_before_run_creation_never_fails_an_unrelated_run(self):
        callable_ = self.window.task_dict[
            "goods.fail_base_amount_operation"
        ].python_callable
        task_instance = Mock()

        for invalid_context in (None, {}, {"collectionRunId": True}, {"collectionRunId": 0}):
            with self.subTest(invalid_context=invalid_context):
                task_instance.reset_mock()
                task_instance.xcom_pull.return_value = invalid_context
                with patch.object(
                    window_flow,
                    "get_current_context",
                    return_value={"task_instance": task_instance},
                ), patch.object(
                    window_flow,
                    "fail_window_operation",
                ) as fail_operation:
                    with self.assertRaisesRegex(
                        AirflowFailException,
                        "before a Collection Run was created",
                    ):
                        callable_()
                task_instance.xcom_pull.assert_called_once_with(
                    task_ids="goods.create_collection_run"
                )
                fail_operation.assert_not_called()

    def test_recheck_runtime_selects_each_business_endpoint(self):
        raw_payload = {
            "response": {
                "header": {"resultCode": "00"},
                "body": {"totalCount": 0, "items": {"item": []}},
            }
        }
        endpoints = {
            "CONSTRUCTION": "https://nara.test/construction-base",
            "GOODS": "https://nara.test/goods-base",
            "SERVICE": "https://nara.test/service-base",
        }
        env = {
            "MATE_BACKEND_BASE_URL": "http://backend",
            "NARA_SERVICE_KEY": "test-key",
            "NARA_CONSTRUCTION_BASE_AMOUNT_URL": endpoints["CONSTRUCTION"],
            "NARA_GOODS_BASE_AMOUNT_URL": endpoints["GOODS"],
            "NARA_SERVICE_BASE_AMOUNT_URL": endpoints["SERVICE"],
        }
        collector = Mock(
            side_effect=lambda **kwargs: {
                "businessType": kwargs["business_type"],
                "requestKey": kwargs["request_key"],
                "payload": raw_payload,
            }
        )

        with patch.dict(os.environ, env, clear=False), patch.object(
            recheck_runtime,
            "collect_automatic_base_amount_source_payload",
            collector,
        ), patch.object(
            recheck_runtime,
            "post_source_payload_to_backend",
            return_value={"status": "ACCEPTED"},
        ), patch.object(
            recheck_runtime,
            "execute_remote_call_with_final_failure_outcome",
            side_effect=lambda **kwargs: kwargs["action"](),
        ), patch.object(
            recheck_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ):
            for index, business_type in enumerate(endpoints, start=1):
                with self.subTest(business_type=business_type):
                    recheck_runtime.sync_recheck_target_runtime(
                        {
                            "collectionRunId": 100 + index,
                            "bidNoticeId": 200 + index,
                            "bidNtceNo": f"2026080500{index}",
                            "bidNtceOrd": "00",
                            "targetType": "BASE_AMOUNT",
                            "businessType": business_type,
                            "nextCheckAt": "2026-08-05T00:00:00+09:00",
                            "requestKey": f"key-{business_type}",
                        }
                    )

        self.assertEqual(
            [call.kwargs["base_amount_url"] for call in collector.call_args_list],
            list(endpoints.values()),
        )
        self.assertEqual(
            [call.kwargs["business_type"] for call in collector.call_args_list],
            list(endpoints),
        )

    def test_manual_unclaimed_request_never_calls_nara(self):
        collect = Mock()
        with patch.object(
            manual_runtime,
            "collect_manual_base_amount_source_payload",
            collect,
        ):
            result = manual_runtime.collect_and_post_manual_source(
                {"requestId": 9, "claimed": False}
            )

        self.assertEqual(result, {"status": "NOT_CLAIMED", "requestId": 9})
        collect.assert_not_called()

    def test_nonconstruction_a_value_contract_fails_before_nara_call(self):
        invalid_target = {
            "claimed": True,
            "requestId": 9,
            "collectionRunId": 101,
            "businessType": "GOODS",
            "targetType": "A_VALUE",
        }
        with patch.object(
            manual_runtime,
            "execute_remote_call_with_final_failure_outcome",
        ) as manual_call:
            with self.assertRaisesRegex(
                AirflowFailException,
                "businessType or targetType",
            ):
                manual_runtime.collect_and_post_manual_source(invalid_target)
        manual_call.assert_not_called()

        with patch.object(
            recheck_runtime,
            "execute_remote_call_with_final_failure_outcome",
        ) as recheck_call:
            with self.assertRaisesRegex(
                AirflowFailException,
                "businessType or targetType",
            ):
                recheck_runtime.sync_recheck_target_runtime(invalid_target)
        recheck_call.assert_not_called()

    def test_manual_claim_fencing_is_forwarded_to_successful_nara_collection(self):
        claim_context = {
            "claimed": True,
            "requestId": 9,
            "requestKey": "manual-request-key-9",
            "processingToken": "manual-processing-token-9",
            "collectionRunId": 101,
            "bidNoticeId": 55,
            "bidNtceNo": "20260805001",
            "bidNtceOrd": "00",
            "targetType": "BASE_AMOUNT",
            "businessType": "GOODS",
        }
        collect = Mock(
            return_value={
                "payload": {
                    "response": {
                        "header": {"resultCode": "00"},
                        "body": {"totalCount": 1, "items": {"item": [{}]}},
                    }
                }
            }
        )

        with patch.dict(
            os.environ,
            {
                "MATE_BACKEND_BASE_URL": "http://backend",
                "NARA_SERVICE_KEY": "test-key",
                "NARA_GOODS_BASE_AMOUNT_URL": "https://nara.test/goods-base",
            },
            clear=False,
        ), patch.object(
            manual_runtime,
            "collect_manual_base_amount_source_payload",
            collect,
        ), patch.object(
            manual_runtime,
            "post_source_payload_to_backend",
            return_value={"status": "ACCEPTED"},
        ), patch.object(
            manual_runtime,
            "execute_remote_call_with_final_failure_outcome",
            side_effect=lambda **kwargs: kwargs["action"](),
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ):
            outcome = manual_runtime.collect_and_post_manual_source(claim_context)

        self.assertEqual(outcome["status"], manual_runtime.SOURCE_ACCEPTED)
        collect.assert_called_once()
        self.assertEqual(
            collect.call_args.kwargs["request_key"],
            claim_context["requestKey"],
        )
        self.assertEqual(
            collect.call_args.kwargs["manual_processing_token"],
            claim_context["processingToken"],
        )
        self.assertEqual(collect.call_args.kwargs["business_type"], "GOODS")
        self.assertEqual(
            collect.call_args.kwargs["base_amount_url"],
            "https://nara.test/goods-base",
        )

    def test_manual_claim_fencing_is_forwarded_after_final_nara_failure(self):
        claim_context = {
            "claimed": True,
            "requestId": 9,
            "requestKey": "manual-request-key-9",
            "processingToken": "manual-processing-token-9",
            "collectionRunId": 101,
            "bidNoticeId": 55,
            "bidNtceNo": "20260805001",
            "bidNtceOrd": "00",
            "targetType": "BASE_AMOUNT",
            "businessType": "SERVICE",
        }
        report_failure = Mock(return_value={"technicalStatus": "FAILED"})

        with patch.dict(
            os.environ,
            {"MATE_BACKEND_BASE_URL": "http://backend"},
            clear=False,
        ), patch.object(
            manual_runtime,
            "execute_remote_call_with_final_failure_outcome",
            return_value=FinalRemoteCallFailure("NARA", RemoteErrorType.TIMEOUT),
        ), patch.object(
            manual_runtime,
            "report_base_amount_manual_collection_failure",
            report_failure,
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ):
            source_outcome = manual_runtime.collect_and_post_manual_source(
                claim_context
            )
            final_outcome = manual_runtime.report_manual_nara_failure(
                claim_context,
                source_outcome,
            )

        self.assertEqual(
            final_outcome["status"],
            manual_runtime.NARA_FAILURE_REPORTED,
        )
        report_failure.assert_called_once()
        self.assertEqual(
            report_failure.call_args.kwargs["request_key"],
            claim_context["requestKey"],
        )
        self.assertEqual(
            report_failure.call_args.kwargs["manual_processing_token"],
            claim_context["processingToken"],
        )
        self.assertEqual(
            report_failure.call_args.kwargs["business_type"],
            "SERVICE",
        )

    def test_manual_reported_nara_failure_skips_completion_and_fails_request(self):
        claim_context = {"requestId": 9, "claimed": True}
        outcome = {
            "status": manual_runtime.NARA_FAILURE_REPORTED,
            "requestId": 9,
            "errorType": "TIMEOUT",
        }
        readiness = self.manual.task_dict[
            "process_manual_request.wait_for_readiness"
        ].python_callable
        complete = self.manual.task_dict[
            "process_manual_request.complete_operation"
        ].python_callable
        assertion = self.manual.task_dict[
            "process_manual_request.assert_final_outcome"
        ].python_callable

        with patch.object(
            manual_flow,
            "is_manual_ready",
            side_effect=AssertionError("reported Nara failure must not poll Backend"),
        ), patch.object(
            manual_flow,
            "complete_manual_operation",
            side_effect=AssertionError("reported Nara failure must not complete Backend"),
        ):
            self.assertTrue(readiness(claim_context, outcome).is_done)
            self.assertIsNone(complete(claim_context, outcome))
        with self.assertRaisesRegex(AirflowFailException, "reported to Backend"):
            assertion(outcome)

    def test_recheck_readiness_waits_and_rejects_missing_or_failed_results(self):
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
            with patch.object(
                recheck_runtime,
                "fetch_collection_operation_readiness",
                return_value=payload,
            ), patch.object(
                recheck_runtime,
                "execute_remote_call",
                side_effect=lambda **kwargs: kwargs["action"](),
            ), patch.dict(
                os.environ,
                {"MATE_BACKEND_BASE_URL": "http://backend"},
                clear=False,
            ):
                return recheck_runtime.is_recheck_ready(targets)

        self.assertTrue(invoke(base))
        self.assertFalse(
            invoke({**base, "pendingPayloadCount": 1, "readyToComplete": False})
        )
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
        report_failure = Mock(
            return_value={"technicalStatus": "RETRY_WAIT", "requestKey": "key-1"}
        )
        target = {
            "collectionRunId": 101,
            "bidNoticeId": 55,
            "bidNtceNo": "20260805001",
            "bidNtceOrd": "00",
            "targetType": "BASE_AMOUNT",
            "businessType": "GOODS",
            "nextCheckAt": "2026-08-05T00:00:00+09:00",
            "requestKey": "key-1",
        }
        with patch.dict(
            os.environ,
            {
                "NARA_BASE_AMOUNT_NUM_OF_ROWS": "999",
                "NARA_BASE_AMOUNT_TIMEOUT_SECONDS": "10",
                "MATE_BACKEND_BASE_URL": "http://backend",
            },
            clear=False,
        ), patch.object(
            recheck_runtime,
            "execute_remote_call_with_final_failure_outcome",
            return_value=FinalRemoteCallFailure("NARA", RemoteErrorType.TIMEOUT),
        ), patch.object(
            recheck_runtime,
            "report_base_amount_automatic_collection_failure",
            report_failure,
        ), patch.object(
            recheck_runtime,
            "execute_remote_call",
            side_effect=lambda **kwargs: kwargs["action"](),
        ):
            self.assertIsNone(recheck_runtime.sync_recheck_target_runtime(target))

        report_failure.assert_called_once()
        self.assertEqual(report_failure.call_args.kwargs["request_key"], "key-1")
        self.assertEqual(report_failure.call_args.kwargs["error_code"], "NARA_TIMEOUT")
        self.assertEqual(report_failure.call_args.kwargs["business_type"], "GOODS")


if __name__ == "__main__":
    unittest.main()
