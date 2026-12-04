import os
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pendulum
from airflow.dag_processing.dagbag import DagBag

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))
PLAN = "build_industry_collection_plan"
REGISTER = "register_industry_sync_run"
FIRST = "collect_first_industry_master_page"
POST_FIRST = "post_first_industry_source_payload_to_backend"
PLANS = "build_remaining_industry_page_plans"
REST = "collect_remaining_industry_master_page"
POST_REST = "post_remaining_industry_source_payload_to_backend"
JOIN = "all_industry_pages_delivered"
READY = "wait_for_industry_sync_readiness"
COMPLETE = "complete_industry_sync_run"
EXPECTED_EDGES = {
    (PLAN, REGISTER), (REGISTER, FIRST), (REGISTER, POST_FIRST), (REGISTER, PLANS),
    (REGISTER, POST_REST), (REGISTER, READY), (REGISTER, COMPLETE),
    (FIRST, POST_FIRST), (POST_FIRST, PLANS), (POST_FIRST, POST_REST),
    (POST_FIRST, JOIN), (POST_FIRST, READY), (POST_FIRST, COMPLETE),
    (PLANS, REST), (PLANS, JOIN), (REST, POST_REST), (POST_REST, JOIN),
    (JOIN, READY), (READY, COMPLETE),
}


def task_setting(task, name, default=None):
    value = getattr(task, name, None)
    return value if value is not None else getattr(task, "partial_kwargs", {}).get(name, default)


class NaraIndustryMasterDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.bag = DagBag(dag_folder=str(DAG_FOLDER / "nara_industry_master_sync.py"), include_examples=False)
        cls.dag = cls.bag.dags["nara_industry_master_sync"]

    def test_metadata_preserves_schedule_and_defaults(self):
        self.assertEqual(self.bag.import_errors, {})
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.start_date, pendulum.datetime(2026, 1, 1, tz="Asia/Seoul"))
        self.assertEqual(self.dag.default_args, {"owner": "mate-pipelines", "retries": 1})
        self.assertEqual(dict(self.dag.params), {"snapshot_date": "", "page_no": 1, "num_of_rows": ""})
        self.assertEqual(self.dag.tags, {"mate", "nara", "industry-master"})
        self.assertIn("20 3 * * *", repr(self.dag.timetable))

    def test_exact_graph_and_publication_only_leaf(self):
        self.assertEqual(
            set(self.dag.task_dict), {PLAN, REGISTER, FIRST, POST_FIRST, PLANS, REST, POST_REST, JOIN, READY, COMPLETE}
        )
        actual = {(up, task.task_id) for task in self.dag.tasks for up in task.upstream_task_ids}
        self.assertEqual(actual, EXPECTED_EDGES)
        self.assertEqual({task.task_id for task in self.dag.leaves}, {COMPLETE})
        self.assertEqual(self.dag.task_dict[JOIN].trigger_rule.value, "none_failed_min_one_success")
        self.assertFalse(self.dag.task_dict[JOIN].do_xcom_push)
        for task_id in (READY, COMPLETE):
            self.assertEqual(self.dag.task_dict[task_id].trigger_rule.value, "all_success")

    def test_mapping_collect_policy_and_raw_return_logging(self):
        for task_id in (REST, POST_REST):
            self.assertEqual(type(self.dag.task_dict[task_id]).__name__, "DecoratedMappedOperator")
        for task_id in (FIRST, REST):
            task = self.dag.task_dict[task_id]
            self.assertEqual(task_setting(task, "pool"), "nara_api")
            self.assertEqual(task_setting(task, "priority_weight"), 1)
            self.assertEqual(str(task_setting(task, "weight_rule")), "absolute")
            self.assertEqual(task_setting(task, "retries"), 2)
            self.assertTrue(task_setting(task, "retry_exponential_backoff"))
            self.assertFalse(task_setting(task, "show_return_value_in_logs"))
            self.assertTrue(task_setting(task, "do_xcom_push", True))
            self.assertFalse(task_setting(task, "multiple_outputs", False))

    def test_backend_calls_and_waits_are_bounded(self):
        for task_id in (REGISTER, POST_FIRST, POST_REST, READY, COMPLETE):
            task = self.dag.task_dict[task_id]
            self.assertEqual(task_setting(task, "retries"), 1)
            self.assertEqual(task_setting(task, "retry_delay"), timedelta(seconds=60))
            self.assertEqual(task_setting(task, "execution_timeout"), timedelta(seconds=60))
        for task_id, timeout in ((READY, 1800), (COMPLETE, 600)):
            task = self.dag.task_dict[task_id]
            self.assertEqual(task.mode, "reschedule")
            self.assertEqual(task.timeout, timeout)
            self.assertEqual(task.poke_interval, 60)
            self.assertFalse(task.soft_fail)

    def test_import_does_not_read_runtime_configuration_or_call_external_io(self):
        with (
            patch.dict(os.environ, {}, clear=True),
            patch("mate_pipelines.industry_master.sync_runtime.get_env", side_effect=AssertionError("import env")),
            patch(
                "mate_pipelines.industry_master.sync_runtime.get_required_env",
                side_effect=AssertionError("import secret"),
            ),
            patch("requests.get", side_effect=AssertionError("import GET")),
            patch("requests.post", side_effect=AssertionError("import POST")),
        ):
            bag = DagBag(dag_folder=str(DAG_FOLDER / "nara_industry_master_sync.py"), include_examples=False)
        self.assertEqual(bag.import_errors, {})

    def test_task_uses_actual_run_identity(self):
        task = self.dag.task_dict[PLAN].python_callable
        context = {
            "params": {"snapshot_date": "2026-10-07", "page_no": 1, "num_of_rows": 2},
            "logical_date": None,
            "dag": SimpleNamespace(dag_id="actual"),
            "dag_run": SimpleNamespace(run_id="manual__actual"),
        }
        with patch.dict(task.__globals__, {"get_current_context": lambda: context}):
            result = task()
        from mate_pipelines.nara.keys import build_industry_producer_run_key
        self.assertEqual(result["producerRunKey"], build_industry_producer_run_key("actual", "manual__actual"))
