import os
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from airflow.dag_processing.dagbag import DagBag
from mate_pipelines.backend.client import BackendCollectionRunError


class BoundBackfillDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(__file__).resolve().parents[1]
        folder = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", root / "dags"))
        cls.bag = DagBag(dag_folder=str(folder / "nara_bid_backfill_sync.py"), include_examples=False)
        cls.dag = cls.bag.get_dag("nara_bid_backfill_sync")

    def test_static_graph_keeps_legacy_four_tasks_and_bound_pool(self):
        self.assertEqual(self.bag.import_errors, {})
        expected = {
            "build_backfill_window_plan",
            "select_backfill_window",
            "collect_bid_notice_page",
            "post_source_payload_to_backend",
            "select_backfill_execution",
            "execute_bound_attempt",
        }
        self.assertEqual(set(self.dag.task_ids), expected)
        for parent, child in (("build_backfill_window_plan", "select_backfill_window"),
                              ("select_backfill_window", "collect_bid_notice_page"),
                              ("collect_bid_notice_page", "post_source_payload_to_backend")):
            self.assertIn(parent, self.dag.get_task(child).upstream_task_ids)
        bound = self.dag.get_task("execute_bound_attempt")
        self.assertEqual(bound.pool, "nara_api")
        self.assertEqual(bound.retries, 0)
        self.assertEqual(bound.execution_timeout.total_seconds(), 1830)
        self.assertEqual(bound.upstream_task_ids, {"select_backfill_execution"})
        self.assertIsNone(self.dag.schedule)

    def test_branch_is_explicit_default_off_and_never_falls_back_from_malformed_bound(self):
        function = self.dag.get_task("select_backfill_execution").python_callable
        module = function.__module__
        conf = {"requestId": "1", "targetId": "2", "attemptId": "3"}
        with (
            patch(
                f"{module}.get_current_context",
                return_value={"dag_run": SimpleNamespace(conf=conf, run_id="mate_range_attempt_3")},
            ),
            patch.dict(os.environ, {}, clear=True),
        ):
            with self.assertRaises(BackendCollectionRunError):
                function()
            with patch.dict(os.environ, {"NARA_RANGE_BACKFILL_ENABLED": "true"}):
                self.assertEqual(function(), "execute_bound_attempt")
        with patch(
            f"{module}.get_current_context",
            return_value={"dag_run": SimpleNamespace(conf={"start_date": "2024-01-01"}, run_id="manual")},
        ):
            self.assertEqual(function(), "build_backfill_window_plan")

    def test_bound_task_loads_runtime_only_when_executed(self):
        function = self.dag.get_task("execute_bound_attempt").python_callable
        run = SimpleNamespace(conf={"requestId": "1", "targetId": "2", "attemptId": "3"}, run_id="mate_range_attempt_3")
        runtime = object()
        with (
            patch(f"{function.__module__}.get_current_context", return_value={"dag_run": run}),
            patch("mate_pipelines.backfill.bound_runtime_config.load_bound_runtime", return_value=runtime) as load,
            patch(
                "mate_pipelines.backfill.bound_execution.execute_bound_attempt", return_value={"status": "SUCCEEDED"}
            ) as execute,
            patch.dict(os.environ, {"NARA_RANGE_BACKFILL_ENABLED": "true"}),
        ):
            self.assertEqual(function(), {"status": "SUCCEEDED"})
        load.assert_called_once()
        self.assertIs(execute.call_args.kwargs["runtime"], runtime)
        self.assertEqual(execute.call_args.kwargs["conf"], run.conf)
