import os
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import pendulum
from airflow.dag_processing.dagbag import DagBag


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))


class NaraBidNoticeEnrichmentDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_bid_notice_enrichment_sync.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_bid_notice_enrichment_sync")

    def test_enrichment_dag_imports_without_errors(self):
        self.assertEqual(self.dagbag.import_errors, {})
        self.assertIsNotNone(self.dag)

    def test_enrichment_dag_metadata(self):
        self.assertEqual(self.dag.dag_id, "nara_bid_notice_enrichment_sync")
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.params["window_minutes"], 30)
        self.assertEqual(self.dag.params["collection_mode"], "INCREMENTAL")
        self.assertEqual(self.dag.tags, {"mate", "nara", "bid-notice", "enrichment"})
        self.assertIn("*/30 * * * *", repr(self.dag.timetable))

    def test_enrichment_dag_uses_configured_mate_pipeline_logger(self):
        task_callable = self.dag.task_dict["create_collection_run"].python_callable

        self.assertTrue(
            task_callable.__globals__["LOGGER"].name.startswith("mate.pipeline.")
        )

    def test_enrichment_dag_has_expected_tasks(self):
        self.assertEqual(
            set(self.dag.task_dict),
            {
                "build_collection_window",
                "create_collection_run",
                "build_first_bid_notice_page_plan",
                "collect_first_bid_notice_source_payload",
                "post_first_bid_notice_source_payload_to_backend",
                "build_remaining_bid_notice_page_plans",
                "collect_remaining_bid_notice_source_payload",
                "post_remaining_bid_notice_source_payload_to_backend",
                "complete_bid_notice_list_operation",
                "build_first_license_limit_page_plan",
                "collect_first_license_limit_source_payload",
                "post_first_license_limit_source_payload_to_backend",
                "build_remaining_license_limit_page_plans",
                "collect_remaining_license_limit_source_payload",
                "post_remaining_license_limit_source_payload_to_backend",
                "complete_license_limit_operation",
            },
        )

    def test_enrichment_dag_key_dependencies(self):
        tasks = self.dag.task_dict

        self.assertIn(
            "create_collection_run",
            tasks["build_collection_window"].downstream_task_ids,
        )
        self.assertIn(
            "collect_first_bid_notice_source_payload",
            tasks["build_first_bid_notice_page_plan"].downstream_task_ids,
        )
        self.assertIn(
            "complete_bid_notice_list_operation",
            tasks["post_first_bid_notice_source_payload_to_backend"].downstream_task_ids,
        )
        self.assertIn(
            "build_first_license_limit_page_plan",
            tasks["complete_bid_notice_list_operation"].downstream_task_ids,
        )
        self.assertIn(
            "complete_license_limit_operation",
            tasks["post_first_license_limit_source_payload_to_backend"].downstream_task_ids,
        )


class NaraBidNoticeEnrichmentTaskCallableTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_bid_notice_enrichment_sync.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_bid_notice_enrichment_sync")

    def task_callable(self, task_id):
        return self.dag.task_dict[task_id].python_callable

    def test_build_collection_window_uses_manual_window_params(self):
        task_callable = self.task_callable("build_collection_window")
        get_current_context = Mock(
            return_value={
                "params": {
                    "window_minutes": 30,
                    "overlap_minutes": 0,
                    "window_start": "2026-07-08T03:00:00+09:00",
                    "window_end": "2026-07-08T03:29:59+09:00",
                    "collection_mode": "MANUAL",
                    "bid_notice_num_of_rows": "500",
                    "license_limit_num_of_rows": "100",
                },
                "logical_date": pendulum.datetime(2026, 7, 8, 3, 30, tz="Asia/Seoul"),
            }
        )

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            result = task_callable()

        self.assertEqual(result["collectionRunKey"], "NARA:ENRICHMENT:MANUAL:202607080300:202607080329")
        self.assertEqual(result["bidNoticeNumOfRows"], 500)
        self.assertEqual(result["licenseLimitNumOfRows"], 100)

    def test_build_collection_window_rejects_invalid_incremental_window_params(self):
        task_callable = self.task_callable("build_collection_window")

        for param_name, value in (("window_minutes", 0), ("overlap_minutes", -1)):
            params = {
                "window_minutes": 30,
                "overlap_minutes": 0,
                "window_start": "",
                "window_end": "",
                "collection_mode": "INCREMENTAL",
                "bid_notice_num_of_rows": "500",
                "license_limit_num_of_rows": "100",
            }
            params[param_name] = value
            get_current_context = Mock(
                return_value={
                    "params": params,
                    "logical_date": pendulum.datetime(2026, 7, 8, 3, 30, tz="Asia/Seoul"),
                }
            )

            with self.subTest(param_name=param_name):
                with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
                    with self.assertRaisesRegex(ValueError, param_name):
                        task_callable()

    @patch.dict(
        os.environ,
        {"MATE_BACKEND_BASE_URL": "http://backend", "MATE_BACKEND_HTTP_TIMEOUT_SECONDS": "8"},
        clear=True,
    )
    def test_create_collection_run_uses_backend_contract(self):
        task_callable = self.task_callable("create_collection_run")
        create_run = Mock(return_value={"collectionRunId": "101"})
        collection_window = {
            "queryWindow": {
                "collectionMode": "INCREMENTAL",
                "windowStart": "2026-07-08T03:00:00+09:00",
                "windowEnd": "2026-07-08T03:29:59+09:00",
            },
            "collectionRunKey": "NARA:ENRICHMENT:INCREMENTAL:202607080300:202607080329",
        }

        with patch.dict(task_callable.__globals__, {"create_collection_run": create_run}):
            result = task_callable(collection_window)

        self.assertEqual(result["collectionRunId"], 101)
        create_run.assert_called_once()

    def test_build_first_bid_notice_page_plan_uses_collection_context(self):
        result = self.task_callable("build_first_bid_notice_page_plan")(
            {
                "queryWindow": {"collectionMode": "INCREMENTAL"},
                "bidNoticeNumOfRows": 500,
                "collectionRunId": 101,
            }
        )

        self.assertEqual(result["pageNo"], 1)
        self.assertEqual(result["numOfRows"], 500)
        self.assertEqual(result["collectionRunId"], 101)
        self.assertEqual(result["collectionOperation"], "BID_NOTICE_LIST")

    def test_build_first_license_limit_page_plan_waits_for_bid_notice_complete_result(self):
        result = self.task_callable("build_first_license_limit_page_plan")(
            {
                "queryWindow": {"collectionMode": "INCREMENTAL"},
                "licenseLimitNumOfRows": 100,
                "collectionRunId": 101,
            },
            {"operation": "BID_NOTICE_LIST"},
        )

        self.assertEqual(result["pageNo"], 1)
        self.assertEqual(result["numOfRows"], 100)
        self.assertEqual(result["collectionRunId"], 101)
        self.assertEqual(result["collectionOperation"], "LICENSE_LIMIT")

    @patch.dict(os.environ, {"MATE_BACKEND_BASE_URL": "http://backend"}, clear=True)
    def test_complete_bid_notice_operation_delegates_to_backend_client(self):
        task_callable = self.task_callable("complete_bid_notice_list_operation")
        complete_operation = Mock(return_value={"operation": "BID_NOTICE_LIST"})

        with patch.dict(task_callable.__globals__, {"complete_collection_operation": complete_operation}):
            result = task_callable(
                {"collectionRunId": 101},
                {"status": "PROCESSED"},
                [],
            )

        self.assertEqual(result, {"operation": "BID_NOTICE_LIST"})
        complete_operation.assert_called_once()


if __name__ == "__main__":
    unittest.main()
