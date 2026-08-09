import os
from pathlib import Path
import unittest
from unittest.mock import patch
from unittest.mock import Mock

import pendulum
from airflow.dag_processing.dagbag import DagBag


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))

EXPECTED_EDGES = {
    ("build_industry_collection_plan", "collect_first_industry_master_page"),
    ("build_industry_collection_plan", "build_remaining_industry_page_plans"),
    (
        "collect_first_industry_master_page",
        "post_first_industry_source_payload_to_backend",
    ),
    ("collect_first_industry_master_page", "build_remaining_industry_page_plans"),
    ("build_remaining_industry_page_plans", "collect_remaining_industry_master_page"),
    (
        "collect_remaining_industry_master_page",
        "post_remaining_industry_source_payload_to_backend",
    ),
}


def task_setting(task, name, default=None):
    value = getattr(task, name, None)
    if value is not None:
        return value
    return getattr(task, "partial_kwargs", {}).get(name, default)


def edge_signature(dag):
    return {
        (upstream_task_id, task.task_id)
        for task in dag.tasks
        for upstream_task_id in task.upstream_task_ids
    }


class NaraIndustryMasterDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_industry_master_sync.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_industry_master_sync")

    def test_industry_master_dag_imports_without_errors(self):
        self.assertEqual(self.dagbag.import_errors, {})
        self.assertIsNotNone(self.dag)

    def test_industry_master_dag_metadata(self):
        self.assertEqual(self.dag.dag_id, "nara_industry_master_sync")
        self.assertFalse(self.dag.catchup)
        self.assertEqual(
            self.dag.start_date,
            pendulum.datetime(2026, 1, 1, tz="Asia/Seoul"),
        )
        self.assertEqual(self.dag.default_args["owner"], "mate-pipelines")
        self.assertEqual(self.dag.default_args["retries"], 1)
        self.assertEqual(self.dag.params["snapshot_date"], "")
        self.assertEqual(self.dag.params["page_no"], 1)
        self.assertEqual(self.dag.params["num_of_rows"], "")
        self.assertEqual(self.dag.tags, {"mate", "nara", "industry-master"})
        self.assertIn("20 3 * * *", repr(self.dag.timetable))

    def test_industry_master_dag_has_expected_tasks(self):
        self.assertEqual(
            set(self.dag.task_dict),
            {
                "build_industry_collection_plan",
                "collect_first_industry_master_page",
                "post_first_industry_source_payload_to_backend",
                "build_remaining_industry_page_plans",
                "collect_remaining_industry_master_page",
                "post_remaining_industry_source_payload_to_backend",
            },
        )

    def test_industry_master_dag_dependency_shape(self):
        tasks = self.dag.task_dict

        self.assertEqual(
            tasks["build_industry_collection_plan"].downstream_task_ids,
            {"collect_first_industry_master_page", "build_remaining_industry_page_plans"},
        )
        self.assertEqual(
            tasks["collect_first_industry_master_page"].downstream_task_ids,
            {
                "post_first_industry_source_payload_to_backend",
                "build_remaining_industry_page_plans",
            },
        )
        self.assertEqual(
            tasks["build_remaining_industry_page_plans"].downstream_task_ids,
            {"collect_remaining_industry_master_page"},
        )
        self.assertEqual(
            tasks["collect_remaining_industry_master_page"].downstream_task_ids,
            {"post_remaining_industry_source_payload_to_backend"},
        )

    def test_industry_master_dag_preserves_exact_dependencies(self):
        self.assertEqual(edge_signature(self.dag), EXPECTED_EDGES)

    def test_industry_master_page_tasks_preserve_mapping_and_nara_policy(self):
        self.assertNotEqual(
            type(self.dag.task_dict["collect_first_industry_master_page"]).__name__,
            "DecoratedMappedOperator",
        )
        for task_id in (
            "collect_remaining_industry_master_page",
            "post_remaining_industry_source_payload_to_backend",
        ):
            with self.subTest(task_id=task_id):
                self.assertEqual(
                    type(self.dag.task_dict[task_id]).__name__,
                    "DecoratedMappedOperator",
                )

        for task_id in (
            "collect_first_industry_master_page",
            "collect_remaining_industry_master_page",
        ):
            with self.subTest(task_id=task_id):
                task = self.dag.task_dict[task_id]
                self.assertEqual(task_setting(task, "pool"), "nara_api")
                self.assertEqual(task_setting(task, "priority_weight"), 1)
                self.assertEqual(str(task_setting(task, "weight_rule")), "absolute")
                self.assertEqual(task_setting(task, "retries"), 2)
                self.assertTrue(task_setting(task, "retry_exponential_backoff"))

    def test_industry_master_tasks_preserve_xcom_results(self):
        for task_id in self.dag.task_dict:
            with self.subTest(task_id=task_id):
                self.assertTrue(
                    task_setting(
                        self.dag.task_dict[task_id],
                        "do_xcom_push",
                        default=True,
                    )
                )

    def test_industry_master_dag_import_does_not_require_runtime_secrets(self):
        with patch.dict(os.environ, {}, clear=True):
            dagbag = DagBag(
                dag_folder=str(DAG_FOLDER / "nara_industry_master_sync.py"),
                include_examples=False,
            )

        self.assertEqual(dagbag.import_errors, {})
        self.assertIsNotNone(dagbag.get_dag("nara_industry_master_sync"))


class NaraIndustryMasterTaskCallableTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_industry_master_sync.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_industry_master_sync")

    def task_callable(self, task_id):
        return self.dag.task_dict[task_id].python_callable

    def test_build_industry_collection_plan_uses_explicit_params(self):
        task_callable = self.task_callable("build_industry_collection_plan")
        get_current_context = Mock(return_value={
            "params": {
                "snapshot_date": "2026-07-04",
                "page_no": "2",
                "num_of_rows": "500",
            },
            "logical_date": pendulum.datetime(2026, 7, 5, 3, 20, tz="Asia/Seoul"),
        })

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            plan = task_callable()

        self.assertEqual(
            plan,
            {"snapshotDate": "2026-07-04", "pageNo": 2, "numOfRows": 500},
        )

    def test_build_industry_collection_plan_rejects_invalid_page_no(self):
        task_callable = self.task_callable("build_industry_collection_plan")
        get_current_context = Mock(return_value={
            "params": {
                "snapshot_date": "2026-07-04",
                "page_no": "0",
                "num_of_rows": "500",
            },
            "logical_date": pendulum.datetime(2026, 7, 5, 3, 20, tz="Asia/Seoul"),
        })

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            with self.assertRaisesRegex(ValueError, "page_no"):
                task_callable()

    def test_build_industry_collection_plan_rejects_invalid_num_of_rows(self):
        task_callable = self.task_callable("build_industry_collection_plan")
        get_current_context = Mock(return_value={
            "params": {
                "snapshot_date": "2026-07-04",
                "page_no": "1",
                "num_of_rows": "1000",
            },
            "logical_date": pendulum.datetime(2026, 7, 5, 3, 20, tz="Asia/Seoul"),
        })

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            with self.assertRaisesRegex(ValueError, "num_of_rows"):
                task_callable()

    @patch.dict(os.environ, {"NARA_INDUSTRY_MASTER_NUM_OF_ROWS": "777"}, clear=True)
    def test_build_industry_collection_plan_defaults_from_logical_date_and_env(
        self,
    ):
        task_callable = self.task_callable("build_industry_collection_plan")
        get_current_context = Mock(return_value={
            "params": {
                "snapshot_date": "",
                "page_no": 1,
                "num_of_rows": "",
            },
            "logical_date": pendulum.datetime(2026, 7, 3, 18, 20, tz="UTC"),
        })

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            plan = task_callable()

        self.assertEqual(
            plan,
            {"snapshotDate": "2026-07-04", "pageNo": 1, "numOfRows": 777},
        )

    @patch.dict(
        os.environ,
        {
            "NARA_SERVICE_KEY": "secret-key",
            "NARA_INDUSTRY_MASTER_URL": "https://example.test/industry",
            "NARA_INDUSTRY_MASTER_HTTP_TIMEOUT_SECONDS": "12",
        },
        clear=True,
    )
    def test_collect_first_industry_master_page_uses_runtime_config(self):
        task_callable = self.task_callable("collect_first_industry_master_page")
        collect_payload = Mock(return_value={"requestKey": "NARA:industry"})

        with patch.dict(
            task_callable.__globals__["sync_runtime"].__dict__,
            {"collect_industry_master_source_payload": collect_payload},
        ):
            result = task_callable(
                {"snapshotDate": "2026-07-04", "pageNo": 2, "numOfRows": 500}
            )

        self.assertEqual(result, {"requestKey": "NARA:industry"})
        collect_payload.assert_called_once_with(
            nara_base_url="https://example.test/industry",
            service_key="secret-key",
            snapshot_date="2026-07-04",
            page_no=2,
            num_of_rows=500,
            timeout_seconds=12,
        )

    @patch.dict(os.environ, {}, clear=True)
    def test_collect_first_industry_master_page_raises_when_service_key_missing(self):
        with self.assertRaisesRegex(RuntimeError, "NARA_SERVICE_KEY"):
            self.task_callable("collect_first_industry_master_page")(
                {"snapshotDate": "2026-07-04", "pageNo": 1, "numOfRows": 999}
            )

    def test_build_remaining_industry_page_plans_delegates_to_payload_module(self):
        task_callable = self.task_callable("build_remaining_industry_page_plans")
        build_plans = Mock(
            return_value=[{"snapshotDate": "2026-07-04", "pageNo": 2, "numOfRows": 999}]
        )
        collection_plan = {"snapshotDate": "2026-07-04", "pageNo": 1, "numOfRows": 999}
        first_source_payload = {"payloadJson": {"response": {"body": {"totalCount": 1000}}}}

        with patch.dict(
            task_callable.__globals__["sync_runtime"].__dict__,
            {"build_remaining_industry_master_page_plans": build_plans},
        ):
            result = task_callable(
                collection_plan,
                first_source_payload,
            )

        self.assertEqual(
            result,
            [{"snapshotDate": "2026-07-04", "pageNo": 2, "numOfRows": 999}],
        )
        build_plans.assert_called_once_with(
            collection_plan=collection_plan,
            first_source_payload=first_source_payload,
        )

    @patch.dict(
        os.environ,
        {
            "MATE_BACKEND_BASE_URL": "http://backend",
            "MATE_BACKEND_HTTP_TIMEOUT_SECONDS": "9",
            "MATE_BACKEND_INGESTION_TOKEN": "backend-token",
        },
        clear=True,
    )
    def test_post_first_industry_source_payload_uses_backend_config(self):
        task_callable = self.task_callable("post_first_industry_source_payload_to_backend")
        source_payload = {"requestKey": "NARA:industry"}
        post_payload = Mock(return_value={"status": "PROCESSED"})

        with patch.dict(
            task_callable.__globals__["sync_runtime"].__dict__,
            {"post_source_payload_to_backend": post_payload},
        ):
            result = task_callable(source_payload)

        self.assertEqual(result, {"status": "PROCESSED"})
        post_payload.assert_called_once_with(
            endpoint_url="http://backend/internal/v1/nara/industry-master/source-payloads/ingest",
            request_payload=source_payload,
            timeout_seconds=9,
            auth_token="backend-token",
        )

    @patch.dict(os.environ, {"MATE_BACKEND_BASE_URL": "http://backend"}, clear=True)
    def test_post_industry_source_payload_preserves_safe_result_log_fields(self):
        task_callable = self.task_callable("post_first_industry_source_payload_to_backend")
        source_payload = {
            "requestKey": "NARA:INDUSTRY_MASTER:20260704:1:999",
            "operation": "INDUSTRY_MASTER",
            "requestParams": {"pageNo": 1},
            "payloadJson": {
                "response": {
                    "body": {
                        "items": {"item": [{"indstrytyCd": "0001"}]},
                    },
                },
            },
        }
        post_payload = Mock(return_value={"status": "PROCESSED", "duplicate": False})

        with patch.dict(
            task_callable.__globals__["sync_runtime"].__dict__,
            {"post_source_payload_to_backend": post_payload},
        ), self.assertLogs(
            "mate_pipelines.industry_master.sync_runtime",
            level="INFO",
        ) as captured:
            task_callable(source_payload)

        record = captured.records[-1]
        self.assertEqual(record.getMessage(), "industry_source_payload_posted")
        self.assertEqual(record.request_key, source_payload["requestKey"])
        self.assertEqual(record.operation, "INDUSTRY_MASTER")
        self.assertEqual(record.page_no, 1)
        self.assertEqual(record.item_count, 1)
        self.assertEqual(record.backend_status, "PROCESSED")
        self.assertFalse(record.backend_duplicate)

    @patch.dict(os.environ, {}, clear=True)
    def test_post_first_industry_source_payload_raises_when_backend_url_missing(self):
        with self.assertRaisesRegex(RuntimeError, "MATE_BACKEND_BASE_URL"):
            self.task_callable("post_first_industry_source_payload_to_backend")(
                {"requestKey": "NARA:industry"}
            )

    @patch.dict(
        os.environ,
        {
            "NARA_SERVICE_KEY": "secret-key",
            "NARA_INDUSTRY_MASTER_URL": "https://example.test/industry",
        },
        clear=True,
    )
    def test_collect_remaining_industry_master_page_propagates_collection_errors(
        self,
    ):
        task_callable = self.task_callable("collect_remaining_industry_master_page")
        collect_payload = Mock(side_effect=TimeoutError("nara timeout"))

        with patch.dict(
            task_callable.__globals__["sync_runtime"].__dict__,
            {"collect_industry_master_source_payload": collect_payload},
        ):
            with self.assertRaisesRegex(TimeoutError, "nara timeout"):
                task_callable(
                    {"snapshotDate": "2026-07-04", "pageNo": 3, "numOfRows": 999}
                )

    @patch.dict(os.environ, {"MATE_BACKEND_BASE_URL": "http://backend"}, clear=True)
    def test_post_remaining_industry_source_payload_propagates_backend_errors(
        self,
    ):
        task_callable = self.task_callable("post_remaining_industry_source_payload_to_backend")
        post_payload = Mock(side_effect=RuntimeError("backend rejected"))

        with patch.dict(
            task_callable.__globals__["sync_runtime"].__dict__,
            {"post_source_payload_to_backend": post_payload},
        ):
            with self.assertRaisesRegex(RuntimeError, "backend rejected"):
                task_callable({"requestKey": "NARA:industry"})


if __name__ == "__main__":
    unittest.main()
