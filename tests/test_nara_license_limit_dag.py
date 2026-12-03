import os
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from airflow.dag_processing.dagbag import DagBag
from mate_pipelines.license_limit import target_runtime

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))

EXPECTED_EDGES = {
    ("build_license_limit_collection_plan", "fetch_license_limit_collection_targets"),
    ("build_license_limit_collection_plan", "build_license_limit_target_plans"),
    ("fetch_license_limit_collection_targets", "build_license_limit_target_plans"),
    ("build_license_limit_target_plans", "collect_first_license_limit_source_payload"),
    (
        "collect_first_license_limit_source_payload",
        "post_first_license_limit_source_payload_to_backend",
    ),
    (
        "collect_first_license_limit_source_payload",
        "build_remaining_license_limit_page_plans",
    ),
    (
        "build_remaining_license_limit_page_plans",
        "collect_remaining_license_limit_source_payload",
    ),
    (
        "collect_remaining_license_limit_source_payload",
        "post_remaining_license_limit_source_payload_to_backend",
    ),
}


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


class NaraLicenseLimitDagTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_bid_notice_license_limit_target_sync.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_bid_notice_license_limit_target_sync")

    def test_license_limit_dag_imports_without_errors(self):
        self.assertEqual(self.dagbag.import_errors, {})
        self.assertIsNotNone(self.dag)

    def test_license_limit_dag_metadata(self):
        self.assertEqual(self.dag.dag_id, "nara_bid_notice_license_limit_target_sync")
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.params["mode"], "RECENT")
        self.assertEqual(self.dag.params["business_type"], "공사")
        self.assertEqual(self.dag.params["limit"], 100)
        self.assertEqual(self.dag.params["include_failed"], False)
        self.assertEqual(self.dag.params["num_of_rows"], "")
        self.assertEqual(
            self.dag.tags,
            {"mate", "nara", "bid-notice", "license-limit"},
        )
        self.assertIn("40 3 * * *", repr(self.dag.timetable))

    def test_license_limit_dag_has_expected_tasks(self):
        self.assertEqual(
            set(self.dag.task_dict),
            {
                "build_license_limit_collection_plan",
                "fetch_license_limit_collection_targets",
                "build_license_limit_target_plans",
                "collect_first_license_limit_source_payload",
                "post_first_license_limit_source_payload_to_backend",
                "build_remaining_license_limit_page_plans",
                "collect_remaining_license_limit_source_payload",
                "post_remaining_license_limit_source_payload_to_backend",
            },
        )

    def test_license_limit_dag_dependency_shape(self):
        tasks = self.dag.task_dict

        self.assertEqual(
            tasks["build_license_limit_collection_plan"].downstream_task_ids,
            {"fetch_license_limit_collection_targets", "build_license_limit_target_plans"},
        )
        self.assertEqual(
            tasks["fetch_license_limit_collection_targets"].downstream_task_ids,
            {"build_license_limit_target_plans"},
        )
        self.assertEqual(
            tasks["build_license_limit_target_plans"].downstream_task_ids,
            {"collect_first_license_limit_source_payload"},
        )
        self.assertEqual(
            tasks["collect_first_license_limit_source_payload"].downstream_task_ids,
            {
                "post_first_license_limit_source_payload_to_backend",
                "build_remaining_license_limit_page_plans",
            },
        )
        self.assertEqual(
            tasks["build_remaining_license_limit_page_plans"].downstream_task_ids,
            {"collect_remaining_license_limit_source_payload"},
        )
        self.assertEqual(
            tasks["collect_remaining_license_limit_source_payload"].downstream_task_ids,
            {"post_remaining_license_limit_source_payload_to_backend"},
        )

    def test_license_limit_dag_preserves_exact_dependencies(self):
        self.assertEqual(edge_signature(self.dag), EXPECTED_EDGES)

    def test_license_limit_page_tasks_preserve_mapping_and_nara_policy(self):
        mapped_task_ids = {
            "collect_first_license_limit_source_payload",
            "post_first_license_limit_source_payload_to_backend",
            "collect_remaining_license_limit_source_payload",
            "post_remaining_license_limit_source_payload_to_backend",
        }
        for task_id in mapped_task_ids:
            with self.subTest(task_id=task_id):
                self.assertEqual(
                    type(self.dag.task_dict[task_id]).__name__,
                    "DecoratedMappedOperator",
                )

        for task_id in (
            "collect_first_license_limit_source_payload",
            "collect_remaining_license_limit_source_payload",
        ):
            with self.subTest(task_id=task_id):
                task = self.dag.task_dict[task_id]
                self.assertEqual(task_setting(task, "pool"), "nara_api")
                self.assertEqual(task_setting(task, "priority_weight"), 1)
                self.assertEqual(str(task_setting(task, "weight_rule")), "absolute")
                self.assertEqual(task_setting(task, "retries"), 2)
                self.assertTrue(task_setting(task, "retry_exponential_backoff"))

    def test_license_limit_dag_import_does_not_require_runtime_secrets(self):
        with patch.dict(os.environ, {}, clear=True):
            dagbag = DagBag(
                dag_folder=str(
                    DAG_FOLDER / "nara_bid_notice_license_limit_target_sync.py"
                ),
                include_examples=False,
            )

        self.assertEqual(dagbag.import_errors, {})
        self.assertIsNotNone(
            dagbag.get_dag("nara_bid_notice_license_limit_target_sync")
        )


class NaraLicenseLimitTaskCallableTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.dagbag = DagBag(
            dag_folder=str(DAG_FOLDER / "nara_bid_notice_license_limit_target_sync.py"),
            include_examples=False,
        )
        cls.dag = cls.dagbag.get_dag("nara_bid_notice_license_limit_target_sync")

    def task_callable(self, task_id):
        return self.dag.task_dict[task_id].python_callable

    def test_build_license_limit_collection_plan_reads_params(self):
        task_callable = self.task_callable("build_license_limit_collection_plan")
        get_current_context = Mock(return_value={
            "params": {
                "mode": "BACKFILL",
                "business_type": "용역",
                "limit": "20",
                "include_failed": "true",
                "only_open": "false",
                "from_bid_notice_date": "2026-07-01",
                "to_bid_notice_date": "2026-07-06",
                "num_of_rows": "50",
            }
        })

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            plan = task_callable()

        self.assertEqual(
            plan,
            {
                "mode": "BACKFILL",
                "businessType": "용역",
                "limit": 20,
                "includeFailed": True,
                "onlyOpen": False,
                "fromBidNoticeDate": "2026-07-01",
                "toBidNoticeDate": "2026-07-06",
                "numOfRows": 50,
            },
        )

    def test_build_license_limit_collection_plan_rejects_invalid_boolean_param(self):
        task_callable = self.task_callable("build_license_limit_collection_plan")
        for value in ("maybe", 2):
            get_current_context = Mock(return_value={
                "params": {
                    "mode": "RECENT",
                    "business_type": "공사",
                    "limit": "20",
                    "include_failed": value,
                    "only_open": "",
                    "from_bid_notice_date": "",
                    "to_bid_notice_date": "",
                    "num_of_rows": "50",
                }
            })

            with self.subTest(value=value):
                with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
                    with self.assertRaisesRegex(ValueError, "include_failed"):
                        task_callable()

    def test_build_license_limit_collection_plan_accepts_numeric_boolean_tokens(self):
        task_callable = self.task_callable("build_license_limit_collection_plan")
        get_current_context = Mock(return_value={
            "params": {
                "mode": "RECENT",
                "business_type": "공사",
                "limit": "20",
                "include_failed": 1,
                "only_open": 0,
                "from_bid_notice_date": "",
                "to_bid_notice_date": "",
                "num_of_rows": "50",
            }
        })

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            plan = task_callable()

        self.assertTrue(plan["includeFailed"])
        self.assertFalse(plan["onlyOpen"])

    @patch.dict(os.environ, {"NARA_LICENSE_LIMIT_NUM_OF_ROWS": "77"}, clear=True)
    def test_build_license_limit_collection_plan_uses_env_default_num_of_rows(self):
        task_callable = self.task_callable("build_license_limit_collection_plan")
        get_current_context = Mock(return_value={
            "params": {
                "mode": "RECENT",
                "business_type": "공사",
                "limit": "20",
                "include_failed": "false",
                "only_open": "",
                "from_bid_notice_date": "",
                "to_bid_notice_date": "",
                "num_of_rows": "",
            }
        })

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            plan = task_callable()

        self.assertEqual(plan["numOfRows"], 77)

    def test_build_license_limit_collection_plan_rejects_non_positive_numbers(self):
        task_callable = self.task_callable("build_license_limit_collection_plan")

        for param_name in ("limit", "num_of_rows"):
            params = {
                "mode": "RECENT",
                "business_type": "공사",
                "limit": "20",
                "include_failed": "false",
                "only_open": "",
                "from_bid_notice_date": "",
                "to_bid_notice_date": "",
                "num_of_rows": "50",
            }
            params[param_name] = "0"
            get_current_context = Mock(return_value={"params": params})

            with self.subTest(param_name=param_name):
                with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
                    with self.assertRaisesRegex(ValueError, param_name):
                        task_callable()

    @patch.dict(
        os.environ,
        {
            "MATE_BACKEND_BASE_URL": "http://backend",
            "MATE_BACKEND_HTTP_TIMEOUT_SECONDS": "9",
            "MATE_BACKEND_INGESTION_TOKEN": "token",
        },
        clear=True,
    )
    def test_fetch_license_limit_targets_uses_backend_config(self):
        task_callable = self.task_callable("fetch_license_limit_collection_targets")
        fetch_targets = Mock(return_value=[{"bidNtceNo": "R25BK00937461", "bidNtceOrd": "000"}])

        with patch.object(
            target_runtime,
            "fetch_license_limit_collection_targets",
            fetch_targets,
        ):
            result = task_callable(
                {
                    "mode": "RECENT",
                    "businessType": "공사",
                    "limit": 10,
                    "includeFailed": False,
                    "onlyOpen": True,
                    "fromBidNoticeDate": None,
                    "toBidNoticeDate": None,
                }
            )

        self.assertEqual(result, [{"bidNtceNo": "R25BK00937461", "bidNtceOrd": "000"}])
        fetch_targets.assert_called_once_with(
            endpoint_url="http://backend/internal/v1/nara/bid-notices/license-limit-collection-targets",
            limit=10,
            business_type="공사",
            mode="RECENT",
            include_failed=False,
            only_open=True,
            from_bid_notice_date=None,
            to_bid_notice_date=None,
            timeout_seconds=9,
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
        )

    def test_build_license_limit_target_plans_attaches_page_and_rows(self):
        result = self.task_callable("build_license_limit_target_plans")(
            [
                {"bidNtceNo": "R25BK00937461", "bidNtceOrd": "000"},
                {"bidNtceNo": "R25BK00937462", "bidNtceOrd": "001"},
            ],
            {"numOfRows": 50},
        )

        self.assertEqual(
            result,
            [
                {"bidNtceNo": "R25BK00937461", "bidNtceOrd": "000", "pageNo": 1, "numOfRows": 50},
                {"bidNtceNo": "R25BK00937462", "bidNtceOrd": "001", "pageNo": 1, "numOfRows": 50},
            ],
        )

    def test_build_license_limit_target_plans_preserves_empty_target_set(self):
        result = self.task_callable("build_license_limit_target_plans")(
            [],
            {"numOfRows": 50},
        )

        self.assertEqual(result, [])

    @patch.dict(
        os.environ,
        {
            "NARA_SERVICE_KEY": "secret-key",
            "NARA_LICENSE_LIMIT_URL": "https://example.test/license-limit",
            "NARA_LICENSE_LIMIT_HTTP_TIMEOUT_SECONDS": "12",
        },
        clear=True,
    )
    def test_collect_first_license_limit_source_payload_uses_runtime_config(self):
        task_callable = self.task_callable("collect_first_license_limit_source_payload")
        collect_payload = Mock(return_value={"requestKey": "NARA:license"})

        with patch.dict(
            task_callable.__globals__,
            {"collect_license_limit_source_payload_for_plan": collect_payload},
        ):
            result = task_callable(
                {
                    "bidNtceNo": "R25BK00937461",
                    "bidNtceOrd": "000",
                    "pageNo": 1,
                    "numOfRows": 100,
                }
            )

        self.assertEqual(result, {"requestKey": "NARA:license"})
        collect_payload.assert_called_once_with(
            {
                "bidNtceNo": "R25BK00937461",
                "bidNtceOrd": "000",
                "pageNo": 1,
                "numOfRows": 100,
            }
        )

    @patch.dict(os.environ, {}, clear=True)
    def test_collect_first_license_limit_source_payload_raises_when_service_key_missing(self):
        with self.assertRaisesRegex(RuntimeError, "NARA_SERVICE_KEY"):
            self.task_callable("collect_first_license_limit_source_payload")(
                {
                    "bidNtceNo": "R25BK00937461",
                    "bidNtceOrd": "000",
                    "pageNo": 1,
                    "numOfRows": 100,
                }
            )

    def test_collect_license_limit_source_payload_for_plan_rejects_missing_notice_id(self):
        task_callable = self.task_callable("collect_first_license_limit_source_payload")

        with self.assertRaisesRegex(ValueError, "bidNtceNo"):
            task_callable({"bidNtceOrd": "000", "pageNo": 1, "numOfRows": 100})

    def test_collect_license_limit_source_payload_for_plan_rejects_missing_notice_order(self):
        task_callable = self.task_callable("collect_first_license_limit_source_payload")

        with self.assertRaisesRegex(ValueError, "bidNtceOrd"):
            task_callable(
                {
                    "bidNtceNo": "R25BK00937461",
                    "pageNo": 1,
                    "numOfRows": 100,
                }
            )

    def test_remaining_page_plan_task_delegates_without_changing_payloads(self):
        task_callable = self.task_callable("build_remaining_license_limit_page_plans")
        first_source_payloads = [
            {
                "requestKey": "NARA:license:page-1",
                "payloadJson": {"response": {"body": {"totalCount": 150}}},
            }
        ]
        expected = [
            {
                "bidNtceNo": "R25BK00937461",
                "bidNtceOrd": "000",
                "pageNo": 2,
                "numOfRows": 100,
            }
        ]
        build_plans = Mock(return_value=expected)

        with patch.object(
            target_runtime,
            "build_remaining_license_limit_page_plans",
            build_plans,
        ):
            result = task_callable(first_source_payloads)

        self.assertEqual(result, expected)
        build_plans.assert_called_once_with(first_source_payloads)

    @patch.dict(os.environ, {"MATE_BACKEND_BASE_URL": "http://backend"}, clear=True)
    def test_post_remaining_license_limit_source_payload_propagates_backend_errors(self):
        task_callable = self.task_callable("post_remaining_license_limit_source_payload_to_backend")
        post_payload = Mock(side_effect=RuntimeError("backend rejected"))

        with patch.dict(task_callable.__globals__, {"post_license_limit_source_payload_to_backend": post_payload}):
            with self.assertRaisesRegex(RuntimeError, "backend rejected"):
                task_callable({"requestKey": "NARA:license"})

    @patch.dict(
        os.environ,
        {
            "MATE_BACKEND_BASE_URL": "http://backend",
            "MATE_BACKEND_HTTP_TIMEOUT_SECONDS": "9",
            "MATE_BACKEND_INGESTION_TOKEN": "token",
        },
        clear=True,
    )
    def test_post_license_limit_source_payload_logs_backend_result(self):
        task_callable = self.task_callable("post_first_license_limit_source_payload_to_backend")
        post_payload = Mock(
            return_value={
                "requestKey": "NARA:license",
                "status": "RECEIVED",
                "duplicate": False,
            }
        )
        logger = Mock()

        with (
            patch.object(target_runtime, "post_source_payload_to_backend", post_payload),
            patch.object(target_runtime, "LOGGER", logger),
        ):
            result = task_callable(
                {
                    "requestKey": "NARA:license",
                    "bidNtceNo": "R25BK00937461",
                    "bidNtceOrd": "000",
                    "requestParams": {"pageNo": 1},
                    "payloadJson": {"response": {"body": {}}},
                }
            )

        self.assertEqual(result["status"], "RECEIVED")
        post_payload.assert_called_once()
        logger.info.assert_called_once()
        self.assertIn("requestKey=%s", logger.info.call_args.args[0])
        self.assertEqual(logger.info.call_args.args[1], "NARA:license")


if __name__ == "__main__":
    unittest.main()
