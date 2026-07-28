import os
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend.client import BackendCollectionRunError


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))

READINESS_PAYLOAD = {
    "collectionRunId": 101,
    "operation": "BID_NOTICE_LIST",
    "sourcePayloadCount": 3,
    "pendingPayloadCount": 1,
    "processedPayloadCount": 1,
    "partiallyProcessedPayloadCount": 1,
    "failedPayloadCount": 0,
    "itemCount": 20,
    "failedItemCount": 2,
    "readyToComplete": False,
}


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
        self.assertEqual(self.dag.params["participation_region_num_of_rows"], "")
        self.assertEqual(
            self.dag.tags,
            {"mate", "nara", "bid-notice", "enrichment", "participation-region"},
        )
        self.assertIn("*/30 * * * *", repr(self.dag.timetable))

    def test_enrichment_dag_uses_configured_mate_pipeline_logger(self):
        task_callable = self.dag.task_dict["create_collection_run"].python_callable

        self.assertTrue(
            task_callable.__globals__["LOGGER"].name.startswith("mate.pipeline.")
        )

    def test_readiness_sensors_release_worker_slots_and_use_fixed_timeout(self):
        for task_id in (
            "wait_for_bid_notice_list_readiness",
            "wait_for_license_limit_readiness",
            "wait_for_participation_region_readiness",
        ):
            with self.subTest(task_id=task_id):
                sensor = self.dag.task_dict[task_id]
                self.assertEqual(sensor.mode, "reschedule")
                self.assertEqual(sensor.poke_interval, 60)
                self.assertEqual(sensor.timeout, 30 * 60)
                self.assertFalse(sensor.soft_fail)
                self.assertEqual(
                    sensor.trigger_rule.value,
                    "none_failed_min_one_success",
                )

    def test_enrichment_dag_has_expected_tasks(self):
        self.assertEqual(
            set(self.dag.task_dict),
            {
                "build_collection_window",
                "create_collection_run",
                "build_first_bid_notice_page_plan",
                "sync_first_bid_notice_page",
                "build_remaining_bid_notice_page_plans",
                "sync_remaining_bid_notice_page",
                "wait_for_bid_notice_list_readiness",
                "complete_bid_notice_list_operation",
                "choose_license_limit_collection_path",
                "skip_license_limit_collection",
                "build_first_license_limit_page_plan",
                "sync_first_license_limit_page",
                "build_remaining_license_limit_page_plans",
                "sync_remaining_license_limit_page",
                "join_license_limit_collection",
                "wait_for_license_limit_readiness",
                "complete_license_limit_operation",
                "choose_participation_region_collection_path",
                "skip_participation_region_collection",
                "build_first_participation_region_page_plan",
                "sync_first_participation_region_page",
                "build_remaining_participation_region_page_plans",
                "sync_remaining_participation_region_page",
                "join_participation_region_collection",
                "wait_for_participation_region_readiness",
                "complete_participation_region_operation",
            },
        )

    def test_enrichment_dag_key_dependencies(self):
        tasks = self.dag.task_dict

        self.assertIn(
            "create_collection_run",
            tasks["build_collection_window"].downstream_task_ids,
        )
        self.assertIn(
            "sync_first_bid_notice_page",
            tasks["build_first_bid_notice_page_plan"].downstream_task_ids,
        )
        self.assertIn(
            "wait_for_bid_notice_list_readiness",
            tasks["sync_first_bid_notice_page"].downstream_task_ids,
        )
        self.assertEqual(
            tasks["wait_for_bid_notice_list_readiness"].upstream_task_ids,
            {
                "create_collection_run",
                "sync_first_bid_notice_page",
                "sync_remaining_bid_notice_page",
            },
        )
        self.assertEqual(
            tasks["wait_for_bid_notice_list_readiness"].downstream_task_ids,
            {"complete_bid_notice_list_operation"},
        )
        self.assertEqual(
            tasks["complete_bid_notice_list_operation"].downstream_task_ids,
            {
                "choose_license_limit_collection_path",
                "choose_participation_region_collection_path",
            },
        )
        self.assertEqual(
            tasks["choose_license_limit_collection_path"].downstream_task_ids,
            {"build_first_license_limit_page_plan", "skip_license_limit_collection"},
        )
        self.assertEqual(
            tasks["join_license_limit_collection"].upstream_task_ids,
            {
                "skip_license_limit_collection",
                "sync_first_license_limit_page",
                "sync_remaining_license_limit_page",
            },
        )
        self.assertEqual(
            tasks["join_license_limit_collection"].trigger_rule.value,
            "none_failed_min_one_success",
        )
        self.assertEqual(
            tasks["join_license_limit_collection"].downstream_task_ids,
            {"wait_for_license_limit_readiness"},
        )
        self.assertEqual(
            tasks["wait_for_license_limit_readiness"].downstream_task_ids,
            {"complete_license_limit_operation"},
        )
        self.assertEqual(
            tasks["choose_participation_region_collection_path"].downstream_task_ids,
            {
                "build_first_participation_region_page_plan",
                "skip_participation_region_collection",
            },
        )
        self.assertEqual(
            tasks["join_participation_region_collection"].upstream_task_ids,
            {
                "skip_participation_region_collection",
                "sync_first_participation_region_page",
                "sync_remaining_participation_region_page",
            },
        )
        self.assertEqual(
            tasks["join_participation_region_collection"].trigger_rule.value,
            "none_failed_min_one_success",
        )
        self.assertEqual(
            tasks["join_participation_region_collection"].downstream_task_ids,
            {"wait_for_participation_region_readiness"},
        )
        self.assertEqual(
            tasks["wait_for_participation_region_readiness"].downstream_task_ids,
            {"complete_participation_region_operation"},
        )
        self.assertTrue(
            tasks["complete_license_limit_operation"].downstream_task_ids.isdisjoint(
                {
                    "choose_participation_region_collection_path",
                    "wait_for_participation_region_readiness",
                }
            )
        )

    def test_readiness_sensors_use_the_same_callable_with_distinct_operations(self):
        bid_notice_sensor = self.dag.task_dict["wait_for_bid_notice_list_readiness"]
        license_limit_sensor = self.dag.task_dict["wait_for_license_limit_readiness"]
        participation_region_sensor = self.dag.task_dict[
            "wait_for_participation_region_readiness"
        ]

        self.assertIs(
            bid_notice_sensor.python_callable,
            license_limit_sensor.python_callable,
        )
        self.assertEqual(bid_notice_sensor.op_args[1], "BID_NOTICE_LIST")
        self.assertEqual(license_limit_sensor.op_args[1], "LICENSE_LIMIT")
        self.assertIs(
            bid_notice_sensor.python_callable,
            participation_region_sensor.python_callable,
        )
        self.assertEqual(
            participation_region_sensor.op_args[1],
            "PARTICIPATION_REGION",
        )

    def test_license_limit_join_cannot_bypass_failed_collection_tasks(self):
        join_task = self.dag.task_dict["join_license_limit_collection"]

        self.assertEqual(join_task.trigger_rule.value, "none_failed_min_one_success")
        self.assertIn(
            "sync_first_license_limit_page",
            join_task.upstream_task_ids,
        )
        self.assertIn(
            "sync_remaining_license_limit_page",
            join_task.upstream_task_ids,
        )

    def test_participation_region_join_cannot_bypass_failed_collection_tasks(self):
        join_task = self.dag.task_dict["join_participation_region_collection"]

        self.assertEqual(join_task.trigger_rule.value, "none_failed_min_one_success")
        self.assertIn("sync_first_participation_region_page", join_task.upstream_task_ids)
        self.assertIn(
            "sync_remaining_participation_region_page",
            join_task.upstream_task_ids,
        )

    def test_source_payloads_are_not_connected_between_airflow_tasks(self):
        removed_task_ids = {
            "collect_first_bid_notice_source_payload",
            "collect_remaining_bid_notice_source_payload",
            "post_first_bid_notice_source_payload_to_backend",
            "post_remaining_bid_notice_source_payload_to_backend",
            "collect_first_license_limit_source_payload",
            "collect_remaining_license_limit_source_payload",
            "post_first_license_limit_source_payload_to_backend",
            "post_remaining_license_limit_source_payload_to_backend",
        }

        self.assertTrue(removed_task_ids.isdisjoint(self.dag.task_dict))
        self.assertFalse(
            self.dag.task_dict["sync_remaining_bid_notice_page"]
            .partial_kwargs["do_xcom_push"]
        )
        self.assertFalse(
            self.dag.task_dict["sync_remaining_license_limit_page"]
            .partial_kwargs["do_xcom_push"]
        )
        self.assertFalse(
            self.dag.task_dict["sync_remaining_participation_region_page"]
            .partial_kwargs["do_xcom_push"]
        )

    def test_nara_api_pool_is_applied_only_to_page_sync_tasks(self):
        pooled_task_ids = {
            task_id
            for task_id, task in self.dag.task_dict.items()
            if getattr(task, "pool", None) == "nara_api"
            or getattr(task, "partial_kwargs", {}).get("pool") == "nara_api"
        }

        self.assertEqual(
            pooled_task_ids,
            {
                "sync_first_bid_notice_page",
                "sync_remaining_bid_notice_page",
                "sync_first_license_limit_page",
                "sync_remaining_license_limit_page",
                "sync_first_participation_region_page",
                "sync_remaining_participation_region_page",
            },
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

    def setUp(self):
        backend_env = patch.dict(
            os.environ,
            {"MATE_BACKEND_BASE_URL": "http://backend"},
            clear=False,
        )
        backend_env.start()
        self.addCleanup(backend_env.stop)

    @staticmethod
    def execute_action(**kwargs):
        return kwargs["action"]()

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
                    "participation_region_num_of_rows": "999",
                },
                "logical_date": pendulum.datetime(2026, 7, 8, 3, 30, tz="Asia/Seoul"),
            }
        )

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            result = task_callable()

        self.assertEqual(result["collectionRunKey"], "NARA:ENRICHMENT:MANUAL:202607080300:202607080329")
        self.assertEqual(result["bidNoticeNumOfRows"], 500)
        self.assertEqual(result["licenseLimitNumOfRows"], 100)
        self.assertEqual(result["participationRegionNumOfRows"], 999)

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
        self.assertEqual(
            create_run.call_args.kwargs["operations"],
            ["BID_NOTICE_LIST", "LICENSE_LIMIT", "PARTICIPATION_REGION"],
        )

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

    @staticmethod
    def source_payload(total_count=201, request_key="stable-request-key"):
        return {
            "source": "NARA",
            "operation": "source-operation",
            "requestKey": request_key,
            "requestParams": {"pageNo": 1, "numOfRows": 100},
            "payloadJson": {
                "response": {
                    "header": {"resultCode": "00"},
                    "body": {"totalCount": total_count, "items": []},
                }
            },
        }

    def test_first_page_syncs_return_only_small_pagination_control_data(self):
        cases = (
            (
                "sync_first_bid_notice_page",
                "collect_bid_notice_page",
                "/internal/v1/nara/source-payloads",
                "BID_NOTICE_LIST",
            ),
            (
                "sync_first_license_limit_page",
                "collect_license_limit_window_page",
                "/internal/v1/nara/bid-notice-license-limits/source-payloads/ingest",
                "LICENSE_LIMIT",
            ),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
                "/internal/v1/nara/bid-notice-participation-regions/source-payloads",
                "PARTICIPATION_REGION",
            ),
        )
        collection_plan = {"pageNo": 1}

        for task_id, collect_name, endpoint_path, operation in cases:
            with self.subTest(task_id=task_id):
                task_callable = self.task_callable(task_id)
                source_payload = self.source_payload()
                collect_page = Mock(return_value=source_payload)
                post_payload = Mock(return_value={"accepted": True, "duplicate": False})

                with patch.dict(
                    task_callable.__globals__,
                    {
                        collect_name: collect_page,
                        "_post_source_payload": post_payload,
                    },
                ):
                    result = task_callable(collection_plan)

                self.assertEqual(result, {"pageNo": 1, "totalCount": 201})
                self.assertTrue(
                    {"payloadJson", "requestParams", "requestKey"}.isdisjoint(result)
                )
                collect_page.assert_called_once_with(collection_plan)
                post_payload.assert_called_once_with(
                    endpoint_path,
                    source_payload,
                    operation,
                )

    def test_official_no_data_payload_is_posted_before_zero_count_is_returned(self):
        cases = (
            ("sync_first_bid_notice_page", "collect_bid_notice_page"),
            ("sync_first_license_limit_page", "collect_license_limit_window_page"),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
            ),
        )

        for task_id, collect_name in cases:
            with self.subTest(task_id=task_id):
                task_callable = self.task_callable(task_id)
                source_payload = self.source_payload()
                source_payload["payloadJson"] = {
                    "response": {
                        "header": {"resultCode": "03", "resultMsg": "NO DATA"}
                    }
                }
                post_payload = Mock(return_value={"accepted": True})

                with patch.dict(
                    task_callable.__globals__,
                    {
                        collect_name: Mock(return_value=source_payload),
                        "_post_source_payload": post_payload,
                    },
                ):
                    result = task_callable({"pageNo": 1})

                self.assertEqual(result, {"pageNo": 1, "totalCount": 0})
                post_payload.assert_called_once()

    def test_collection_failure_never_calls_backend(self):
        cases = (
            ("sync_first_bid_notice_page", "collect_bid_notice_page"),
            ("sync_first_license_limit_page", "collect_license_limit_window_page"),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
            ),
        )

        for task_id, collect_name in cases:
            with self.subTest(task_id=task_id):
                task_callable = self.task_callable(task_id)
                post_payload = Mock()
                with patch.dict(
                    task_callable.__globals__,
                    {
                        collect_name: Mock(side_effect=RuntimeError("nara unavailable")),
                        "_post_source_payload": post_payload,
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "nara unavailable"):
                        task_callable({"pageNo": 1})

                post_payload.assert_not_called()

    def test_non_object_payload_json_never_calls_backend(self):
        cases = (
            ("sync_first_bid_notice_page", "collect_bid_notice_page"),
            ("sync_first_license_limit_page", "collect_license_limit_window_page"),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
            ),
        )

        for task_id, collect_name in cases:
            for payload in ({}, {"payloadJson": []}):
                with self.subTest(task_id=task_id, payload=payload):
                    task_callable = self.task_callable(task_id)
                    post_payload = Mock()
                    with patch.dict(
                        task_callable.__globals__,
                        {
                            collect_name: Mock(return_value=payload),
                            "_post_source_payload": post_payload,
                        },
                    ):
                        with self.assertRaises(AirflowFailException):
                            task_callable({"pageNo": 1})

                    post_payload.assert_not_called()

    def test_invalid_payload_envelope_is_preserved_before_task_fails(self):
        cases = (
            (
                "sync_first_bid_notice_page",
                "collect_bid_notice_page",
                "/internal/v1/nara/source-payloads",
                "BID_NOTICE_LIST",
            ),
            (
                "sync_first_license_limit_page",
                "collect_license_limit_window_page",
                "/internal/v1/nara/bid-notice-license-limits/source-payloads/ingest",
                "LICENSE_LIMIT",
            ),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
                "/internal/v1/nara/bid-notice-participation-regions/source-payloads",
                "PARTICIPATION_REGION",
            ),
        )

        for task_id, collect_name, endpoint_path, operation in cases:
            with self.subTest(task_id=task_id):
                task_callable = self.task_callable(task_id)
                source_payload = {"payloadJson": {"unexpected": {}}}
                post_payload = Mock(return_value={"accepted": True})
                with patch.dict(
                    task_callable.__globals__,
                    {
                        collect_name: Mock(return_value=source_payload),
                        "_post_source_payload": post_payload,
                    },
                ):
                    with self.assertRaises(AirflowFailException):
                        task_callable({"pageNo": 1})

                post_payload.assert_called_once_with(
                    endpoint_path,
                    source_payload,
                    operation,
                )

    def test_backend_failure_prevents_control_result_for_both_operations(self):
        cases = (
            ("sync_first_bid_notice_page", "collect_bid_notice_page"),
            ("sync_first_license_limit_page", "collect_license_limit_window_page"),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
            ),
        )

        for task_id, collect_name in cases:
            with self.subTest(task_id=task_id):
                task_callable = self.task_callable(task_id)
                with patch.dict(
                    task_callable.__globals__,
                    {
                        collect_name: Mock(return_value=self.source_payload()),
                        "_post_source_payload": Mock(
                            side_effect=RuntimeError("backend unavailable")
                        ),
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "backend unavailable"):
                        task_callable({"pageNo": 1})

    def test_invalid_total_count_fails_after_backend_preserves_source_payload(self):
        cases = (
            ("sync_first_bid_notice_page", "collect_bid_notice_page"),
            ("sync_first_license_limit_page", "collect_license_limit_window_page"),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
            ),
        )

        for task_id, collect_name in cases:
            for invalid_total_count in (None, True, -1, "100", 1.5):
                with self.subTest(
                    task_id=task_id,
                    total_count=invalid_total_count,
                ):
                    task_callable = self.task_callable(task_id)
                    source_payload = self.source_payload(invalid_total_count)
                    post_payload = Mock(return_value={"accepted": True})
                    with patch.dict(
                        task_callable.__globals__,
                        {
                            collect_name: Mock(return_value=source_payload),
                            "_post_source_payload": post_payload,
                        },
                    ):
                        with self.assertRaises(AirflowFailException):
                            task_callable({"pageNo": 1})

                    post_payload.assert_called_once()

    def test_backend_acceptance_is_confirmed_before_total_count_validation(self):
        cases = (
            ("sync_first_bid_notice_page", "collect_bid_notice_page"),
            ("sync_first_license_limit_page", "collect_license_limit_window_page"),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
            ),
        )

        for task_id, collect_name in cases:
            with self.subTest(task_id=task_id):
                task_callable = self.task_callable(task_id)
                backend_error = RuntimeError("backend unavailable")
                with patch.dict(
                    task_callable.__globals__,
                    {
                        collect_name: Mock(return_value=self.source_payload(None)),
                        "_post_source_payload": Mock(side_effect=backend_error),
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "backend unavailable"):
                        task_callable({"pageNo": 1})

    def test_backend_failure_retries_collection_with_the_same_request_key(self):
        cases = (
            ("sync_first_bid_notice_page", "collect_bid_notice_page"),
            (
                "sync_first_participation_region_page",
                "collect_participation_region_window_page",
            ),
        )

        for task_id, collect_name in cases:
            with self.subTest(task_id=task_id):
                task_callable = self.task_callable(task_id)
                source_payload = self.source_payload(request_key="same-window-page-key")
                collect_page = Mock(return_value=source_payload)
                post_payload = Mock(
                    side_effect=[
                        RuntimeError("response lost"),
                        {"accepted": True, "duplicate": True},
                    ]
                )

                with patch.dict(
                    task_callable.__globals__,
                    {
                        collect_name: collect_page,
                        "_post_source_payload": post_payload,
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "response lost"):
                        task_callable({"pageNo": 1})
                    result = task_callable({"pageNo": 1})

                self.assertEqual(result, {"pageNo": 1, "totalCount": 201})
                self.assertEqual(collect_page.call_count, 2)
                self.assertEqual(post_payload.call_count, 2)
                self.assertEqual(
                    [call.args[1]["requestKey"] for call in post_payload.call_args_list],
                    ["same-window-page-key", "same-window-page-key"],
                )

    def test_remaining_page_syncs_return_none_and_disable_xcom_push(self):
        cases = (
            ("sync_remaining_bid_notice_page", "sync_bid_notice_page"),
            ("sync_remaining_license_limit_page", "sync_license_limit_window_page"),
            (
                "sync_remaining_participation_region_page",
                "sync_participation_region_window_page",
            ),
        )
        collection_plan = {"pageNo": 2}

        for task_id, sync_name in cases:
            with self.subTest(task_id=task_id):
                task = self.dag.task_dict[task_id]
                sync_page = Mock(return_value={"pageNo": 2, "totalCount": 201})
                with patch.dict(task.python_callable.__globals__, {sync_name: sync_page}):
                    result = task.python_callable(collection_plan)

                self.assertIsNone(result)
                self.assertFalse(task.partial_kwargs["do_xcom_push"])
                sync_page.assert_called_once_with(collection_plan)

    @patch.dict(
        os.environ,
        {
            "MATE_BACKEND_BASE_URL": "http://backend",
            "MATE_BACKEND_HTTP_TIMEOUT_SECONDS": "9",
            "MATE_BACKEND_INGESTION_TOKEN": "token",
        },
        clear=True,
    )
    def test_readiness_sensor_uses_backend_contract_and_returns_no_xcom_payload(self):
        task_callable = self.task_callable("wait_for_bid_notice_list_readiness")
        fetch_readiness = Mock(
            return_value={
                **READINESS_PAYLOAD,
                "pendingPayloadCount": 0,
                "readyToComplete": True,
            }
        )

        with patch.dict(
            task_callable.__globals__,
            {
                "fetch_collection_operation_readiness": fetch_readiness,
                "execute_remote_call": self.execute_action,
            },
        ):
            result = task_callable(
                {"collectionRunId": 101},
                "BID_NOTICE_LIST",
            )

        self.assertTrue(result.is_done)
        self.assertIsNone(result.xcom_value)
        fetch_readiness.assert_called_once_with(
            endpoint_url=(
                "http://backend/internal/v1/nara/collection-runs/101/"
                "operations/BID_NOTICE_LIST/readiness"
            ),
            collection_run_id=101,
            operation="BID_NOTICE_LIST",
            timeout_seconds=9,
            auth_token="token",
        )

    def test_readiness_sensor_waits_for_pending_payloads_without_task_failure(self):
        task_callable = self.task_callable("wait_for_bid_notice_list_readiness")
        fetch_readiness = Mock(return_value=dict(READINESS_PAYLOAD))

        with patch.dict(
            task_callable.__globals__,
            {
                "fetch_collection_operation_readiness": fetch_readiness,
                "execute_remote_call": self.execute_action,
            },
        ):
            result = task_callable(
                {"collectionRunId": 101},
                "BID_NOTICE_LIST",
            )

        self.assertFalse(result.is_done)
        self.assertIsNone(result.xcom_value)

    def test_readiness_sensor_allows_partial_success_when_backend_is_ready(self):
        task_callable = self.task_callable("wait_for_bid_notice_list_readiness")
        payload = {
            **READINESS_PAYLOAD,
            "pendingPayloadCount": 0,
            "processedPayloadCount": 0,
            "partiallyProcessedPayloadCount": 3,
            "readyToComplete": True,
        }

        with patch.dict(
            task_callable.__globals__,
            {
                "fetch_collection_operation_readiness": Mock(return_value=payload),
                "execute_remote_call": self.execute_action,
            },
        ):
            result = task_callable(
                {"collectionRunId": 101},
                "BID_NOTICE_LIST",
            )

        self.assertTrue(result.is_done)

    def test_readiness_sensor_failed_payload_takes_precedence_over_pending_or_ready(self):
        task_callable = self.task_callable("wait_for_bid_notice_list_readiness")

        for pending_count, ready_to_complete in ((1, False), (0, True)):
            payload = {
                **READINESS_PAYLOAD,
                "pendingPayloadCount": pending_count,
                "failedPayloadCount": 1,
                "readyToComplete": ready_to_complete,
            }
            with self.subTest(
                pending_count=pending_count,
                ready_to_complete=ready_to_complete,
            ):
                with patch.dict(
                    task_callable.__globals__,
                    {
                        "fetch_collection_operation_readiness": Mock(
                            return_value=payload
                        ),
                        "execute_remote_call": self.execute_action,
                    },
                ):
                    with self.assertRaisesRegex(
                        AirflowFailException,
                        "failed source payload jobs",
                    ):
                        task_callable(
                            {"collectionRunId": 101},
                            "BID_NOTICE_LIST",
                        )

    def test_readiness_sensor_rejects_terminal_but_not_ready_snapshot(self):
        task_callable = self.task_callable("wait_for_bid_notice_list_readiness")
        payload = {
            **READINESS_PAYLOAD,
            "pendingPayloadCount": 0,
            "failedPayloadCount": 0,
            "readyToComplete": False,
        }

        with patch.dict(
            task_callable.__globals__,
            {
                "fetch_collection_operation_readiness": Mock(return_value=payload),
                "execute_remote_call": self.execute_action,
            },
        ):
            with self.assertRaisesRegex(
                AirflowFailException,
                "state is inconsistent",
            ):
                task_callable(
                    {"collectionRunId": 101},
                    "BID_NOTICE_LIST",
                )

    def test_readiness_log_context_maps_all_counts_and_status_precedence(self):
        task_callable = self.task_callable("wait_for_bid_notice_list_readiness")
        build_log_context = task_callable.__globals__["_readiness_log_context"]

        waiting_context = build_log_context(READINESS_PAYLOAD)
        self.assertEqual(waiting_context.status, "WAITING")
        self.assertEqual(waiting_context.source_payload_count, 3)
        self.assertEqual(waiting_context.pending_payload_count, 1)
        self.assertEqual(waiting_context.processed_payload_count, 1)
        self.assertEqual(waiting_context.partially_processed_payload_count, 1)
        self.assertEqual(waiting_context.failed_payload_count, 0)
        self.assertEqual(waiting_context.item_count, 20)
        self.assertEqual(waiting_context.failed_item_count, 2)

        ready_context = build_log_context(
            {
                **READINESS_PAYLOAD,
                "pendingPayloadCount": 0,
                "readyToComplete": True,
            }
        )
        self.assertEqual(ready_context.status, "READY")

        failed_context = build_log_context(
            {
                **READINESS_PAYLOAD,
                "failedPayloadCount": 1,
                "readyToComplete": True,
            }
        )
        self.assertEqual(failed_context.status, "FAILED")

    def test_build_first_license_limit_page_plan_uses_collection_context(self):
        result = self.task_callable("build_first_license_limit_page_plan")(
            {
                "queryWindow": {"collectionMode": "INCREMENTAL"},
                "licenseLimitNumOfRows": 100,
                "collectionRunId": 101,
            }
        )

        self.assertEqual(result["pageNo"], 1)
        self.assertEqual(result["numOfRows"], 100)
        self.assertEqual(result["collectionRunId"], 101)
        self.assertEqual(result["collectionOperation"], "LICENSE_LIMIT")

    def test_choose_license_limit_collection_path_uses_zero_notice_boundary(self):
        choose_path = self.task_callable("choose_license_limit_collection_path")

        self.assertEqual(
            choose_path({"totalNoticeCount": 0}),
            "skip_license_limit_collection",
        )
        self.assertEqual(
            choose_path({"totalNoticeCount": 1}),
            "build_first_license_limit_page_plan",
        )

    def test_choose_license_limit_collection_path_rejects_invalid_notice_count(self):
        choose_path = self.task_callable("choose_license_limit_collection_path")

        for payload in (
            {},
            {"totalNoticeCount": None},
            {"totalNoticeCount": True},
            {"totalNoticeCount": -1},
            {"totalNoticeCount": "0"},
        ):
            with self.subTest(payload=payload):
                with self.assertRaises(BackendCollectionRunError):
                    choose_path(payload)

    def test_build_first_participation_region_page_plan_uses_collection_context(self):
        query_window = {"collectionMode": "INCREMENTAL"}
        result = self.task_callable("build_first_participation_region_page_plan")(
            {
                "queryWindow": query_window,
                "participationRegionNumOfRows": 999,
                "collectionRunId": 101,
            }
        )

        self.assertEqual(
            result,
            {
                "queryWindow": query_window,
                "inqryDiv": "1",
                "pageNo": 1,
                "numOfRows": 999,
                "collectionRunId": 101,
                "collectionOperation": "PARTICIPATION_REGION",
            },
        )

    def test_choose_participation_region_path_uses_zero_notice_boundary(self):
        choose_path = self.task_callable("choose_participation_region_collection_path")

        self.assertEqual(
            choose_path({"totalNoticeCount": 0}),
            "skip_participation_region_collection",
        )
        self.assertEqual(
            choose_path({"totalNoticeCount": 1}),
            "build_first_participation_region_page_plan",
        )

    def test_choose_participation_region_path_rejects_invalid_notice_count(self):
        choose_path = self.task_callable("choose_participation_region_collection_path")

        for payload in (
            {},
            {"totalNoticeCount": None},
            {"totalNoticeCount": True},
            {"totalNoticeCount": -1},
            {"totalNoticeCount": "0"},
        ):
            with self.subTest(payload=payload):
                with self.assertRaises(BackendCollectionRunError):
                    choose_path(payload)

    @patch.dict(
        os.environ,
        {
            "NARA_SERVICE_KEY": "secret-key",
            "NARA_PARTICIPATION_REGION_URL": "https://example.test/regions",
            "NARA_PARTICIPATION_REGION_HTTP_TIMEOUT_SECONDS": "8",
        },
        clear=True,
    )
    def test_collect_participation_region_page_uses_runtime_config(self):
        task_callable = self.task_callable("sync_first_participation_region_page")
        collect_page = task_callable.__globals__["collect_participation_region_window_page"]
        collect_payload = Mock(return_value=self.source_payload())
        collection_plan = {
            "queryWindow": {"inqryBgnDt": "202607180000", "inqryEndDt": "202607180029"},
            "inqryDiv": "1",
            "pageNo": 2,
            "numOfRows": 500,
            "collectionRunId": 101,
            "collectionOperation": "PARTICIPATION_REGION",
        }

        with patch.dict(
            collect_page.__globals__,
            {
                "collect_participation_region_window_source_payload": collect_payload,
                "execute_remote_call": self.execute_action,
            },
        ):
            result = collect_page(collection_plan)

        self.assertEqual(result, self.source_payload())
        collect_payload.assert_called_once_with(
            nara_base_url="https://example.test/regions",
            service_key="secret-key",
            query_window=collection_plan["queryWindow"],
            page_no=2,
            num_of_rows=500,
            timeout_seconds=8,
            collection_run_id=101,
            collection_operation="PARTICIPATION_REGION",
            inqry_div="1",
        )

    def test_participation_region_num_of_rows_uses_env_for_none_and_rejects_invalid(self):
        task_callable = self.task_callable("build_collection_window")
        base_params = {
            "window_minutes": 30,
            "overlap_minutes": 0,
            "window_start": "",
            "window_end": "",
            "collection_mode": "INCREMENTAL",
            "bid_notice_num_of_rows": "500",
            "license_limit_num_of_rows": "100",
            "participation_region_num_of_rows": None,
        }
        context = {
            "params": base_params,
            "logical_date": pendulum.datetime(2026, 7, 18, 0, 30, tz="Asia/Seoul"),
        }

        for fallback_value in (None, "", "   "):
            with self.subTest(fallback_value=fallback_value):
                params = {
                    **base_params,
                    "participation_region_num_of_rows": fallback_value,
                }
                with patch.dict(
                    os.environ,
                    {"NARA_PARTICIPATION_REGION_NUM_OF_ROWS": "777"},
                    clear=False,
                ), patch.dict(
                    task_callable.__globals__,
                    {
                        "get_current_context": Mock(
                            return_value={**context, "params": params}
                        )
                    },
                ):
                    result = task_callable()

                self.assertEqual(result["participationRegionNumOfRows"], 777)

        for valid_value in (100, "100"):
            with self.subTest(valid_value=valid_value):
                params = {
                    **base_params,
                    "participation_region_num_of_rows": valid_value,
                }
                with patch.dict(
                    task_callable.__globals__,
                    {
                        "get_current_context": Mock(
                            return_value={**context, "params": params}
                        )
                    },
                ):
                    result = task_callable()

                self.assertEqual(result["participationRegionNumOfRows"], 100)

        for invalid_value in (True, False, 1.5, 0, -1, "0", "not-a-number"):
            with self.subTest(value=invalid_value):
                params = {**base_params, "participation_region_num_of_rows": invalid_value}
                with patch.dict(
                    task_callable.__globals__,
                    {
                        "get_current_context": Mock(
                            return_value={**context, "params": params}
                        )
                    },
                ):
                    with self.assertRaises(ValueError):
                        task_callable()

    @patch.dict(os.environ, {"MATE_BACKEND_BASE_URL": "http://backend"}, clear=True)
    def test_complete_participation_region_operation_delegates_to_backend(self):
        task_callable = self.task_callable("complete_participation_region_operation")
        complete_operation = Mock(return_value={"operation": "PARTICIPATION_REGION"})

        with patch.dict(
            task_callable.__globals__,
            {
                "complete_collection_operation": complete_operation,
                "execute_remote_call": self.execute_action,
            },
        ):
            result = task_callable({"collectionRunId": 101})

        self.assertEqual(result, {"operation": "PARTICIPATION_REGION"})
        self.assertEqual(
            complete_operation.call_args.kwargs["endpoint_url"],
            "http://backend/internal/v1/nara/collection-runs/101/"
            "operations/PARTICIPATION_REGION/complete",
        )
        self.assertEqual(
            complete_operation.call_args.kwargs["operation"],
            "PARTICIPATION_REGION",
        )

    @patch.dict(os.environ, {"MATE_BACKEND_BASE_URL": "http://backend"}, clear=True)
    def test_complete_bid_notice_operation_delegates_to_backend_client(self):
        task_callable = self.task_callable("complete_bid_notice_list_operation")
        complete_operation = Mock(return_value={"operation": "BID_NOTICE_LIST"})

        with patch.dict(task_callable.__globals__, {"complete_collection_operation": complete_operation}):
            result = task_callable({"collectionRunId": 101})

        self.assertEqual(result, {"operation": "BID_NOTICE_LIST"})
        complete_operation.assert_called_once()


if __name__ == "__main__":
    unittest.main()
