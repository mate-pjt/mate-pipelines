import ast
import os
import unittest
from datetime import timedelta
from pathlib import Path
from unittest.mock import Mock, patch

import pendulum
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.bid_notice_enrichment import (
    bid_notice_runtime,
    license_limit_runtime,
    participation_region_runtime,
)
from mate_pipelines.bid_notice_enrichment.source_payload_runtime import (
    source_payload_log_context,
)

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

BUSINESS_GROUP_IDS = (
    "collect_construction_bid_notices",
    "collect_goods_bid_notices",
    "collect_service_bid_notices",
)
BUSINESS_TASK_SUFFIXES = (
    "build_registered_first_page_plan",
    "sync_registered_first_page",
    "build_registered_remaining_page_plans",
    "sync_registered_remaining_page",
    "registered_pages_delivered",
    "build_changed_first_page_plan",
    "sync_changed_first_page",
    "build_changed_remaining_page_plans",
    "sync_changed_remaining_page",
    "changed_pages_delivered",
    "business_pages_delivered",
)


def grouped_task_id(group_id, task_suffix):
    return f"{group_id}.{task_suffix}"


def imported_modules(path):
    tree = ast.parse(path.read_text())
    modules = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
        elif isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
    return modules


def dag_structure_signature(dag):
    operator_attributes = (
        "trigger_rule",
        "pool",
        "retries",
        "retry_delay",
        "retry_exponential_backoff",
        "max_retry_delay",
        "priority_weight",
        "execution_timeout",
        "do_xcom_push",
    )
    return {
        task_id: {
            "operator_type": type(task).__name__,
            "upstream": sorted(task.upstream_task_ids),
            "downstream": sorted(task.downstream_task_ids),
            "settings": {
                attribute: repr(getattr(task, attribute, None))
                for attribute in operator_attributes
            },
        }
        for task_id, task in sorted(dag.task_dict.items())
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

    def test_repeated_parse_produces_the_same_dag_structure(self):
        dag_path = DAG_FOLDER / "nara_bid_notice_enrichment_sync.py"
        first_bag = DagBag(dag_folder=str(dag_path), include_examples=False)
        second_bag = DagBag(dag_folder=str(dag_path), include_examples=False)

        self.assertEqual(first_bag.import_errors, {})
        self.assertEqual(second_bag.import_errors, {})
        self.assertEqual(
            dag_structure_signature(
                first_bag.get_dag("nara_bid_notice_enrichment_sync")
            ),
            dag_structure_signature(
                second_bag.get_dag("nara_bid_notice_enrichment_sync")
            ),
        )

    def test_dag_and_page_lifecycle_keep_the_approved_import_boundaries(self):
        dag_imports = imported_modules(
            DAG_FOLDER / "nara_bid_notice_enrichment_sync.py"
        )
        direct_mate_imports = {
            module for module in dag_imports if module.startswith("mate_pipelines.")
        }
        self.assertTrue(
            all(
                module.startswith("mate_pipelines.bid_notice_enrichment.")
                for module in direct_mate_imports
            )
        )

        page_lifecycle_imports = imported_modules(
            PROJECT_ROOT
            / "components"
            / "mate_pipelines"
            / "bid_notice_enrichment"
            / "page_lifecycle.py"
        )
        airflow_imports = {
            module
            for module in page_lifecycle_imports
            if module == "airflow" or module.startswith("airflow.")
        }
        self.assertTrue(
            all(
                module == "airflow.sdk" or module.startswith("airflow.sdk.")
                for module in airflow_imports
            )
        )

    def test_enrichment_dag_metadata(self):
        self.assertEqual(self.dag.dag_id, "nara_bid_notice_enrichment_sync")
        self.assertFalse(self.dag.catchup)
        self.assertEqual(self.dag.params["window_minutes"], 30)
        self.assertEqual(self.dag.params["collection_mode"], "INCREMENTAL")
        self.assertEqual(self.dag.params["participation_region_num_of_rows"], "")
        self.assertEqual(self.dag.params["purchase_item_num_of_rows"], "")
        self.assertIs(self.dag.params["skip_purchase_items"], False)
        self.assertEqual(
            self.dag.tags,
            {
                "mate",
                "nara",
                "bid-notice",
                "enrichment",
                "participation-region",
                "purchase-item",
            },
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
                expected_trigger_rule = (
                    "all_success"
                    if task_id == "wait_for_bid_notice_list_readiness"
                    else "none_failed_min_one_success"
                )
                self.assertEqual(sensor.trigger_rule.value, expected_trigger_rule)

    def test_enrichment_dag_has_expected_tasks(self):
        expected_tasks = {
            "build_collection_window",
            "create_collection_run",
            "all_bid_notice_pages_delivered",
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
            "check_purchase_item_operation_included",
            "create_purchase_item_target_snapshot",
            "join_purchase_item_windows",
            "wait_for_purchase_item_window_processing",
            "fetch_unresolved_purchase_item_targets",
            "sync_unresolved_purchase_item_target",
            "wait_for_purchase_item_final_readiness",
            "complete_purchase_item_operation",
            "assert_purchase_item_terminal_status",
            "choose_purchase_item_finalization_path",
            "skip_purchase_item_failure",
            "fail_purchase_item_operation",
        }
        expected_tasks.update(
            f"{prefix}_{operation}_operation{suffix}"
            for operation in ("bid_notice_list", "license_limit", "participation_region")
            for prefix, suffix in (("observe", ""), ("notify", "_failure"), ("assert", "_result"))
        )
        expected_tasks.update({"observe_purchase_item_operation", "assert_purchase_item_operation_result"})
        expected_tasks.update(
            grouped_task_id(group_id, suffix)
            for group_id in BUSINESS_GROUP_IDS
            for suffix in BUSINESS_TASK_SUFFIXES
        )
        expected_tasks.update(
            grouped_task_id(group_id, suffix)
            for group_id in (
                "collect_goods_purchase_items",
                "collect_service_purchase_items",
            )
            for suffix in (
                "choose_window_path",
                "skip_window",
                "build_first_window_page_plan",
                "sync_first_window_page",
                "build_remaining_window_page_plans",
                "sync_remaining_window_page",
                "window_delivered",
            )
        )

        self.assertEqual(set(self.dag.task_dict), expected_tasks)

    def test_enrichment_dag_key_dependencies(self):
        tasks = self.dag.task_dict

        self.assertIn(
            "create_collection_run",
            tasks["build_collection_window"].downstream_task_ids,
        )
        for group_id in BUSINESS_GROUP_IDS:
            for query_type in ("registered", "changed"):
                with self.subTest(group_id=group_id, query_type=query_type):
                    first_plan_id = grouped_task_id(
                        group_id, f"build_{query_type}_first_page_plan"
                    )
                    first_sync_id = grouped_task_id(
                        group_id, f"sync_{query_type}_first_page"
                    )
                    remaining_plan_id = grouped_task_id(
                        group_id, f"build_{query_type}_remaining_page_plans"
                    )
                    remaining_sync_id = grouped_task_id(
                        group_id, f"sync_{query_type}_remaining_page"
                    )
                    query_join_id = grouped_task_id(
                        group_id, f"{query_type}_pages_delivered"
                    )

                    self.assertIn(first_sync_id, tasks[first_plan_id].downstream_task_ids)
                    self.assertIn(
                        remaining_plan_id,
                        tasks[first_sync_id].downstream_task_ids,
                    )
                    self.assertIn(
                        remaining_sync_id,
                        tasks[remaining_plan_id].downstream_task_ids,
                    )
                    self.assertEqual(
                        tasks[query_join_id].upstream_task_ids,
                        {first_sync_id, remaining_sync_id},
                    )
                    self.assertEqual(
                        tasks[query_join_id].trigger_rule.value,
                        "none_failed_min_one_success",
                    )

            business_join_id = grouped_task_id(group_id, "business_pages_delivered")
            self.assertEqual(
                tasks[business_join_id].upstream_task_ids,
                {
                    grouped_task_id(group_id, "registered_pages_delivered"),
                    grouped_task_id(group_id, "changed_pages_delivered"),
                },
            )
            self.assertEqual(tasks[business_join_id].trigger_rule.value, "all_success")
        self.assertEqual(
            tasks["all_bid_notice_pages_delivered"].upstream_task_ids,
            {
                grouped_task_id(group_id, "business_pages_delivered")
                for group_id in BUSINESS_GROUP_IDS
            },
        )
        self.assertEqual(
            tasks["wait_for_bid_notice_list_readiness"].upstream_task_ids,
            {"create_collection_run", "all_bid_notice_pages_delivered"},
        )
        self.assertEqual(
            tasks["wait_for_bid_notice_list_readiness"].downstream_task_ids,
            {"complete_bid_notice_list_operation", "observe_bid_notice_list_operation"},
        )
        self.assertEqual(
            tasks["complete_bid_notice_list_operation"].downstream_task_ids,
            {
                "choose_license_limit_collection_path",
                "choose_participation_region_collection_path",
                "create_purchase_item_target_snapshot",
                "observe_bid_notice_list_operation",
            },
        )
        self.assertEqual(
            tasks["choose_license_limit_collection_path"].downstream_task_ids,
            {"build_first_license_limit_page_plan", "skip_license_limit_collection", "observe_license_limit_operation"},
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
            {"wait_for_license_limit_readiness", "observe_license_limit_operation"},
        )
        self.assertEqual(
            tasks["wait_for_license_limit_readiness"].downstream_task_ids,
            {"complete_license_limit_operation", "observe_license_limit_operation"},
        )
        self.assertEqual(
            tasks["choose_participation_region_collection_path"].downstream_task_ids,
            {
                "build_first_participation_region_page_plan",
                "skip_participation_region_collection",
                "observe_participation_region_operation",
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
            {"wait_for_participation_region_readiness", "observe_participation_region_operation"},
        )
        self.assertEqual(
            tasks["wait_for_participation_region_readiness"].downstream_task_ids,
            {"complete_participation_region_operation", "observe_participation_region_operation"},
        )
        self.assertTrue(
            tasks["complete_license_limit_operation"].downstream_task_ids.isdisjoint(
                {
                    "choose_participation_region_collection_path",
                    "wait_for_participation_region_readiness",
                }
            )
        )

    def test_finalization_preserves_leaf_failures_and_sibling_collection_independence(self):
        tasks = self.dag.task_dict
        expected_leaves = {f"assert_{name}_operation_result" for name in (
            "bid_notice_list", "license_limit", "participation_region", "purchase_item")}
        self.assertEqual({item.task_id for item in self.dag.leaves}, expected_leaves)
        for name in ("license_limit", "participation_region", "purchase_item"):
            observer = tasks[f"observe_{name}_operation"]
            self.assertEqual(observer.trigger_rule.value, "all_done")
            self.assertIn("notify_bid_notice_list_operation_failure", observer.upstream_task_ids)
            self.assertNotIn(
                "notify_bid_notice_list_operation_failure",
                tasks[
                    "create_purchase_item_target_snapshot"
                    if name == "purchase_item"
                    else f"choose_{name}_collection_path"
                ].upstream_task_ids,
            )
        for name in ("bid_notice_list", "license_limit", "participation_region", "purchase_item"):
            notification_id = (
                "fail_purchase_item_operation" if name == "purchase_item" else f"notify_{name}_operation_failure"
            )
            notification = tasks[notification_id]
            self.assertEqual(notification.retries, 2)
            self.assertEqual(notification.retry_delay.total_seconds(), 60)
            self.assertEqual(notification.execution_timeout.total_seconds(), 60)
            self.assertFalse(notification.retry_exponential_backoff)
            assertion = tasks[f"assert_{name}_operation_result"]
            self.assertEqual(assertion.trigger_rule.value, "all_done")
            self.assertEqual(assertion.retries, 0)

    def test_purchase_item_exclusion_gate_skips_only_purchase_item_tasks(self):
        from mate_pipelines.bid_notice_enrichment.purchase_item_flow import purchase_item_operation_tasks

        gate = self.dag.task_dict["check_purchase_item_operation_included"]
        self.assertTrue(gate.ignore_downstream_trigger_rules)
        self.assertEqual(gate.upstream_task_ids, {"create_collection_run"})
        self.assertEqual(gate.downstream_task_ids, {"create_purchase_item_target_snapshot"})
        # 건너뛰는 범위는 구매품목 수집과 그 종료 확인뿐이며 다른 작업과 실패 통지는 그대로 돈다.
        self.assertEqual(
            set(gate.get_flat_relative_ids(upstream=False)),
            set(purchase_item_operation_tasks().task_ids) | {
                "observe_purchase_item_operation",
                "choose_purchase_item_finalization_path",
                "skip_purchase_item_failure",
                "fail_purchase_item_operation",
                "assert_purchase_item_operation_result",
            },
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
        for group_id in BUSINESS_GROUP_IDS:
            for query_type in ("registered", "changed"):
                task_id = grouped_task_id(
                    group_id, f"sync_{query_type}_remaining_page"
                )
                self.assertFalse(
                    self.dag.task_dict[task_id].partial_kwargs["do_xcom_push"]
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
                *{
                    grouped_task_id(group_id, f"sync_{query_type}_{page_kind}_page")
                    for group_id in BUSINESS_GROUP_IDS
                    for query_type in ("registered", "changed")
                    for page_kind in ("first", "remaining")
                },
                "sync_first_license_limit_page",
                "sync_remaining_license_limit_page",
                "sync_first_participation_region_page",
                "sync_remaining_participation_region_page",
                "collect_goods_purchase_items.sync_first_window_page",
                "collect_goods_purchase_items.sync_remaining_window_page",
                "collect_service_purchase_items.sync_first_window_page",
                "collect_service_purchase_items.sync_remaining_window_page",
                "sync_unresolved_purchase_item_target",
            },
        )

    def test_bid_notice_page_tasks_keep_shared_retry_policy(self):
        for task_id in (
            grouped_task_id(group_id, f"sync_{query_type}_{page_kind}_page")
            for group_id in BUSINESS_GROUP_IDS
            for query_type in ("registered", "changed")
            for page_kind in ("first", "remaining")
        ):
            with self.subTest(task_id=task_id):
                task = self.dag.task_dict[task_id]
                settings = {
                    name: getattr(task, name, None)
                    or task.partial_kwargs.get(name)
                    for name in (
                        "retries",
                        "retry_delay",
                        "retry_exponential_backoff",
                        "max_retry_delay",
                    )
                }

                self.assertEqual(settings["retries"], 2)
                self.assertEqual(settings["retry_delay"], timedelta(minutes=1))
                self.assertTrue(settings["retry_exponential_backoff"])
                self.assertEqual(
                    settings["max_retry_delay"],
                    timedelta(minutes=2),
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
            }
        )

        with patch.dict(task_callable.__globals__, {"get_current_context": get_current_context}):
            result = task_callable()

        self.assertEqual(result["collectionRunKey"], "NARA:ENRICHMENT:MANUAL:202607080300:202607080329")
        self.assertNotIn("excludedOperations", result)
        self.assertEqual(result["bidNoticeNumOfRows"], 500)
        self.assertEqual(result["licenseLimitNumOfRows"], 100)
        self.assertEqual(result["participationRegionNumOfRows"], 999)

    def test_backfill_can_exclude_purchase_items_with_a_separate_run_key(self):
        task_callable = self.task_callable("build_collection_window")
        params = {
            "window_minutes": 30,
            "overlap_minutes": 0,
            "window_start": "2021-01-04T00:00:00+09:00",
            "window_end": "2021-01-04T23:59:59+09:00",
            "collection_mode": "BACKFILL",
            "bid_notice_num_of_rows": "100",
        }

        for skip, expected_key, expected_excluded in (
            (False, "NARA:ENRICHMENT:BACKFILL:202101040000:202101042359", None),
            (
                True,
                "NARA:ENRICHMENT:BACKFILL:202101040000:202101042359:EXCLUDE:PURCHASE_ITEM",
                ["PURCHASE_ITEM"],
            ),
        ):
            context = {"params": {**params, "skip_purchase_items": skip}}
            with self.subTest(skip=skip), patch.dict(
                task_callable.__globals__,
                {"get_current_context": Mock(return_value=context)},
            ):
                result = task_callable()
                self.assertEqual(result["collectionRunKey"], expected_key)
                self.assertEqual(result.get("excludedOperations"), expected_excluded)

    def test_purchase_item_exclusion_is_rejected_outside_backfill_or_for_non_bool(self):
        task_callable = self.task_callable("build_collection_window")
        params = {
            "window_minutes": 30,
            "overlap_minutes": 0,
            "window_start": "2026-07-08T03:00:00+09:00",
            "window_end": "2026-07-08T03:29:59+09:00",
        }

        for collection_mode, skip, message in (
            ("INCREMENTAL", True, "only when collection_mode is BACKFILL"),
            ("MANUAL", True, "only when collection_mode is BACKFILL"),
            ("BACKFILL", "true", "must be true or false"),
            ("BACKFILL", "false", "must be true or false"),
        ):
            context = {
                "params": {**params, "collection_mode": collection_mode, "skip_purchase_items": skip},
            }
            with self.subTest(collection_mode=collection_mode, skip=skip), patch.dict(
                task_callable.__globals__,
                {"get_current_context": Mock(return_value=context)},
            ):
                with self.assertRaisesRegex(ValueError, message):
                    task_callable()

    def test_build_collection_window_rejects_partial_manual_window_without_logical_date(self):
        task_callable = self.task_callable("build_collection_window")
        base_params = {
            "window_minutes": 30,
            "overlap_minutes": 0,
            "window_start": "",
            "window_end": "",
            "collection_mode": "BACKFILL",
        }

        for provided_name, provided_value in (
            ("window_start", "2026-07-08T03:00:00+09:00"),
            ("window_end", "2026-07-08T03:29:59+09:00"),
        ):
            context = {
                "params": {**base_params, provided_name: provided_value},
            }
            with self.subTest(provided_name=provided_name), patch.dict(
                task_callable.__globals__,
                {"get_current_context": Mock(return_value=context)},
            ):
                with self.assertRaisesRegex(ValueError, "must be provided together"):
                    task_callable()

    def test_build_collection_window_still_uses_logical_date_for_incremental_run(self):
        task_callable = self.task_callable("build_collection_window")
        context = {
            "params": {
                "window_minutes": 30,
                "overlap_minutes": 0,
                "window_start": "",
                "window_end": "",
                "collection_mode": "INCREMENTAL",
                "bid_notice_num_of_rows": "500",
                "license_limit_num_of_rows": "100",
                "participation_region_num_of_rows": "999",
                "purchase_item_num_of_rows": "999",
            },
            "logical_date": pendulum.datetime(2026, 7, 8, 3, 30, tz="Asia/Seoul"),
        }

        with patch.dict(
            task_callable.__globals__,
            {"get_current_context": Mock(return_value=context)},
        ):
            result = task_callable()

        self.assertEqual(
            result["collectionRunKey"],
            "NARA:ENRICHMENT:INCREMENTAL:202607080300:202607080329",
        )
        self.assertEqual(result["queryWindow"]["collectionMode"], "INCREMENTAL")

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
            [
                "BID_NOTICE_LIST",
                "LICENSE_LIMIT",
                "PARTICIPATION_REGION",
                "PURCHASE_ITEM",
            ],
        )

    @patch.dict(os.environ, {"MATE_BACKEND_BASE_URL": "http://backend"}, clear=True)
    def test_create_collection_run_omits_excluded_purchase_item_operation(self):
        task_callable = self.task_callable("create_collection_run")
        create_run = Mock(return_value={"collectionRunId": "102"})
        collection_window = {
            "queryWindow": {
                "collectionMode": "BACKFILL",
                "windowStart": "2021-01-04T00:00:00+09:00",
                "windowEnd": "2021-01-04T23:59:59+09:00",
            },
            "collectionRunKey": "NARA:ENRICHMENT:BACKFILL:202101040000:202101042359:EXCLUDE:PURCHASE_ITEM",
            "excludedOperations": ["PURCHASE_ITEM"],
        }

        with patch.dict(task_callable.__globals__, {"create_collection_run": create_run}):
            result = task_callable(collection_window)

        self.assertEqual(result["excludedOperations"], ["PURCHASE_ITEM"])
        self.assertEqual(
            create_run.call_args.kwargs["operations"],
            ["BID_NOTICE_LIST", "LICENSE_LIMIT", "PARTICIPATION_REGION"],
        )
        self.assertEqual(
            create_run.call_args.kwargs["collection_run_key"],
            "NARA:ENRICHMENT:BACKFILL:202101040000:202101042359:EXCLUDE:PURCHASE_ITEM",
        )

    def test_purchase_item_gate_continues_only_when_operation_is_included(self):
        task_callable = self.task_callable("check_purchase_item_operation_included")

        self.assertTrue(task_callable({"collectionRunId": 101}))
        self.assertFalse(task_callable({"collectionRunId": 102, "excludedOperations": ["PURCHASE_ITEM"]}))

    def test_six_first_page_plans_share_run_and_preserve_business_and_query(self):
        collection_context = {
            "queryWindow": {"collectionMode": "INCREMENTAL"},
            "bidNoticeNumOfRows": 500,
            "collectionRunId": 101,
        }
        business_by_group = {
            "collect_construction_bid_notices": "CONSTRUCTION",
            "collect_goods_bid_notices": "GOODS",
            "collect_service_bid_notices": "SERVICE",
        }

        for group_id, business_type in business_by_group.items():
            for query_type, inqry_div in (("registered", "1"), ("changed", "3")):
                task_id = grouped_task_id(
                    group_id, f"build_{query_type}_first_page_plan"
                )
                with self.subTest(task_id=task_id):
                    result = self.task_callable(task_id)(
                        collection_context,
                        business_type,
                        inqry_div,
                    )

                    self.assertEqual(
                        result["queryWindow"], collection_context["queryWindow"]
                    )
                    self.assertEqual(result["businessType"], business_type)
                    self.assertEqual(result["inqryDiv"], inqry_div)
                    self.assertEqual(result["pageNo"], 1)
                    self.assertEqual(result["numOfRows"], 500)
                    self.assertEqual(result["collectionRunId"], 101)
                    self.assertEqual(result["collectionOperation"], "BID_NOTICE_LIST")

    def test_dag_wires_exact_business_and_query_arguments(self):
        business_by_group = {
            "collect_construction_bid_notices": "CONSTRUCTION",
            "collect_goods_bid_notices": "GOODS",
            "collect_service_bid_notices": "SERVICE",
        }
        for group_id, business_type in business_by_group.items():
            for query_type, inqry_div in (("registered", "1"), ("changed", "3")):
                task = self.dag.task_dict[
                    grouped_task_id(group_id, f"build_{query_type}_first_page_plan")
                ]
                with self.subTest(group_id=group_id, query_type=query_type):
                    self.assertEqual(task.op_args[1], business_type)
                    self.assertEqual(task.op_args[2], inqry_div)

    def test_first_page_plan_rejects_invalid_query_values(self):
        task_callable = self.task_callable(
            "collect_construction_bid_notices.build_registered_first_page_plan"
        )
        collection_context = {
            "queryWindow": {"collectionMode": "INCREMENTAL"},
            "bidNoticeNumOfRows": 100,
            "collectionRunId": 101,
        }

        for invalid_value in ("", "9", True, None):
            with self.subTest(invalid_value=invalid_value):
                with self.assertRaises((TypeError, ValueError)):
                    task_callable(
                        collection_context,
                        "CONSTRUCTION",
                        invalid_value,
                    )

    def test_business_and_query_pagination_are_independent(self):
        base_plan = {
            "queryWindow": {"collectionMode": "INCREMENTAL"},
            "businessType": "CONSTRUCTION",
            "inqryDiv": "1",
            "pageNo": 1,
            "numOfRows": 100,
            "collectionRunId": 101,
            "collectionOperation": "BID_NOTICE_LIST",
        }
        construction_pages = self.task_callable(
            "collect_construction_bid_notices.build_registered_remaining_page_plans"
        )(base_plan, {"pageNo": 1, "totalCount": 201})
        goods_pages = self.task_callable(
            "collect_goods_bid_notices.build_changed_remaining_page_plans"
        )(
            {**base_plan, "businessType": "GOODS", "inqryDiv": "3"},
            {"pageNo": 1, "totalCount": 0},
        )

        self.assertEqual([plan["pageNo"] for plan in construction_pages], [2, 3])
        self.assertTrue(
            all(plan["businessType"] == "CONSTRUCTION" for plan in construction_pages)
        )
        self.assertTrue(all(plan["inqryDiv"] == "1" for plan in construction_pages))
        self.assertEqual(goods_pages, [])

    def test_bid_notice_collection_log_context_includes_business_and_query(self):
        collect_page = bid_notice_runtime.collect_bid_notice_page
        execute_remote_call = Mock(return_value=self.source_payload())
        collection_plan = {
            "queryWindow": {"collectionMode": "INCREMENTAL"},
            "businessType": "SERVICE",
            "inqryDiv": "3",
            "pageNo": 1,
            "numOfRows": 100,
            "collectionRunId": 101,
            "collectionOperation": "BID_NOTICE_LIST",
        }

        with patch.dict(
            collect_page.__globals__,
            {"execute_remote_call": execute_remote_call},
        ):
            collect_page(collection_plan)

        context = execute_remote_call.call_args.kwargs["context"]
        self.assertEqual(context.business_type, "SERVICE")
        self.assertEqual(context.query_type, "CHANGED_AT")
        self.assertEqual(context.page_no, 1)
        self.assertNotIn("serviceKey", context.to_log_extra())
        self.assertNotIn("payloadJson", context.to_log_extra())

    def test_each_business_uses_its_own_url_and_source_operation(self):
        collect_payload = Mock(return_value=self.source_payload())
        expected = (
            (
                "CONSTRUCTION",
                "NARA_BID_NOTICE_CONSTRUCTION_LIST_URL",
                "GET_BID_PBLANC_LIST_INFO_CNSTWK",
            ),
            (
                "GOODS",
                "NARA_BID_NOTICE_GOODS_LIST_URL",
                "GET_BID_PBLANC_LIST_INFO_THNG",
            ),
            (
                "SERVICE",
                "NARA_BID_NOTICE_SERVICE_LIST_URL",
                "GET_BID_PBLANC_LIST_INFO_SERVC",
            ),
        )

        for business_type, env_name, source_operation in expected:
            collection_plan = {
                "queryWindow": {"collectionMode": "INCREMENTAL"},
                "businessType": business_type,
                "inqryDiv": "1",
                "pageNo": 1,
                "numOfRows": 100,
                "collectionRunId": 101,
                "collectionOperation": "BID_NOTICE_LIST",
            }
            get_env = Mock(return_value=f"https://nara.test/{business_type.lower()}")
            with (
                self.subTest(business_type=business_type),
                patch.object(
                    bid_notice_runtime,
                    "collect_bid_notice_page_source_payload",
                    collect_payload,
                ),
                patch.object(
                    bid_notice_runtime,
                    "execute_remote_call",
                    side_effect=self.execute_action,
                ),
                patch.object(bid_notice_runtime, "get_env", get_env),
                patch.object(
                    bid_notice_runtime,
                    "get_required_env",
                    return_value="service-key",
                ),
            ):
                result = bid_notice_runtime.collect_bid_notice_page(collection_plan)

            self.assertEqual(result, self.source_payload())
            self.assertEqual(get_env.call_args.args[0], env_name)
            source_config = collect_payload.call_args.kwargs["source_config"]
            self.assertEqual(source_config.source_operation, source_operation)
            self.assertEqual(
                collect_payload.call_args.kwargs["nara_base_url"],
                f"https://nara.test/{business_type.lower()}",
            )
            collect_payload.reset_mock()

    def test_backend_payload_log_context_preserves_both_query_types(self):
        for inqry_div, expected_query_type in (("1", "REGISTERED_AT"), ("3", "CHANGED_AT")):
            with self.subTest(inqry_div=inqry_div):
                context = source_payload_log_context(
                    {
                        "collectionRunId": 101,
                        "requestKey": f"request-{inqry_div}",
                        "requestParams": {"inqryDiv": inqry_div, "pageNo": 2},
                    },
                    operation="BID_NOTICE_LIST",
                    remote_system="MATE_BACKEND",
                    business_type="CONSTRUCTION",
                )

                self.assertEqual(context.business_type, "CONSTRUCTION")
                self.assertEqual(context.query_type, expected_query_type)
                self.assertEqual(context.page_no, 2)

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

    @staticmethod
    def page_plan(task_id, page_no=1):
        plan = {"pageNo": page_no}
        if task_id.startswith("collect_"):
            plan["businessType"] = "CONSTRUCTION"
        return plan

    @staticmethod
    def page_runtime_globals(task_id):
        if task_id.startswith("collect_"):
            return bid_notice_runtime.__dict__
        if "license_limit" in task_id:
            return license_limit_runtime.__dict__
        return participation_region_runtime.__dict__

    def test_first_page_syncs_return_only_small_pagination_control_data(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
                "/internal/v1/nara/source-payloads",
                "BID_NOTICE_LIST",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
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
                source_payload = self.source_payload()
                collect_page = Mock(return_value=source_payload)
                post_payload = Mock(return_value={"accepted": True, "duplicate": False})

                with patch.dict(
                    self.page_runtime_globals(task_id),
                    {
                        collect_name: collect_page,
                        "_post_source_payload": post_payload,
                    },
                ):
                    collection_plan = self.page_plan(task_id)
                    result = task_callable(collection_plan)

                self.assertEqual(result, {"pageNo": 1, "totalCount": 201})
                self.assertTrue(
                    {"payloadJson", "requestParams", "requestKey"}.isdisjoint(result)
                )
                collect_page.assert_called_once_with(collection_plan)
                expected_post_kwargs = (
                    {"business_type": "CONSTRUCTION"}
                    if task_id.startswith("collect_")
                    else {}
                )
                post_payload.assert_called_once_with(
                    endpoint_path,
                    source_payload,
                    operation,
                    **expected_post_kwargs,
                )

    def test_official_no_data_payload_is_posted_before_zero_count_is_returned(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
                "collect_bid_notice_page",
            ),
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
                    self.page_runtime_globals(task_id),
                    {
                        collect_name: Mock(return_value=source_payload),
                        "_post_source_payload": post_payload,
                    },
                ):
                    result = task_callable(self.page_plan(task_id))

                self.assertEqual(result, {"pageNo": 1, "totalCount": 0})
                post_payload.assert_called_once()

    def test_all_six_zero_count_queries_are_posted_and_return_small_control_data(self):
        no_data_payload = self.source_payload(total_count=0)
        business_by_group = {
            "collect_construction_bid_notices": "CONSTRUCTION",
            "collect_goods_bid_notices": "GOODS",
            "collect_service_bid_notices": "SERVICE",
        }

        for group_id, business_type in business_by_group.items():
            for query_type, inqry_div in (("registered", "1"), ("changed", "3")):
                task_id = grouped_task_id(group_id, f"sync_{query_type}_first_page")
                task_callable = self.task_callable(task_id)
                post_payload = Mock(return_value={"accepted": True})
                collection_plan = {
                    "businessType": business_type,
                    "inqryDiv": inqry_div,
                    "pageNo": 1,
                }

                with self.subTest(task_id=task_id), patch.dict(
                    self.page_runtime_globals(task_id),
                    {
                        "collect_bid_notice_page": Mock(
                            return_value=no_data_payload
                        ),
                        "_post_source_payload": post_payload,
                    },
                ):
                    result = task_callable(collection_plan)

                self.assertEqual(result, {"pageNo": 1, "totalCount": 0})
                post_payload.assert_called_once_with(
                    "/internal/v1/nara/source-payloads",
                    no_data_payload,
                    "BID_NOTICE_LIST",
                    business_type=business_type,
                )

    def test_collection_failure_never_calls_backend(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
                "collect_bid_notice_page",
            ),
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
                    self.page_runtime_globals(task_id),
                    {
                        collect_name: Mock(side_effect=RuntimeError("nara unavailable")),
                        "_post_source_payload": post_payload,
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "nara unavailable"):
                        task_callable(self.page_plan(task_id))

                post_payload.assert_not_called()

    def test_non_object_payload_json_never_calls_backend(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
                "collect_bid_notice_page",
            ),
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
                        self.page_runtime_globals(task_id),
                        {
                            collect_name: Mock(return_value=payload),
                            "_post_source_payload": post_payload,
                        },
                    ):
                        with self.assertRaises(AirflowFailException):
                            task_callable(self.page_plan(task_id))

                    post_payload.assert_not_called()

    def test_invalid_payload_envelope_is_preserved_before_task_fails(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
                "/internal/v1/nara/source-payloads",
                "BID_NOTICE_LIST",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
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
                    self.page_runtime_globals(task_id),
                    {
                        collect_name: Mock(return_value=source_payload),
                        "_post_source_payload": post_payload,
                    },
                ):
                    with self.assertRaises(AirflowFailException):
                        task_callable(self.page_plan(task_id))

                expected_post_kwargs = (
                    {"business_type": "CONSTRUCTION"}
                    if task_id.startswith("collect_")
                    else {}
                )
                post_payload.assert_called_once_with(
                    endpoint_path,
                    source_payload,
                    operation,
                    **expected_post_kwargs,
                )

    def test_backend_failure_prevents_control_result_for_both_operations(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
                "collect_bid_notice_page",
            ),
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
                    self.page_runtime_globals(task_id),
                    {
                        collect_name: Mock(return_value=self.source_payload()),
                        "_post_source_payload": Mock(
                            side_effect=RuntimeError("backend unavailable")
                        ),
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "backend unavailable"):
                        task_callable(self.page_plan(task_id))

    def test_invalid_total_count_fails_after_backend_preserves_source_payload(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
                "collect_bid_notice_page",
            ),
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
                        self.page_runtime_globals(task_id),
                        {
                            collect_name: Mock(return_value=source_payload),
                            "_post_source_payload": post_payload,
                        },
                    ):
                        with self.assertRaises(AirflowFailException):
                            task_callable(self.page_plan(task_id))

                    post_payload.assert_called_once()

    def test_backend_acceptance_is_confirmed_before_total_count_validation(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
                "collect_bid_notice_page",
            ),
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
                    self.page_runtime_globals(task_id),
                    {
                        collect_name: Mock(return_value=self.source_payload(None)),
                        "_post_source_payload": Mock(side_effect=backend_error),
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "backend unavailable"):
                        task_callable(self.page_plan(task_id))

    def test_backend_failure_retries_collection_with_the_same_request_key(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_first_page",
                "collect_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_first_page",
                "collect_bid_notice_page",
            ),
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
                    self.page_runtime_globals(task_id),
                    {
                        collect_name: collect_page,
                        "_post_source_payload": post_payload,
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "response lost"):
                        task_callable(self.page_plan(task_id))
                    result = task_callable(self.page_plan(task_id))

                self.assertEqual(result, {"pageNo": 1, "totalCount": 201})
                self.assertEqual(collect_page.call_count, 2)
                self.assertEqual(post_payload.call_count, 2)
                self.assertEqual(
                    [call.args[1]["requestKey"] for call in post_payload.call_args_list],
                    ["same-window-page-key", "same-window-page-key"],
                )

    def test_remaining_page_syncs_return_none_and_disable_xcom_push(self):
        cases = (
            (
                "collect_construction_bid_notices.sync_registered_remaining_page",
                "sync_bid_notice_page",
            ),
            (
                "collect_construction_bid_notices.sync_changed_remaining_page",
                "sync_bid_notice_page",
            ),
            ("sync_remaining_license_limit_page", "sync_license_limit_window_page"),
            (
                "sync_remaining_participation_region_page",
                "sync_participation_region_window_page",
            ),
        )
        for task_id, sync_name in cases:
            with self.subTest(task_id=task_id):
                task = self.dag.task_dict[task_id]
                collection_plan = self.page_plan(task_id, page_no=2)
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
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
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
        collect_page = (
            participation_region_runtime.collect_participation_region_window_page
        )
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
            participation_region_runtime.__dict__,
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

        with patch.dict(
            bid_notice_runtime.__dict__,
            {"complete_collection_operation": complete_operation},
        ):
            result = task_callable({"collectionRunId": 101})

        self.assertEqual(result, {"operation": "BID_NOTICE_LIST"})
        complete_operation.assert_called_once()


if __name__ == "__main__":
    unittest.main()
