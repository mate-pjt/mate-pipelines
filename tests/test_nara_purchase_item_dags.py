import os
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState


PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))
TOKEN = "11111111-2222-3333-4444-555555555555"


def load_dag(filename, dag_id):
    bag = DagBag(dag_folder=str(DAG_FOLDER / filename), include_examples=False)
    return bag, bag.get_dag(dag_id)


def task_setting(task, name):
    value = getattr(task, name, None)
    if value is not None:
        return value
    return getattr(task, "partial_kwargs", {}).get(name)


class PurchaseItemDagShapeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.main_bag, cls.main = load_dag(
            "nara_bid_notice_enrichment_sync.py", "nara_bid_notice_enrichment_sync"
        )
        cls.manual_bag, cls.manual = load_dag(
            "nara_bid_notice_purchase_item_manual.py",
            "nara_bid_notice_purchase_item_manual",
        )

    def test_dags_import_and_manual_is_trigger_only(self):
        self.assertEqual(self.main_bag.import_errors, {})
        self.assertEqual(self.manual_bag.import_errors, {})
        self.assertIsNone(self.manual.schedule)
        self.assertFalse(self.manual.catchup)
        self.assertEqual(self.manual.max_active_runs, 4)

    def test_purchase_item_branch_starts_after_bid_notice_complete_and_not_other_enrichments(self):
        tasks = self.main.task_dict
        self.assertIn(
            "create_purchase_item_target_snapshot",
            tasks["complete_bid_notice_list_operation"].downstream_task_ids,
        )
        self.assertTrue(
            tasks["create_purchase_item_target_snapshot"].upstream_task_ids.isdisjoint(
                {
                    "complete_license_limit_operation",
                    "complete_participation_region_operation",
                }
            )
        )

    def test_window_joins_allow_zero_remaining_pages_without_bypassing_failures(self):
        for business in ("goods", "service"):
            group = f"collect_{business}_purchase_items"
            join = self.main.task_dict[f"{group}.window_delivered"]
            self.assertEqual(join.trigger_rule.value, "none_failed_min_one_success")
            self.assertEqual(
                join.upstream_task_ids,
                {
                    f"{group}.skip_window",
                    f"{group}.sync_first_window_page",
                    f"{group}.sync_remaining_window_page",
                },
            )
        self.assertEqual(
            self.main.task_dict["join_purchase_item_windows"].trigger_rule.value,
            "all_success",
        )

    def test_zero_length_direct_mapping_can_continue_but_mapped_failure_cannot(self):
        final_readiness = self.main.task_dict[
            "wait_for_purchase_item_final_readiness"
        ]
        self.assertEqual(
            final_readiness.trigger_rule.value, "none_failed_min_one_success"
        )
        self.assertTrue(
            {
                "fetch_unresolved_purchase_item_targets",
                "sync_unresolved_purchase_item_target",
            }.issubset(final_readiness.upstream_task_ids)
        )
        complete = self.main.task_dict["complete_purchase_item_operation"]
        self.assertIn(
            "wait_for_purchase_item_final_readiness", complete.upstream_task_ids
        )
        self.assertNotIn("sync_unresolved_purchase_item_target", complete.upstream_task_ids)
        self.assertFalse(
            task_setting(
                self.main.task_dict["sync_unresolved_purchase_item_target"],
                "do_xcom_push",
            )
        )

    def test_raw_source_tasks_do_not_push_xcom_and_only_control_tasks_do(self):
        no_xcom = (
            "collect_goods_purchase_items.sync_remaining_window_page",
            "collect_service_purchase_items.sync_remaining_window_page",
            "sync_unresolved_purchase_item_target",
        )
        for task_id in no_xcom:
            with self.subTest(task_id=task_id):
                self.assertFalse(task_setting(self.main.task_dict[task_id], "do_xcom_push"))
        self.assertFalse(
            task_setting(
                self.manual.task_dict["collect_and_post_direct_pages"],
                "do_xcom_push",
            )
        )

    def test_nara_tasks_use_shared_pool_priorities_retries_and_timeout(self):
        cases = (
            (self.main, "collect_goods_purchase_items.sync_first_window_page", 50),
            (self.main, "collect_service_purchase_items.sync_remaining_window_page", 50),
            (self.main, "sync_unresolved_purchase_item_target", 10),
            (self.manual, "collect_and_post_direct_pages", 100),
        )
        for dag, task_id, priority in cases:
            with self.subTest(dag=dag.dag_id, task=task_id):
                task = dag.task_dict[task_id]
                self.assertEqual(task_setting(task, "pool"), "nara_api")
                self.assertEqual(task_setting(task, "priority_weight"), priority)
                self.assertEqual(task_setting(task, "retries"), 2)
                self.assertTrue(task_setting(task, "retry_exponential_backoff"))
                self.assertEqual(task_setting(task, "execution_timeout").total_seconds(), 1800)

    def test_finalizers_observe_terminal_authority_and_are_all_done(self):
        automatic = self.main.task_dict["choose_purchase_item_finalization_path"]
        manual = self.manual.task_dict["finalize_manual_orchestration_failure"]
        self.assertEqual(automatic.trigger_rule.value, "all_done")
        self.assertEqual(manual.trigger_rule.value, "all_done")
        self.assertEqual(
            automatic.downstream_task_ids,
            {"fail_purchase_item_operation", "skip_purchase_item_failure"},
        )
        self.assertIn("assert_manual_terminal_status", manual.upstream_task_ids)


class PurchaseItemDagCallableTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.main = load_dag(
            "nara_bid_notice_enrichment_sync.py", "nara_bid_notice_enrichment_sync"
        )[1]
        cls.manual = load_dag(
            "nara_bid_notice_purchase_item_manual.py",
            "nara_bid_notice_purchase_item_manual",
        )[1]

    def test_window_and_final_readiness_apply_distinct_contracts(self):
        window = self.main.task_dict[
            "wait_for_purchase_item_window_processing"
        ].python_callable
        final = self.main.task_dict[
            "wait_for_purchase_item_final_readiness"
        ].python_callable
        base = {
            "pendingPayloadCount": 0,
            "failedPayloadCount": 0,
            "readyToComplete": False,
            "targetSummary": {
                "selectedTargetCount": 2,
                "sourcePayloadReceivedTargetCount": 1,
                "externalCallFailedTargetCount": 0,
                "skippedTargetCount": 0,
                "missingTargetCount": 1,
            },
        }

        def invoke(callable_, payload):
            with patch.dict(
                callable_.__globals__,
                {
                    "fetch_purchase_item_readiness": Mock(return_value=payload),
                    "execute_remote_call": lambda **kwargs: kwargs["action"](),
                },
            ):
                return callable_(
                    {"collectionRunId": 101}, {"selectedTargetCount": 2}
                )

        self.assertTrue(invoke(window, base).is_done)
        with self.assertRaises(AirflowFailException):
            invoke(final, base)
        self.assertFalse(
            invoke(window, {**base, "pendingPayloadCount": 1}).is_done
        )
        for callable_ in (window, final):
            with self.subTest(callable=callable_.__name__):
                with self.assertRaises(AirflowFailException):
                    invoke(callable_, {**base, "failedPayloadCount": 1})

    def test_automatic_finalizer_routes_failed_terminal_tasks_to_failure(self):
        callable_ = self.main.task_dict[
            "choose_purchase_item_finalization_path"
        ].python_callable
        terminal_ids = {
            "wait_for_purchase_item_final_readiness",
            "complete_purchase_item_operation",
            "assert_purchase_item_terminal_status",
        }
        for failed_id in terminal_ids:
            states = {task_id: TaskInstanceState.SUCCESS for task_id in terminal_ids}
            states[failed_id] = TaskInstanceState.FAILED
            task_instance = Mock(dag_id=self.main.dag_id, run_id="run-1")
            task_instance.get_task_states.return_value = {"run-1": states}
            with self.subTest(failed_id=failed_id), patch.dict(
                callable_.__globals__,
                {"get_current_context": Mock(return_value={"task_instance": task_instance})},
            ):
                self.assertEqual(callable_(), "fail_purchase_item_operation")

        task_instance = Mock(dag_id=self.main.dag_id, run_id="run-1")
        task_instance.get_task_states.return_value = {
            "run-1": {task_id: TaskInstanceState.SUCCESS for task_id in terminal_ids}
        }
        with patch.dict(
            callable_.__globals__,
            {"get_current_context": Mock(return_value={"task_instance": task_instance})},
        ):
            self.assertEqual(callable_(), "skip_purchase_item_failure")

    def test_failure_task_records_nonterminal_operation_and_never_masks_failed_status(self):
        callable_ = self.main.task_dict["fail_purchase_item_operation"].python_callable
        task_instance = Mock()
        task_instance.xcom_pull.side_effect = lambda task_ids: (
            {"collectionRunId": 101}
            if task_ids == "create_collection_run"
            else None
        )
        backend_fail = Mock(return_value={"operationStatus": "FAILED"})
        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(return_value={"task_instance": task_instance}),
                "fail_collection_operation": backend_fail,
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
            },
        ):
            with self.assertRaises(AirflowFailException):
                callable_()
        backend_fail.assert_called_once()

        backend_fail.reset_mock()
        task_instance.xcom_pull.side_effect = lambda task_ids: (
            {"collectionRunId": 101}
            if task_ids == "create_collection_run"
            else {"operationStatus": "FAILED"}
        )
        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(return_value={"task_instance": task_instance}),
                "fail_collection_operation": backend_fail,
            },
        ):
            with self.assertRaises(AirflowFailException):
                callable_()
        backend_fail.assert_not_called()

    def test_manual_claim_token_flows_to_collection_and_complete(self):
        claim_callable = self.manual.task_dict["claim_manual_request"].python_callable
        collect_callable = self.manual.task_dict[
            "collect_and_post_direct_pages"
        ].python_callable
        complete_callable = self.manual.task_dict["complete_manual_request"].python_callable
        claim = {
            "requestId": 7,
            "claimed": True,
            "collectionRunId": 101,
            "collectionMode": "MANUAL_REPAIR",
            "collectionTargetId": 9,
            "bidNoticeId": 55,
            "bidNtceNo": "20260807001",
            "bidNtceOrd": "00",
            "businessType": "GOODS",
            "sourceOperation": "getBidPblancListInfoThngPurchsObjPrdct",
            "directRequestKey": "backend-seed",
            "processingToken": TOKEN,
            "triggerGeneration": 3,
        }
        with patch.dict(
            claim_callable.__globals__,
            {
                "claim_purchase_item_manual_request": Mock(return_value=claim),
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
            },
        ):
            claimed = claim_callable({"requestId": 7, "triggerGeneration": 3})
        self.assertEqual(claimed["processingToken"], TOKEN)

        sync = Mock()
        with patch.dict(
            collect_callable.__globals__,
            {"sync_unresolved_purchase_item_target": sync},
        ):
            collect_callable(claimed)
        self.assertEqual(sync.call_args.kwargs["manual_processing_token"], TOKEN)

        backend_complete = Mock(
            return_value={"status": "SUCCEEDED", "operationStatus": "COMPLETED"}
        )
        with patch.dict(
            complete_callable.__globals__,
            {
                "complete_purchase_item_manual_request": backend_complete,
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
            },
        ):
            complete_callable(claimed)
        self.assertEqual(
            backend_complete.call_args.kwargs["manual_processing_token"], TOKEN
        )

    def test_manual_failure_finalizer_preserves_token_and_tolerates_only_ownership_conflict(self):
        callable_ = self.manual.task_dict[
            "finalize_manual_orchestration_failure"
        ].python_callable
        claim = {
            "requestId": 7,
            "claimed": True,
            "collectionRunId": 101,
            "collectionTargetId": 9,
            "businessType": "GOODS",
            "directRequestKey": "backend-seed",
            "processingToken": TOKEN,
        }
        task_instance = Mock(dag_id=self.manual.dag_id, run_id="run-1")
        task_instance.get_task_states.return_value = {
            "run-1": {
                "wait_for_purchase_item_readiness": TaskInstanceState.FAILED,
                "complete_manual_request": TaskInstanceState.UPSTREAM_FAILED,
                "assert_manual_terminal_status": TaskInstanceState.UPSTREAM_FAILED,
            }
        }
        task_instance.xcom_pull.side_effect = lambda task_ids: (
            claim if task_ids == "claim_manual_request" else None
        )
        backend_fail = Mock(return_value={"status": "FAILED"})
        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(return_value={"task_instance": task_instance}),
                "fail_purchase_item_manual_request": backend_fail,
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
            },
        ):
            callable_()
        self.assertEqual(
            backend_fail.call_args.kwargs["manual_processing_token"], TOKEN
        )

        unexpected = RuntimeError("backend unavailable")
        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(return_value={"task_instance": task_instance}),
                "execute_remote_call": Mock(side_effect=unexpected),
                "is_purchase_item_manual_ownership_conflict": Mock(return_value=False),
            },
        ):
            with self.assertRaises(RuntimeError) as raised:
                callable_()
        self.assertIs(raised.exception, unexpected)


if __name__ == "__main__":
    unittest.main()
