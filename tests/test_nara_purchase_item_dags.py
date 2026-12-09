import os
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

from airflow.dag_processing.dagbag import DagBag
from airflow.sdk.exceptions import AirflowFailException
from airflow.utils.state import TaskInstanceState
from mate_pipelines.bid_notice_enrichment import collection_run_flow
from mate_pipelines.purchase_item import manual_runtime

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DAG_FOLDER = Path(os.environ.get("MATE_PIPELINES_DAG_FOLDER", PROJECT_ROOT / "dags"))
TOKEN = "11111111-2222-3333-4444-555555555555"

MANUAL_TASK_UPSTREAMS = {
    "resolve_request_id": set(),
    "claim_manual_request": {"resolve_request_id"},
    "collect_and_post_direct_pages": {"claim_manual_request"},
    "wait_for_purchase_item_readiness": {
        "claim_manual_request",
        "collect_and_post_direct_pages",
    },
    "complete_manual_request": {
        "claim_manual_request",
        "wait_for_purchase_item_readiness",
    },
    "assert_manual_terminal_status": {"complete_manual_request"},
    "finalize_manual_orchestration_failure": {
        "claim_manual_request",
        "collect_and_post_direct_pages",
        "wait_for_purchase_item_readiness",
        "complete_manual_request",
        "assert_manual_terminal_status",
    },
}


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

    def test_manual_task_graph_is_preserved_exactly(self):
        self.assertEqual(set(self.manual.task_dict), set(MANUAL_TASK_UPSTREAMS))
        for task_id, expected_upstreams in MANUAL_TASK_UPSTREAMS.items():
            with self.subTest(task_id=task_id):
                self.assertEqual(
                    self.manual.task_dict[task_id].upstream_task_ids,
                    expected_upstreams,
                )

    def test_manual_sensor_and_terminal_task_settings_are_preserved(self):
        readiness = self.manual.task_dict["wait_for_purchase_item_readiness"]
        self.assertEqual(task_setting(readiness, "mode"), "reschedule")
        self.assertEqual(task_setting(readiness, "poke_interval"), 60)
        self.assertEqual(task_setting(readiness, "timeout"), 1800)
        self.assertFalse(task_setting(readiness, "soft_fail"))

        for task_id in (
            "assert_manual_terminal_status",
            "finalize_manual_orchestration_failure",
        ):
            with self.subTest(task_id=task_id):
                task = self.manual.task_dict[task_id]
                self.assertEqual(task_setting(task, "retries"), 0)
                self.assertFalse(task_setting(task, "do_xcom_push"))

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
                "build_unresolved_purchase_item_batches",
                "sync_unresolved_purchase_item_target_batch",
            }.issubset(final_readiness.upstream_task_ids)
        )
        complete = self.main.task_dict["complete_purchase_item_operation"]
        self.assertIn(
            "wait_for_purchase_item_final_readiness", complete.upstream_task_ids
        )
        self.assertNotIn("sync_unresolved_purchase_item_target_batch", complete.upstream_task_ids)
        self.assertFalse(
            task_setting(
                self.main.task_dict["sync_unresolved_purchase_item_target_batch"],
                "do_xcom_push",
            )
        )

    def test_raw_source_tasks_do_not_push_xcom_and_only_control_tasks_do(self):
        no_xcom = (
            "collect_goods_purchase_items.sync_remaining_window_page",
            "collect_service_purchase_items.sync_remaining_window_page",
            "sync_unresolved_purchase_item_target_batch",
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
            (self.main, "sync_unresolved_purchase_item_target_batch", 10),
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

    @staticmethod
    def manual_claim(**overrides):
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
        claim.update(overrides)
        return claim

    def test_manual_conf_rejects_missing_non_integer_boolean_and_non_positive_ids(self):
        invalid_confs = (
            None,
            {},
            {"requestId": 7},
            {"requestId": True, "triggerGeneration": 3},
            {"requestId": 7, "triggerGeneration": False},
            {"requestId": 0, "triggerGeneration": 3},
            {"requestId": 7, "triggerGeneration": -1},
            {"requestId": "7", "triggerGeneration": 3},
        )
        for conf in invalid_confs:
            with self.subTest(conf=conf), self.assertRaises(AirflowFailException):
                manual_runtime.resolve_manual_request_conf(conf)

        self.assertEqual(
            manual_runtime.resolve_manual_request_conf(
                {"requestId": 7, "triggerGeneration": 3}
            ),
            {"requestId": 7, "triggerGeneration": 3},
        )

    def test_manual_unclaimed_request_is_a_no_op_through_runtime_boundaries(self):
        claim = {"requestId": 7, "claimed": False, "triggerGeneration": 3}
        sync = Mock()
        readiness = Mock()
        failure = Mock()
        with patch.object(
            manual_runtime,
            "sync_unresolved_purchase_item_target",
            sync,
        ), patch.object(
            manual_runtime,
            "fetch_purchase_item_readiness",
            readiness,
        ), patch.object(
            manual_runtime,
            "fail_purchase_item_manual_request",
            failure,
        ):
            manual_runtime.collect_and_post_direct_pages(claim)
            self.assertTrue(manual_runtime.is_purchase_item_ready(claim))
            self.assertEqual(
                manual_runtime.complete_manual_request(claim),
                {"requestId": 7, "status": "NOT_CLAIMED"},
            )
            manual_runtime.finalize_manual_orchestration_failure(
                required_tasks_succeeded=False,
                claim_context=claim,
                terminal_result=None,
            )

        sync.assert_not_called()
        readiness.assert_not_called()
        failure.assert_not_called()

    def test_manual_claim_rejects_source_operation_mismatch_before_collection(self):
        mismatched = self.manual_claim(sourceOperation="unexpectedOperation")
        with patch.object(
            manual_runtime,
            "claim_purchase_item_manual_request",
            Mock(return_value=mismatched),
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            lambda **kwargs: kwargs["action"](),
        ):
            with self.assertRaises(AirflowFailException):
                manual_runtime.claim_manual_request(
                    {"requestId": 7, "triggerGeneration": 3}
                )

    def test_manual_readiness_distinguishes_wait_ready_and_terminal_failures(self):
        claim = self.manual_claim()
        base = {
            "pendingPayloadCount": 0,
            "failedPayloadCount": 0,
            "readyToComplete": False,
            "targetSummary": {"missingTargetCount": 0},
        }

        def invoke(payload):
            with patch.object(
                manual_runtime,
                "fetch_purchase_item_readiness",
                Mock(return_value=payload),
            ), patch.object(
                manual_runtime,
                "execute_remote_call",
                lambda **kwargs: kwargs["action"](),
            ):
                return manual_runtime.is_purchase_item_ready(claim)

        self.assertFalse(invoke({**base, "pendingPayloadCount": 1}))
        self.assertTrue(invoke({**base, "readyToComplete": True}))
        for payload in (
            {**base, "failedPayloadCount": 1},
            {**base, "targetSummary": {"missingTargetCount": 1}},
            base,
        ):
            with self.subTest(payload=payload), self.assertRaises(
                AirflowFailException
            ):
                invoke(payload)

    def test_manual_terminal_status_accepts_only_noop_or_success_contracts(self):
        for status in ("NOT_CLAIMED", "SUCCEEDED", "NO_DATA"):
            with self.subTest(status=status):
                manual_runtime.assert_manual_terminal_status({"status": status})
        for status in ("FAILED", "PROCESSING", None):
            with self.subTest(status=status), self.assertRaises(
                AirflowFailException
            ):
                manual_runtime.assert_manual_terminal_status({"status": status})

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

    def test_unresolved_batch_drops_resolved_targets_only_on_retry(self):
        callable_ = self.main.task_dict[
            "sync_unresolved_purchase_item_target_batch"
        ].python_callable
        targets = [{"targetId": 1}, {"targetId": 2}]
        context = {"collectionRunId": 101}
        for try_number, expected in ((1, [1, 2]), (2, [2])):
            run_batch = Mock()
            fetch = Mock(return_value=[{"targetId": 2}])
            task_instance = Mock(try_number=try_number)
            with self.subTest(try_number=try_number), patch.dict(
                callable_.__globals__,
                {
                    "get_current_context": Mock(return_value={"task_instance": task_instance}),
                    "_fetch_unresolved_targets": fetch,
                    "run_unresolved_purchase_item_batch": run_batch,
                },
            ):
                callable_(targets, context)
            self.assertEqual(
                [target["targetId"] for target in run_batch.call_args.args[0]], expected
            )
            self.assertEqual(fetch.call_count, 0 if try_number == 1 else 1)

    def test_automatic_finalizer_routes_failed_terminal_tasks_to_failure(self):
        callable_ = self.main.task_dict[
            "choose_purchase_item_finalization_path"
        ].python_callable
        for status in ("FAILED", "UPSTREAM_FAILED", "UNCONFIRMED", "SUCCESS"):
            task_instance = Mock(dag_id=self.main.dag_id, run_id="run-1")
            task_instance.xcom_pull.return_value = {"operation": "PURCHASE_ITEM", "status": status}
            with self.subTest(status=status), patch.dict(
                callable_.__globals__,
                {"get_current_context": Mock(return_value={"task_instance": task_instance})},
            ):
                self.assertEqual(
                    callable_(), "skip_purchase_item_failure" if status == "SUCCESS" else "fail_purchase_item_operation"
                )

    def test_failure_task_records_nonterminal_operation_and_never_masks_failed_status(self):
        callable_ = self.main.task_dict["fail_purchase_item_operation"].python_callable
        task_instance = Mock(dag_id=self.main.dag_id, run_id="run-1")
        task_instance.get_task_states.side_effect = lambda **kwargs: {
            "run-1": {task_id: "success" for task_id in kwargs["task_ids"]}}
        values = {"create_collection_run": {"collectionRunId": 101},
                  "observe_purchase_item_operation": {"operation": "PURCHASE_ITEM", "status": "FAILED"},
                  "notify_bid_notice_list_operation_failure": {"notificationStatus": "NOT_REQUIRED"}}
        task_instance.xcom_pull.side_effect = lambda task_ids: values.get(task_ids)
        backend_fail = Mock(return_value={"operationStatus": "COMPLETED", "runStatus": "RUNNING", "duplicate": True})
        with patch.dict(
            collection_run_flow.__dict__,
            {
                "get_current_context": Mock(return_value={"task_instance": task_instance}),
                "fail_collection_operation": backend_fail,
                "execute_remote_call": lambda **kwargs: kwargs["action"](),
            },
        ):
            self.assertEqual(callable_()["backendOperationStatus"], "COMPLETED")
        backend_fail.assert_called_once()
        # 통지 성공과 별도로 실제 수집 실패는 마지막 task에서 유지된다.
        assertion = self.main.task_dict["assert_purchase_item_operation_result"].python_callable
        with patch.dict(
            collection_run_flow.__dict__,
            {
                "get_current_context": Mock(return_value={"task_instance": task_instance}),
                "fail_collection_operation": backend_fail,
            },
        ):
            with self.assertRaises(AirflowFailException):
                assertion()

    def test_manual_claim_token_flows_to_collection_and_complete(self):
        claim_callable = self.manual.task_dict["claim_manual_request"].python_callable
        collect_callable = self.manual.task_dict[
            "collect_and_post_direct_pages"
        ].python_callable
        complete_callable = self.manual.task_dict[
            "complete_manual_request"
        ].python_callable
        claim = self.manual_claim()
        with patch.object(
            manual_runtime,
            "claim_purchase_item_manual_request",
            Mock(return_value=claim),
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            lambda **kwargs: kwargs["action"](),
        ):
            claimed = claim_callable({"requestId": 7, "triggerGeneration": 3})
        self.assertEqual(claimed["processingToken"], TOKEN)

        sync = Mock()
        with patch.object(
            manual_runtime,
            "sync_unresolved_purchase_item_target",
            sync,
        ):
            collect_callable(claimed)
        self.assertEqual(sync.call_args.kwargs["manual_processing_token"], TOKEN)

        backend_complete = Mock(
            return_value={"status": "SUCCEEDED", "operationStatus": "COMPLETED"}
        )
        with patch.object(
            manual_runtime,
            "complete_purchase_item_manual_request",
            backend_complete,
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            lambda **kwargs: kwargs["action"](),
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
                "get_current_context": Mock(
                    return_value={"task_instance": task_instance}
                )
            },
        ), patch.object(
            manual_runtime,
            "fail_purchase_item_manual_request",
            backend_fail,
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            lambda **kwargs: kwargs["action"](),
        ):
            callable_()
        self.assertEqual(
            backend_fail.call_args.kwargs["manual_processing_token"], TOKEN
        )

        unexpected = RuntimeError("backend unavailable")
        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(
                    return_value={"task_instance": task_instance}
                )
            },
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            Mock(side_effect=unexpected),
        ), patch.object(
            manual_runtime,
            "is_purchase_item_manual_ownership_conflict",
            Mock(return_value=False),
        ):
            with self.assertRaises(RuntimeError) as raised:
                callable_()
        self.assertIs(raised.exception, unexpected)

        with patch.dict(
            callable_.__globals__,
            {
                "get_current_context": Mock(
                    return_value={"task_instance": task_instance}
                )
            },
        ), patch.object(
            manual_runtime,
            "execute_remote_call",
            Mock(side_effect=unexpected),
        ), patch.object(
            manual_runtime,
            "is_purchase_item_manual_ownership_conflict",
            Mock(return_value=True),
        ), patch.object(
            manual_runtime,
            "log_pipeline_event",
        ) as ownership_log:
            callable_()
        ownership_log.assert_called_once()

    def test_manual_flow_finalizer_passes_exact_task_state_authority_to_runtime(self):
        callable_ = self.manual.task_dict[
            "finalize_manual_orchestration_failure"
        ].python_callable
        terminal_ids = {
            "wait_for_purchase_item_readiness",
            "complete_manual_request",
            "assert_manual_terminal_status",
        }
        for states, expected_succeeded in (
            (
                {task_id: TaskInstanceState.SUCCESS for task_id in terminal_ids},
                True,
            ),
            (
                {
                    "wait_for_purchase_item_readiness": TaskInstanceState.SUCCESS,
                    "complete_manual_request": TaskInstanceState.SUCCESS,
                },
                False,
            ),
            (
                {
                    **{
                        task_id: TaskInstanceState.SUCCESS
                        for task_id in terminal_ids
                    },
                    "assert_manual_terminal_status": TaskInstanceState.FAILED,
                },
                False,
            ),
        ):
            task_instance = Mock(dag_id=self.manual.dag_id, run_id="run-1")
            task_instance.get_task_states.return_value = {"run-1": states}
            task_instance.xcom_pull.side_effect = lambda task_ids: (
                self.manual_claim()
                if task_ids == "claim_manual_request"
                else None
            )
            runtime_finalizer = Mock()
            with self.subTest(states=states), patch.dict(
                callable_.__globals__,
                {
                    "get_current_context": Mock(
                        return_value={"task_instance": task_instance}
                    ),
                    "finalize_manual_orchestration_failure": runtime_finalizer,
                },
            ):
                callable_()
            self.assertEqual(
                runtime_finalizer.call_args.kwargs["required_tasks_succeeded"],
                expected_succeeded,
            )


if __name__ == "__main__":
    unittest.main()
