import unittest
from unittest.mock import Mock, patch

from mate_pipelines.bid_notice_enrichment.operation_finalization import (
    CollectionBranch,
    MappedTask,
    OperationTasks,
    classify_operation,
    observe_operation,
)


class OperationClassificationTests(unittest.TestCase):
    def setUp(self):
        self.definition = OperationTasks(
            "BID_NOTICE_LIST", ("first", "plans", "pages", "join", "complete"),
            "complete", (MappedTask("pages", "plans"),),
        )
        self.states = {"first": "success", "plans": "success", "pages_0": "success",
                       "pages_1": "success", "join": "success", "complete": "success"}
        self.xcom = {"plans": [{}, {}], "complete": {"operationStatus": "COMPLETED"}}

    def classify(self, states=None, xcom=None):
        return classify_operation(self.definition, self.states if states is None else states,
                                  self.xcom if xcom is None else xcom)

    def test_success_and_single_failed_mapped_instance(self):
        self.assertEqual(self.classify()["status"], "SUCCESS")
        self.states["pages_0"] = "failed"
        self.assertEqual(self.classify()["status"], "FAILED")
        self.assertEqual(self.classify()["taskIds"], ["pages"])

    def test_nonterminal_sibling_prevents_early_failure_notification(self):
        self.states["pages_0"] = "failed"
        for state in ("up_for_retry", "running", "queued", "deferred", "up_for_reschedule", None):
            with self.subTest(state=state):
                self.states["pages_1"] = state
                self.assertEqual(self.classify()["status"], "UNCONFIRMED")

    def test_exact_mapped_indices_and_cardinality_are_required(self):
        for replacement in ("pages_2", "pages_01", "pages_-1", "other_1", "pages_one"):
            with self.subTest(key=replacement):
                states = {key: value for key, value in self.states.items() if key != "pages_1"}
                states[replacement] = "success"
                self.assertEqual(self.classify(states)["status"], "UNCONFIRMED")
        del self.states["pages_1"]
        self.assertEqual(self.classify()["reason"], "MAPPING_CARDINALITY_MISMATCH")

    def test_failed_page_with_missing_sibling_is_not_a_confirmed_final_failure(self):
        del self.states["pages_1"]
        self.states["pages_0"] = "failed"
        self.assertEqual(self.classify()["status"], "UNCONFIRMED")
        self.assertEqual(self.classify()["reason"], "MAPPING_CARDINALITY_MISMATCH")

    def test_missing_whole_required_task_is_distinct_from_missing_map_index(self):
        del self.states["first"]
        self.assertEqual(self.classify()["status"], "UNCONFIRMED")
        self.assertEqual(self.classify()["reason"], "TASK_STATES_INCOMPLETE")

    def test_failed_producer_needs_no_plan_for_unexpanded_upstream_failed_mapping(self):
        self.states = {"first": "success", "plans": "failed", "pages": "upstream_failed",
                       "join": "upstream_failed", "complete": "upstream_failed"}
        result = self.classify(xcom={})
        self.assertEqual(result["status"], "FAILED")
        self.assertEqual(result["taskIds"], ["plans"])

    def test_zero_mapping_requires_successful_empty_plan_and_bare_skip(self):
        self.states.pop("pages_0")
        self.states.pop("pages_1")
        self.states["pages"] = "skipped"
        self.xcom["plans"] = []
        self.assertEqual(self.classify()["status"], "SUCCESS")
        for plans in (None, {}, [{}]):
            with self.subTest(plans=plans):
                self.xcom["plans"] = plans
                self.assertEqual(self.classify()["status"], "UNCONFIRMED")

    def test_missing_required_task_and_unexplained_skip_are_unconfirmed(self):
        for states in ({}, None, {**self.states, "first": "skipped"},
                       {**self.states, "join": "upstream_failed"}):
            with self.subTest(states=states):
                result = classify_operation(self.definition, states, self.xcom)
                self.assertEqual(result["status"], "UNCONFIRMED")

    def test_backend_terminal_result_is_separate_from_task_success(self):
        for terminal, expected in (("COMPLETED", "SUCCESS"), ("PARTIALLY_FAILED", "SUCCESS"),
                                   ("FAILED", "FAILED"), ("ABORTED", "UNCONFIRMED"),
                                   ("SKIPPED", "UNCONFIRMED"), (None, "UNCONFIRMED")):
            with self.subTest(terminal=terminal):
                self.xcom["complete"] = {"operationStatus": terminal}
                self.assertEqual(self.classify()["status"], expected)

    def test_sdk_observation_keeps_current_run_and_map_indices(self):
        ti = Mock(dag_id="synthetic_dag", run_id="synthetic_run")
        ti.get_task_states.return_value = {"synthetic_run": self.states}
        ti.xcom_pull.side_effect = lambda task_ids, **kwargs: self.xcom[task_ids]
        self.assertEqual(observe_operation(ti, self.definition)["status"], "SUCCESS")
        ti.get_task_states.assert_called_once_with(
            dag_id="synthetic_dag", task_ids=list(self.definition.task_ids), run_ids=["synthetic_run"])
        ti.get_task_states.side_effect = RuntimeError("unsafe exception detail")
        result = observe_operation(ti, self.definition)
        self.assertEqual(result["reason"], "STATE_OBSERVATION_FAILED")
        self.assertNotIn("unsafe", str(result))


class BranchedOperationClassificationTests(unittest.TestCase):
    def setUp(self):
        self.definition = OperationTasks(
            "LICENSE_LIMIT", ("choose", "first", "plans", "pages", "skip", "join", "complete"),
            "complete", (MappedTask("pages", "plans"),),
            (CollectionBranch("choose", "first", "skip", ("first", "plans", "pages")),),
        )
        self.predecessor = {"operation": "BID_NOTICE_LIST", "status": "SUCCESS"}
        self.states = {"choose": "success", "first": "skipped", "plans": "skipped",
                       "pages": "skipped", "skip": "success", "join": "success", "complete": "success"}
        self.xcom = {"complete": {"operationStatus": "COMPLETED"}}
        self.evidence = {"choose": {"followed": ["skip", "join", "observer"]}}

    def classify(self):
        return classify_operation(self.definition, self.states, self.xcom,
                                  branch_evidence=self.evidence, predecessor=self.predecessor)

    def test_confirmed_empty_branch_is_success(self):
        self.assertEqual(self.classify()["status"], "SUCCESS")
        self.evidence.pop("choose")
        self.assertEqual(self.classify()["status"], "UNCONFIRMED")

    def test_selected_collection_and_zero_remaining_mapping(self):
        self.xcom.update(plans=[])
        self.evidence["choose"] = {"followed": ["first", "join", "observer"]}
        self.states.update(first="success", plans="success", skip="skipped")
        self.assertEqual(self.classify()["status"], "SUCCESS")

    def test_inactive_mapping_accepts_retained_contiguous_skipped_instances_after_clear(self):
        self.states.pop("pages")
        self.states.update(pages_0="skipped", pages_1="skipped")
        for old_plan in (None, [], [{}], [{}, {}, {}], {"stale": True}):
            with self.subTest(old_plan=old_plan):
                # 생략된 계획 task의 과거 결과는 현재 mapping 개수 증거가 아니다.
                self.xcom["plans"] = old_plan
                self.assertEqual(self.classify()["status"], "SUCCESS")

    def test_inactive_mapping_rejects_mixed_placeholder_gaps_and_non_skipped_instances(self):
        self.states.pop("pages")
        for instances in ({"pages": "skipped", "pages_0": "skipped"},
                          {"pages_1": "skipped"},
                          {"pages_0": "skipped", "pages_2": "skipped"},
                          {"pages_0": "skipped", "pages_1": "removed"},
                          {"pages_0": "skipped", "pages_1": "failed"},
                          {"pages_0": "skipped", "pages_1": "success"},
                          {"pages_0": "skipped", "pages_1": "up_for_retry"},
                          {}):
            with self.subTest(instances=instances):
                result = classify_operation(self.definition, {**self.states, **instances}, self.xcom,
                    branch_evidence=self.evidence, predecessor=self.predecessor)
                self.assertNotEqual(result["status"], "SUCCESS")

    def test_retained_skipped_mapping_requires_current_skip_and_completion_evidence(self):
        self.states.pop("pages")
        self.states.update(pages_0="skipped", pages_1="skipped")
        for task_id, state in (("choose", "up_for_retry"), ("skip", "skipped"),
                               ("first", "success"), ("plans", "success")):
            with self.subTest(task_id=task_id, state=state):
                result = classify_operation(self.definition, {**self.states, task_id: state}, self.xcom,
                    branch_evidence=self.evidence, predecessor=self.predecessor)
                self.assertNotEqual(result["status"], "SUCCESS")
        for evidence in ({}, {"choose": {"followed": ["first"]}}):
            with self.subTest(evidence=evidence):
                self.assertNotEqual(classify_operation(self.definition, self.states, self.xcom,
                    branch_evidence=evidence, predecessor=self.predecessor)["status"], "SUCCESS")
        self.xcom["complete"] = {"operationStatus": "RUNNING"}
        self.assertNotEqual(self.classify()["status"], "SUCCESS")

    def test_branch_evidence_rejects_missing_malformed_and_ambiguous_records(self):
        for evidence in (None, "skip", {}, {"skipped": ["first"]},
                         {"followed": "skip"}, {"followed": []},
                         {"followed": ["join", "observer"]},
                         {"followed": ["first", "skip"]},
                         {"followed": ["skip", None]},
                         {"followed": ["skip", ""]},
                         {"followed": ["skip", "skip"]},
                         {"followed": ["skip"], "skipped": ["skip"]}):
            with self.subTest(evidence=evidence):
                self.evidence["choose"] = evidence
                self.xcom["choose"] = "skip"  # 일반 반환값은 증거 누락을 보완하지 못한다.
                self.assertEqual(self.classify()["status"], "UNCONFIRMED")

    def test_optional_return_value_must_agree_with_actual_branch(self):
        for returned in (None, "skip", ["skip"]):
            with self.subTest(returned=returned):
                self.xcom["choose"] = returned
                self.assertEqual(self.classify()["status"], "SUCCESS")
        for returned in ("first", ["first"], ["skip", "first"], [], {}, 1):
            with self.subTest(returned=returned):
                self.xcom["choose"] = returned
                self.assertEqual(self.classify()["status"], "UNCONFIRMED")

    def test_old_branch_evidence_does_not_override_retry_or_cleared_state(self):
        for state in (None, "queued", "running", "up_for_retry", "skipped", "failed"):
            with self.subTest(state=state):
                self.states["choose"] = state
                self.assertNotEqual(self.classify()["status"], "SUCCESS")

    def test_branch_evidence_must_match_actual_selected_path_states(self):
        self.evidence["choose"] = {"followed": ["first", "join"]}
        self.assertEqual(self.classify()["status"], "UNCONFIRMED")

    def test_observer_reads_branch_evidence_from_exact_current_run_and_index(self):
        ti = Mock(dag_id="synthetic_dag", run_id="current_run")
        ti.get_task_states.return_value = {"current_run": self.states}
        def pull(task_ids, **kwargs):
            self.assertEqual(kwargs["dag_id"], "synthetic_dag")
            self.assertEqual(kwargs["run_id"], "current_run")
            self.assertEqual(kwargs["map_indexes"], -1)
            self.assertFalse(kwargs["include_prior_dates"])
            if kwargs.get("key") == "skipmixin_key":
                return self.evidence.get(task_ids)
            return self.xcom.get(task_ids)
        ti.xcom_pull.side_effect = pull
        self.assertEqual(observe_operation(ti, self.definition,
                         predecessor=self.predecessor)["status"], "SUCCESS")
        ti.xcom_pull.assert_any_call(task_ids="choose", key="skipmixin_key",
            dag_id="synthetic_dag", run_id="current_run", map_indexes=-1,
            include_prior_dates=False)
        ti.get_task_states.return_value = {"previous_run": self.states}
        self.assertEqual(observe_operation(ti, self.definition,
                         predecessor=self.predecessor)["status"], "UNCONFIRMED")

    def test_parent_failure_does_not_claim_backend_propagation(self):
        self.predecessor["status"] = "FAILED"
        self.states = {}
        result = self.classify()
        self.assertEqual(result["status"], "UPSTREAM_FAILED")
        self.assertEqual(result["reason"], "PREDECESSOR_COLLECTION_FAILED")
        self.assertNotIn("backendStatus", result)

    def test_parent_observation_error_is_not_collection_failure(self):
        for predecessor in (None, {}, {"operation": "BID_NOTICE_LIST", "status": "UNCONFIRMED"}):
            self.predecessor = predecessor
            self.assertEqual(self.classify()["status"], "UNCONFIRMED")

    def test_committed_parent_with_lost_response_closes_only_confirmed_unexecuted_child(self):
        self.predecessor["status"] = "FAILED"
        for backend_status in ("COMPLETED", "PARTIALLY_FAILED"):
            with self.subTest(backend_status=backend_status):
                self.assertEqual(classify_operation(self.definition, self.states, self.xcom,
                    branch_evidence=self.evidence, predecessor=self.predecessor,
                    predecessor_backend_status=backend_status)["status"], "SUCCESS")
                blocked = {task_id: "upstream_failed" for task_id in self.definition.task_ids}
                result = classify_operation(self.definition, blocked, {},
                    predecessor=self.predecessor, predecessor_backend_status=backend_status)
                self.assertEqual(result["status"], "FAILED")
                self.assertEqual(result["reason"], "PREDECESSOR_TRANSPORT_PREVENTED_COLLECTION")
                blocked["first"] = "up_for_retry"
                self.assertEqual(classify_operation(self.definition, blocked, {},
                    predecessor=self.predecessor, predecessor_backend_status=backend_status)["status"], "UNCONFIRMED")
                del blocked["first"]
                self.assertEqual(classify_operation(self.definition, blocked, {},
                    predecessor=self.predecessor, predecessor_backend_status=backend_status)["status"], "UNCONFIRMED")


class FailureNotificationBoundaryTests(unittest.TestCase):
    def setUp(self):
        from mate_pipelines.bid_notice_enrichment import collection_run_flow
        self.runtime = collection_run_flow
        self.ti = Mock(dag_id="synthetic_dag", run_id="synthetic_run")
        self.task_states = {}
        self.ti.get_task_states.side_effect = lambda **kwargs: {
            "synthetic_run": {task_id: self.task_states.get(task_id, "success") for task_id in kwargs["task_ids"]}}
        self.values = {
            "create_collection_run": {"collectionRunId": 101},
            "observe_bid_notice_list_operation": {"operation": "BID_NOTICE_LIST", "status": "FAILED"},
        }
        self.ti.xcom_pull.side_effect = lambda task_ids, **kwargs: self.values.get(task_ids)
        self.backend = Mock(return_value={"operationStatus": "FAILED", "runStatus": "RUNNING", "duplicate": False})
        self.patch = patch.multiple(self.runtime,
                                    get_current_context=Mock(return_value={"task_instance": self.ti}),
                                    fail_collection_operation=self.backend,
                                    get_required_env=Mock(return_value="http://backend.test"),
                                    get_optional_env=Mock(return_value="test-token"),
                                    execute_remote_call=lambda **kwargs: kwargs["action"]())
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def test_response_loss_retry_uses_same_identity_and_preserves_terminal_response(self):
        self.backend.side_effect = [
            TimeoutError(),
            {"operationStatus": "COMPLETED", "runStatus": "RUNNING", "duplicate": True},
        ]
        with self.assertRaises(TimeoutError):
            self.runtime.notify_operation_failure("BID_NOTICE_LIST")
        result = self.runtime.notify_operation_failure("BID_NOTICE_LIST")
        self.assertEqual(result["backendOperationStatus"], "COMPLETED")
        self.assertTrue(result["duplicate"])
        first, second = self.backend.call_args_list
        self.assertEqual(first, second)
        self.assertEqual(first.kwargs["collection_run_id"], 101)
        self.assertEqual(first.kwargs["timeout_seconds"], 10)

    def test_run_id_missing_or_observation_unconfirmed_never_calls_backend(self):
        from airflow.sdk.exceptions import AirflowFailException
        for value in (None, {}, {"collectionRunId": True}, {"collectionRunId": 0}):
            self.values["create_collection_run"] = value
            with self.assertRaises(AirflowFailException):
                self.runtime.notify_operation_failure("BID_NOTICE_LIST")
        self.values["observe_bid_notice_list_operation"]["status"] = "UNCONFIRMED"
        with self.assertRaises(AirflowFailException):
            self.runtime.notify_operation_failure("BID_NOTICE_LIST")
        self.backend.assert_not_called()

    def test_success_has_explicit_not_required_and_no_http(self):
        self.values["observe_bid_notice_list_operation"]["status"] = "SUCCESS"
        self.assertEqual(self.runtime.notify_operation_failure("BID_NOTICE_LIST")["notificationStatus"], "NOT_REQUIRED")
        self.backend.assert_not_called()

    def test_child_never_races_unconfirmed_predecessor_notification(self):
        from airflow.sdk.exceptions import AirflowFailException
        self.values["observe_license_limit_operation"] = {"operation": "LICENSE_LIMIT", "status": "FAILED"}
        with self.assertRaises(AirflowFailException):
            self.runtime.notify_operation_failure("LICENSE_LIMIT")
        self.values["notify_bid_notice_list_operation_failure"] = {"notificationStatus": "NOTIFIED"}
        self.values["observe_license_limit_operation"]["status"] = "UPSTREAM_FAILED"
        self.assertEqual(self.runtime.notify_operation_failure("LICENSE_LIMIT")["notificationStatus"], "NOT_REQUIRED")
        self.backend.assert_not_called()

    def test_parent_duplicate_completion_allows_child_failure_but_preserves_parent_failure(self):
        from airflow.sdk.exceptions import AirflowFailException
        self.values["observe_license_limit_operation"] = {"operation": "LICENSE_LIMIT", "status": "FAILED"}
        self.values["notify_bid_notice_list_operation_failure"] = {
            "operation": "BID_NOTICE_LIST", "notificationStatus": "NOTIFIED",
            "backendOperationStatus": "COMPLETED", "collectionRunId": 101, "duplicate": True}
        self.assertEqual(self.runtime.notify_operation_failure("LICENSE_LIMIT")["notificationStatus"], "NOTIFIED")
        self.assertEqual(self.backend.call_args.kwargs["operation"], "LICENSE_LIMIT")
        with self.assertRaises(AirflowFailException):
            self.runtime.assert_operation_result("BID_NOTICE_LIST", "notify_bid_notice_list_operation_failure")

    def test_child_notification_only_retry_reobserves_after_parent_notification_recovers(self):
        from airflow.sdk.exceptions import AirflowFailException
        from mate_pipelines.bid_notice_enrichment.license_limit_flow import license_limit_operation_tasks
        definition = license_limit_operation_tasks()
        self.values["observe_license_limit_operation"] = {"operation": "LICENSE_LIMIT", "status": "UNCONFIRMED"}
        self.values["notify_bid_notice_list_operation_failure"] = {
            "notificationStatus": "NOTIFIED",
            "backendOperationStatus": "COMPLETED",
        }
        self.task_states.update({task_id: "upstream_failed" for task_id in definition.task_ids})
        result = self.runtime.notify_operation_failure("LICENSE_LIMIT", definition)
        self.assertEqual(result["notificationStatus"], "NOTIFIED")
        self.assertEqual(self.values["observe_license_limit_operation"]["status"], "UNCONFIRMED")
        self.backend.reset_mock()
        self.task_states["sync_first_license_limit_page"] = "up_for_retry"
        with self.assertRaises(AirflowFailException):
            self.runtime.notify_operation_failure("LICENSE_LIMIT", definition)
        self.backend.assert_not_called()
        self.task_states["sync_first_license_limit_page"] = "upstream_failed"
        self.values["notify_bid_notice_list_operation_failure"]["backendOperationStatus"] = "FAILED"
        self.values["observe_license_limit_operation"]["status"] = "UPSTREAM_FAILED"
        self.assertEqual(
            self.runtime.notify_operation_failure("LICENSE_LIMIT", definition)["notificationStatus"], "NOT_REQUIRED"
        )
        self.backend.assert_not_called()

    def test_success_xcom_does_not_hide_failed_notification_task(self):
        from airflow.sdk.exceptions import AirflowFailException
        notification = "notify_bid_notice_list_operation_failure"
        self.values["observe_bid_notice_list_operation"]["status"] = "SUCCESS"
        self.values[notification] = {"notificationStatus": "NOT_REQUIRED"}
        self.task_states[notification] = "failed"
        with self.assertRaises(AirflowFailException):
            self.runtime.assert_operation_result("BID_NOTICE_LIST", notification)
        self.task_states[notification] = "success"
        self.runtime.assert_operation_result("BID_NOTICE_LIST", notification)

    def test_stale_observer_and_predecessor_xcom_cannot_authorize_notification(self):
        from airflow.sdk.exceptions import AirflowFailException
        self.task_states["observe_bid_notice_list_operation"] = "failed"
        with self.assertRaises(AirflowFailException):
            self.runtime.notify_operation_failure("BID_NOTICE_LIST")
        self.values["observe_license_limit_operation"] = {"operation": "LICENSE_LIMIT", "status": "FAILED"}
        self.values["notify_bid_notice_list_operation_failure"] = {"notificationStatus": "NOTIFIED"}
        self.task_states["notify_bid_notice_list_operation_failure"] = "failed"
        with self.assertRaises(AirflowFailException):
            self.runtime.notify_operation_failure("LICENSE_LIMIT")
        self.backend.assert_not_called()

    def test_purchase_skip_succeeds_only_with_confirmed_task_state_pair(self):
        from airflow.sdk.exceptions import AirflowFailException
        self.values["observe_purchase_item_operation"] = {"operation": "PURCHASE_ITEM", "status": "SUCCESS"}
        states = {"fail_purchase_item_operation": "skipped", "skip_purchase_item_failure": "success"}
        self.task_states.update(states)
        self.runtime.assert_operation_result(
            "PURCHASE_ITEM", "fail_purchase_item_operation", skip_task_id="skip_purchase_item_failure"
        )
        self.task_states["skip_purchase_item_failure"] = "failed"
        with self.assertRaises(AirflowFailException):
            self.runtime.assert_operation_result(
                "PURCHASE_ITEM", "fail_purchase_item_operation", skip_task_id="skip_purchase_item_failure"
            )


if __name__ == "__main__":
    unittest.main()
