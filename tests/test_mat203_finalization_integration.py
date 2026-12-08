"""Airflow 3.2.1 ORM/API/SDK 경계 검증. 외부 Backend E2E나 scheduler 배포 검증은 아니다."""

import json
import unittest
from copy import copy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

import pendulum
import requests
from airflow import settings
from airflow.api_fastapi.execution_api.routes.task_instances import get_task_instance_states
from airflow.dag_processing.dagbag import DagBag
from airflow.models.dag import DagModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.taskinstance import TaskInstance, clear_task_instances
from airflow.models.taskmap import TaskMap
from airflow.models.xcom import XComModel
from airflow.sdk.exceptions import AirflowFailException, DownstreamTasksSkipped
from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.deps.trigger_rule_dep import TriggerRuleDep
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunTriggeredByType, DagRunType
from mate_pipelines import task_execution
from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.bid_notice_enrichment import collection_run_flow
from mate_pipelines.bid_notice_enrichment.operation_finalization import (
    MappedTask,
    OperationTasks,
    classify_operation,
)
from sqlalchemy import select


class AirflowFinalizationMetadataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).resolve().parents[1] / "dags/nara_bid_notice_enrichment_sync.py"
        bag = DagBag(dag_folder=str(path), include_examples=False)
        if bag.import_errors:
            raise AssertionError(bag.import_errors)
        cls.runtime_dag = bag.dags["nara_bid_notice_enrichment_sync"]
        cls.dag = DagSerialization.deserialize_dag(DagSerialization.serialize_dag(cls.runtime_dag))

    def setUp(self):
        self.session = settings.Session()
        self.addCleanup(self.session.close)
        self.addCleanup(self.session.rollback)
        bundle = "mat203-synthetic"
        if not self.session.get(DagBundleModel, bundle):
            self.session.add(DagBundleModel(name=bundle))
        self.session.flush()
        model = self.session.get(DagModel, self.dag.dag_id)
        if model is None:
            self.session.add(DagModel(dag_id=self.dag.dag_id, bundle_name=bundle, fileloc="synthetic.py"))
        self.session.flush()
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(self.runtime_dag)),
            bundle_name=bundle, session=self.session,
        )
        self.session.flush()
        now = pendulum.datetime(2026, 9, 8, tz="UTC")
        self.run = self.dag.create_dagrun(
            run_id=f"manual__mat203_{uuid4().hex}", logical_date=now,
            run_after=now, data_interval=(now, now), run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.TEST, state=DagRunState.RUNNING, session=self.session,
        )
        self.run.dag = self.dag
        self.session.flush()

    def instances(self):
        return list(self.session.scalars(select(TaskInstance).where(TaskInstance.dag_id == self.dag.dag_id,
                                                                   TaskInstance.run_id == self.run.run_id)))

    def ti(self, task_id, map_index=-1):
        return next(ti for ti in self.instances() if ti.task_id == task_id and ti.map_index == map_index)

    def states(self, task_ids):
        response = get_task_instance_states(
            dag_id=self.dag.dag_id, task_ids=task_ids, run_ids=[self.run.run_id],
            session=self.session, dag_bag=None, map_index=None, task_group_id=None, logical_dates=None,
        )
        # SDK 메서드와 실제 API 함수를 연결하지만 supervisor 전송은 stub이다.
        with patch.dict(RuntimeTaskInstance.get_task_states.__globals__,
                        {"SUPERVISOR_COMMS": Mock(send=Mock(return_value=response))}):
            result = RuntimeTaskInstance.get_task_states(dag_id=self.dag.dag_id, task_ids=task_ids,
                                                        run_ids=[self.run.run_id])
        return result[self.run.run_id]

    def expand(self, length):
        producer = "build_remaining_license_limit_page_plans"
        mapped = "sync_remaining_license_limit_page"
        self.ti(producer).state = "success"
        self.session.add(TaskMap(dag_id=self.dag.dag_id, task_id=producer, run_id=self.run.run_id,
                                 map_index=-1, length=length, keys=None))
        self.session.flush()
        TaskMap.expand_mapped_task(self.dag.task_dict[mapped], self.run.run_id, session=self.session)
        return producer, mapped

    def runtime_ti(self, values):
        return SimpleNamespace(
            dag_id=self.dag.dag_id, run_id=self.run.run_id, try_number=1,
            get_task_states=lambda **kwargs: {self.run.run_id: self.states(kwargs["task_ids"])},
            xcom_pull=lambda task_ids, key="return_value", **kwargs: values.get(
                task_ids if key == "return_value" else (task_ids, key)),
        )

    def operation_definitions(self):
        from mate_pipelines.bid_notice_enrichment.bid_notice_flow import bid_notice_operation_tasks
        from mate_pipelines.bid_notice_enrichment.license_limit_flow import license_limit_operation_tasks
        from mate_pipelines.bid_notice_enrichment.participation_region_flow import participation_region_operation_tasks
        from mate_pipelines.bid_notice_enrichment.purchase_item_flow import purchase_item_operation_tasks
        return [factory() for factory in (bid_notice_operation_tasks, license_limit_operation_tasks,
                                          participation_region_operation_tasks, purchase_item_operation_tasks)]

    def seed_confirmed_collection(self, *, empty_branches):
        # TI states are a controlled fixture, not scheduler execution evidence.
        for item in self.instances():
            item.state = "success"
        values = {"create_collection_run": {"collectionRunId": 101}}
        for definition in self.operation_definitions():
            values[definition.complete_task_id] = {"operationStatus": "COMPLETED"}
            for mapped in definition.mapped:
                values[mapped.producer_id] = []
                self.ti(mapped.task_id).state = "skipped"
            for branch in definition.branches:
                values[(branch.chooser_id, "skipmixin_key")] = {
                    "followed": [branch.skip_id if empty_branches else branch.collect_id]}
                if empty_branches:
                    for task_id in branch.collection_task_ids:
                        self.ti(task_id).state = "skipped"
                    for mapped in definition.mapped:
                        if mapped.producer_id in branch.collection_task_ids:
                            values.pop(mapped.producer_id, None)
                else:
                    self.ti(branch.skip_id).state = "skipped"
            values[f"observe_{definition.operation.lower()}_operation"] = {
                "operation": definition.operation, "status": "SUCCESS"}
        values["notify_bid_notice_list_operation_failure"] = {"notificationStatus": "NOT_REQUIRED"}
        self.session.flush()
        return values

    def test_all_actual_operation_definitions_accept_empty_and_selected_zero_mapping(self):
        for empty in (True, False):
            values = self.seed_confirmed_collection(empty_branches=empty)
            for definition in self.operation_definitions():
                name = definition.operation.lower()
                notification = (
                    "fail_purchase_item_operation" if name == "purchase_item" else f"notify_{name}_operation_failure"
                )
                context = {"task_instance": self.runtime_ti(values), "task": self.runtime_dag.task_dict[notification]}
                with self.subTest(operation=definition.operation, empty=empty), \
                        patch.object(collection_run_flow, "get_current_context", return_value=context), \
                        patch("mate_pipelines.backend.client.requests.post") as post:
                    observed = self.runtime_dag.task_dict[f"observe_{name}_operation"].python_callable()
                    self.assertEqual(observed["status"], "SUCCESS", observed)
                    values[f"observe_{name}_operation"] = observed
                    values[notification] = self.runtime_dag.task_dict[notification].python_callable()
                    self.runtime_dag.task_dict[f"assert_{name}_operation_result"].python_callable()
                    post.assert_not_called()
            self.run.update_state(session=self.session, execute_callbacks=False)
            self.assertEqual(self.run.state, "success")

    def test_actual_operation_failures_notify_once_and_keep_failed_leaf_with_siblings_independent(self):
        for definition in self.operation_definitions():
            candidates = [
                task_id
                for task_id in definition.task_ids
                if "sync_first" in task_id or "readiness" in task_id or task_id == definition.complete_task_id
            ]
            for failed_id in candidates:
                values = self.seed_confirmed_collection(empty_branches=False)
                # Model realistic downstream failure propagation, preserving inactive branch skips.
                downstream = self.runtime_dag.task_dict[failed_id].get_flat_relative_ids(upstream=False)
                for task_id in set(definition.task_ids) & downstream:
                    if self.ti(task_id).state != "skipped":
                        self.ti(task_id).state = "upstream_failed"
                        values.pop(task_id, None)
                self.ti(failed_id).state = "failed"
                self.session.flush()
                name = definition.operation.lower()
                notification = (
                    "fail_purchase_item_operation" if name == "purchase_item" else f"notify_{name}_operation_failure"
                )
                context = {"task_instance": self.runtime_ti(values), "task": self.runtime_dag.task_dict[notification]}
                response = Mock(status_code=200)
                response.json.return_value = {"collectionRunId": 101, "operation": definition.operation,
                    "operationStatus": "FAILED", "runStatus": "RUNNING", "duplicate": False,
                    "skippedOperations": [], "abortedOperations": []}
                with self.subTest(operation=definition.operation, failed=failed_id), \
                        patch.object(collection_run_flow, "get_current_context", return_value=context), \
                        patch.object(task_execution, "get_current_context", return_value=context), \
                        patch("mate_pipelines.backend.client.requests.post", return_value=response) as post:
                    observed = self.runtime_dag.task_dict[f"observe_{name}_operation"].python_callable()
                    self.assertEqual(observed["status"], "FAILED", observed)
                    values[f"observe_{name}_operation"] = observed
                    values[notification] = self.runtime_dag.task_dict[notification].python_callable()
                    self.assertEqual(post.call_count, 1)
                    self.assertIn(f"/101/operations/{definition.operation}/failure", post.call_args.args[0])
                    with self.assertRaises(AirflowFailException):
                        self.runtime_dag.task_dict[f"assert_{name}_operation_result"].python_callable()
                    if definition.operation != "BID_NOTICE_LIST":
                        for sibling in self.operation_definitions()[1:]:
                            if sibling.operation != definition.operation:
                                result = self.runtime_dag.task_dict[
                                    f"observe_{sibling.operation.lower()}_operation"
                                ].python_callable()
                                self.assertEqual(result["status"], "SUCCESS", result)
                self.ti(f"assert_{name}_operation_result").state = "failed"
                self.run.set_state("running")
                self.run.update_state(session=self.session, execute_callbacks=False)
                self.assertEqual(self.run.state, "failed")

    def test_bid_notice_observer_detects_one_failed_expanded_page(self):
        self.check_failed_expanded_page(0)

    def test_license_observer_detects_one_failed_expanded_page(self):
        self.check_failed_expanded_page(1)

    def test_region_observer_detects_one_failed_expanded_page(self):
        self.check_failed_expanded_page(2)

    def test_purchase_observer_detects_one_failed_expanded_page(self):
        self.check_failed_expanded_page(3)

    def check_failed_expanded_page(self, definition_index):
        for definition in [self.operation_definitions()[definition_index]]:
            values = self.seed_confirmed_collection(empty_branches=False)
            mapped = definition.mapped[0]
            # A nonempty expansion starts from an unexpanded pending TI, not an
            # already-terminal zero-length mapping from the empty fixture.
            self.ti(mapped.task_id).state = None
            self.session.add(TaskMap(dag_id=self.dag.dag_id, task_id=mapped.producer_id,
                                     run_id=self.run.run_id, map_index=-1, length=2, keys=None))
            self.session.flush()
            TaskMap.expand_mapped_task(self.dag.task_dict[mapped.task_id], self.run.run_id, session=self.session)
            self.ti(mapped.task_id, 0).state = "success"
            self.ti(mapped.task_id, 1).state = "failed"
            values[mapped.producer_id] = [{}, {}]
            for task_id in set(definition.task_ids) & self.runtime_dag.task_dict[mapped.task_id].get_flat_relative_ids(
                upstream=False
            ):
                self.ti(task_id).state = "upstream_failed"
                values.pop(task_id, None)
            self.session.flush()
            context = {"task_instance": self.runtime_ti(values)}
            with self.subTest(operation=definition.operation), \
                    patch.object(collection_run_flow, "get_current_context", return_value=context):
                result = self.runtime_dag.task_dict[
                    f"observe_{definition.operation.lower()}_operation"
                ].python_callable()
                self.assertEqual(result["status"], "FAILED", result)
                self.assertIn(mapped.task_id, result["taskIds"])

    def test_actual_expansion_api_shape_preserves_failed_instance_without_removed_placeholder(self):
        producer, mapped = self.expand(2)
        self.ti(mapped, 0).state = "failed"
        self.ti(mapped, 1).state = "success"
        self.session.flush()
        states = self.states([producer, mapped])
        self.assertEqual(states, {producer: "success", mapped + "_0": "failed", mapped + "_1": "success"})
        definition = OperationTasks("BID_NOTICE_LIST", (producer, mapped), producer, (MappedTask(mapped, producer),))
        self.assertEqual(classify_operation(definition, states, {producer: [{}, {}]})["status"], "FAILED")

    def test_actual_zero_expansion_is_bare_skipped(self):
        producer, mapped = self.expand(0)
        self.assertEqual(self.states([producer, mapped]), {producer: "success", mapped: "skipped"})

    def test_real_purchase_branch_skip_and_trigger_rule_allow_success_assertion(self):
        chooser = self.runtime_dag.task_dict["choose_purchase_item_finalization_path"]
        runtime_ti = Mock(task=chooser, map_index=-1)
        with self.assertRaises(DownstreamTasksSkipped) as raised:
            chooser.skip_all_except(runtime_ti, "skip_purchase_item_failure")
        self.assertEqual(raised.exception.tasks, [("fail_purchase_item_operation", -1)])
        for item in self.instances():
            item.state = "success"
        self.ti("fail_purchase_item_operation").state = "skipped"
        assertion = self.ti("assert_purchase_item_operation_result")
        assertion.state = None
        assertion.task = self.dag.task_dict[assertion.task_id]
        self.session.flush()
        statuses = list(
            TriggerRuleDep().get_dep_statuses(assertion, self.session, DepContext(flag_upstream_failed=True))
        )
        self.assertTrue(all(status.passed for status in statuses), statuses)
        assertion.state = "success"
        self.run.update_state(session=self.session, execute_callbacks=False)
        self.assertEqual(self.run.state, "success")

    def test_purchase_item_exclusion_skips_purchase_finalization_and_run_succeeds(self):
        from mate_pipelines.bid_notice_enrichment.purchase_item_flow import purchase_item_operation_tasks

        gate = copy(self.runtime_dag.task_dict["check_purchase_item_operation_included"])
        gate.op_args = [{"collectionRunId": 101}]
        context = {"task": gate, "ti": Mock(task=gate, map_index=-1), "dag_run": Mock()}
        self.assertIs(gate.execute(context), True)

        gate.op_args = [{"collectionRunId": 101, "excludedOperations": ["PURCHASE_ITEM"]}]
        with self.assertRaises(DownstreamTasksSkipped) as raised:
            gate.execute(context)
        skipped = set(raised.exception.tasks)
        purchase_finalization = {"observe_purchase_item_operation", "choose_purchase_item_finalization_path",
                                 "skip_purchase_item_failure", "fail_purchase_item_operation",
                                 "assert_purchase_item_operation_result"}
        self.assertEqual(skipped, set(purchase_item_operation_tasks().task_ids) | purchase_finalization)

        # 나머지 세 작업은 성공하고 구매품목 쪽은 short-circuit이 건너뛴 상태로 DagRun을 판정한다.
        for item in self.instances():
            item.state = "skipped" if item.task_id in skipped else "success"
        self.session.flush()
        self.run.update_state(session=self.session, execute_callbacks=False)
        self.assertEqual(self.run.state, "success")

    def test_notification_only_clear_preserves_failed_leaf_and_collection_xcom(self):
        notification_id = "notify_license_limit_operation_failure"
        assertion_id = "assert_license_limit_operation_result"
        for item in self.instances():
            item.state = "success"
        self.ti(notification_id).state = "failed"
        self.ti(assertion_id).state = "failed"
        self.ti("sync_first_license_limit_page").state = "failed"
        XComModel.set(key="return_value", value={"collectionRunId": 101}, dag_id=self.dag.dag_id,
                      task_id="create_collection_run", run_id=self.run.run_id, session=self.session)
        self.session.flush()
        before = {(ti.task_id, ti.map_index): ti.state for ti in self.instances()}
        self.run.update_state(session=self.session, execute_callbacks=False)
        self.assertEqual(self.run.state, "failed")
        clear_task_instances([self.ti(notification_id)], session=self.session)
        self.session.flush()
        after = {(ti.task_id, ti.map_index): ti.state for ti in self.instances()}
        self.assertIsNone(after[(notification_id, -1)])
        self.assertEqual({key: value for key, value in after.items() if key[0] != notification_id},
                         {key: value for key, value in before.items() if key[0] != notification_id})
        preserved = self.session.scalar(select(XComModel).where(XComModel.dag_id == self.dag.dag_id,
                                                                XComModel.run_id == self.run.run_id,
                                                                XComModel.task_id == "create_collection_run"))
        self.assertIsNotNone(preserved)
        preserved_context = json.loads(preserved.value)
        self.assertEqual(preserved_context, {"collectionRunId": 101})
        values = {"create_collection_run": preserved_context,
                  "observe_license_limit_operation": {"operation": "LICENSE_LIMIT", "status": "FAILED"},
                  "notify_bid_notice_list_operation_failure": {"notificationStatus": "NOT_REQUIRED"}}
        runtime_ti = self.runtime_ti(values)
        context = {"task_instance": runtime_ti, "task": self.runtime_dag.task_dict[notification_id]}
        response = Mock(status_code=200)
        response.json.return_value = {"collectionRunId": 101, "operation": "LICENSE_LIMIT", "operationStatus": "FAILED",
                                      "runStatus": "PARTIALLY_FAILED", "duplicate": False,
                                      "skippedOperations": [], "abortedOperations": []}
        # Executor 자체는 구동하지 않는다. clear 이후 실제 task callable/client를 호출하고
        # 반환 결과에 따라 TI를 성공으로 기록하는 부분만 이 fixture가 수행한다.
        with patch.object(collection_run_flow, "get_current_context", return_value=context), \
                patch.object(task_execution, "get_current_context", return_value=context), \
                patch("mate_pipelines.backend.client.requests.post", return_value=response) as post:
            result = self.runtime_dag.task_dict[notification_id].python_callable()
        self.assertEqual(result["notificationStatus"], "NOTIFIED")
        self.assertEqual(post.call_count, 1)
        self.ti(notification_id).state = "success"
        self.run.set_state("running")
        self.run.update_state(session=self.session, execute_callbacks=False)
        self.assertEqual(self.run.state, "failed")
        self.assertEqual(self.ti(assertion_id).state, "failed")

    def test_actual_observer_callable_and_notification_only_recovery_after_parent_response_loss(self):
        from mate_pipelines.bid_notice_enrichment.license_limit_flow import license_limit_operation_tasks
        definition = license_limit_operation_tasks()
        for item in self.instances():
            item.state = "success"
        for task_id in definition.task_ids:
            self.ti(task_id).state = "upstream_failed"
        self.ti("notify_bid_notice_list_operation_failure").state = "failed"
        self.ti("assert_bid_notice_list_operation_result").state = "failed"
        self.session.flush()
        values = {"create_collection_run": {"collectionRunId": 101},
                  "observe_bid_notice_list_operation": {"operation": "BID_NOTICE_LIST", "status": "FAILED"}}
        ti = self.runtime_ti(values)
        context = {"task_instance": ti, "task": self.runtime_dag.task_dict["notify_license_limit_operation_failure"]}
        observer = self.runtime_dag.task_dict["observe_license_limit_operation"].python_callable
        with patch.object(collection_run_flow, "get_current_context", return_value=context):
            stale_observation = observer()
        self.assertEqual(stale_observation["status"], "UNCONFIRMED")
        values["observe_license_limit_operation"] = stale_observation
        self.ti("notify_bid_notice_list_operation_failure").state = "success"
        values["notify_bid_notice_list_operation_failure"] = {
            "operation": "BID_NOTICE_LIST", "notificationStatus": "NOTIFIED", "collectionRunId": 101,
            "backendOperationStatus": "COMPLETED", "duplicate": True}
        self.session.flush()
        with patch.object(collection_run_flow, "get_current_context", return_value=context):
            self.assertEqual(observer()["reason"], "PREDECESSOR_TRANSPORT_PREVENTED_COLLECTION")
        response = Mock(status_code=200)
        response.json.return_value = {
            "collectionRunId": 101,
            "operation": "LICENSE_LIMIT",
            "operationStatus": "FAILED",
            "runStatus": "RUNNING",
            "duplicate": False,
            "skippedOperations": [],
            "abortedOperations": [],
        }
        with patch.object(collection_run_flow, "get_current_context", return_value=context), \
                patch.object(task_execution, "get_current_context", return_value=context), \
                patch("mate_pipelines.backend.client.requests.post", return_value=response) as post:
            result = self.runtime_dag.task_dict["notify_license_limit_operation_failure"].python_callable()
        self.assertEqual(result["notificationStatus"], "NOTIFIED")
        self.assertEqual(post.call_count, 1)
        self.assertEqual(values["observe_license_limit_operation"], stale_observation)
        self.assertEqual(self.ti("assert_bid_notice_list_operation_result").state, "failed")

    def test_child_notification_only_recovery_accepts_other_confirmed_parent_outcomes(self):
        from mate_pipelines.bid_notice_enrichment.license_limit_flow import license_limit_operation_tasks
        definition = license_limit_operation_tasks()
        for item in self.instances():
            item.state = "success"
        values = {"create_collection_run": {"collectionRunId": 101},
                  "observe_license_limit_operation": {"operation": "LICENSE_LIMIT", "status": "UNCONFIRMED"}}
        ti = self.runtime_ti(values)
        context = {"task_instance": ti, "task": self.runtime_dag.task_dict["notify_license_limit_operation_failure"]}
        for parent_status, notification in (
            ("FAILED", {"notificationStatus": "NOTIFIED", "backendOperationStatus": "FAILED"}),
            ("SUCCESS", {"notificationStatus": "NOT_REQUIRED"}),
        ):
            with self.subTest(parent_status=parent_status):
                values["observe_bid_notice_list_operation"] = {"operation": "BID_NOTICE_LIST", "status": parent_status}
                values["notify_bid_notice_list_operation_failure"] = notification
                for task_id in definition.task_ids:
                    self.ti(task_id).state = "success"
                for task_id in definition.branches[0].collection_task_ids:
                    self.ti(task_id).state = "skipped"
                values[("choose_license_limit_collection_path", "skipmixin_key")] = {
                    "followed": ["skip_license_limit_collection"]}
                values["complete_license_limit_operation"] = {"operationStatus": "COMPLETED"}
                self.session.flush()
                with patch.object(collection_run_flow, "get_current_context", return_value=context), \
                        patch("mate_pipelines.backend.client.requests.post") as post:
                    result = self.runtime_dag.task_dict["notify_license_limit_operation_failure"].python_callable()
                self.assertEqual(result["notificationStatus"], "NOT_REQUIRED")
                post.assert_not_called()


class FailureClientBoundaryTests(unittest.TestCase):
    """HTTP 응답만 대체하고 운영 client와 retry 분류 함수는 그대로 실행한다."""

    def setUp(self):
        self.ti = Mock(dag_id="synthetic", run_id="synthetic", try_number=1)
        self.ti.get_task_states.side_effect = lambda **kwargs: {
            "synthetic": {task_id: "success" for task_id in kwargs["task_ids"]}}
        self.values = {
            "create_collection_run": {"collectionRunId": 101},
            "observe_bid_notice_list_operation": {"operation": "BID_NOTICE_LIST", "status": "FAILED"},
        }
        self.ti.xcom_pull.side_effect = lambda task_ids, **kwargs: self.values.get(task_ids)
        context = {"task_instance": self.ti, "task": SimpleNamespace(retries=2)}
        for module in (collection_run_flow, task_execution):
            patcher = patch.object(module, "get_current_context", return_value=context)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.response = {"collectionRunId": 101, "operation": "BID_NOTICE_LIST", "operationStatus": "COMPLETED",
                         "runStatus": "RUNNING", "duplicate": True, "skippedOperations": [], "abortedOperations": []}

    def test_real_client_preserves_duplicate_terminal_and_rejects_wrong_identity(self):
        response = Mock(status_code=200)
        response.json.return_value = self.response
        with patch("mate_pipelines.backend.client.requests.post", return_value=response) as post:
            result = collection_run_flow.notify_operation_failure("BID_NOTICE_LIST")
            self.assertEqual(result["backendOperationStatus"], "COMPLETED")
            self.assertEqual(result["backendRunStatus"], "RUNNING")
            self.assertTrue(result["duplicate"])
            self.assertEqual(post.call_args.kwargs["timeout"], 10)
            self.response["collectionRunId"] = 999
            with self.assertRaises(AirflowFailException):
                collection_run_flow.notify_operation_failure("BID_NOTICE_LIST")

    def test_real_http_error_classification_is_retryable_only_for_transient_errors(self):
        for status, exception_type in ((503, BackendCollectionRunError), (400, AirflowFailException)):
            with (
                self.subTest(status=status),
                patch("mate_pipelines.backend.client.requests.post", return_value=Mock(status_code=status)),
            ):
                with self.assertRaises(exception_type) as raised:
                    collection_run_flow.notify_operation_failure("BID_NOTICE_LIST")
                if status == 503:
                    self.assertTrue(raised.exception.retryable)

    def test_real_timeout_then_same_request_duplicate_response(self):
        response = Mock(status_code=200)
        response.json.return_value = self.response
        with patch("mate_pipelines.backend.client.requests.post", side_effect=[requests.Timeout(), response]) as post:
            with self.assertRaises(BackendCollectionRunError) as raised:
                collection_run_flow.notify_operation_failure("BID_NOTICE_LIST")
            self.assertTrue(raised.exception.retryable)
            self.ti.try_number = 2
            result = collection_run_flow.notify_operation_failure("BID_NOTICE_LIST")
            self.assertEqual(post.call_args_list[0], post.call_args_list[1])
            self.assertTrue(result["duplicate"])

    def test_last_attempt_logs_no_retry_without_sensitive_details_and_preserves_all_terminal_responses(self):
        self.ti.try_number = 3
        for error in (requests.Timeout("synthetic-secret http://source.invalid/private"), 429, 503):
            response = Mock(status_code=error) if isinstance(error, int) else None
            kwargs = {"return_value": response} if response else {"side_effect": error}
            with self.subTest(error=type(error).__name__ if response is None else error), \
                    patch("mate_pipelines.backend.client.requests.post", **kwargs), \
                    self.assertLogs(collection_run_flow.LOGGER, level="ERROR") as logs:
                with self.assertRaises(BackendCollectionRunError):
                    collection_run_flow.notify_operation_failure("BID_NOTICE_LIST")
            record = logs.records[-1]
            self.assertFalse(record.willRetry)
            self.assertEqual(record.attempt, 3)
            self.assertEqual(record.maxAttempts, 3)
            self.assertEqual(record.collectionRunId, 101)
            self.assertNotIn("synthetic-secret", str(record.__dict__))
            self.assertNotIn("source.invalid", str(record.__dict__))
        for terminal in ("COMPLETED", "PARTIALLY_FAILED", "FAILED", "SKIPPED", "ABORTED"):
            response = Mock(status_code=200)
            response.json.return_value = {**self.response, "operationStatus": terminal}
            with (
                self.subTest(terminal=terminal),
                patch("mate_pipelines.backend.client.requests.post", return_value=response),
            ):
                result = collection_run_flow.notify_operation_failure("BID_NOTICE_LIST")
                self.assertEqual(result["backendOperationStatus"], terminal)
                self.assertTrue(result["duplicate"])


if __name__ == "__main__":
    unittest.main()
