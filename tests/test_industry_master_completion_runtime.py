"""합성 HTTP와 실제 DAG.test runner/API/metadata DB로 업종 final leaf를 검산한다."""
import copy
from contextlib import nullcontext
import json
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from uuid import uuid4

import pendulum
import requests
from airflow import settings
from airflow.dag_processing.dagbag import DagBag
from airflow.models.taskinstance import TaskInstance
from airflow.models.xcom import XComModel
from airflow.sdk.exceptions import AirflowFailException
from sqlalchemy import select

from mate_pipelines.backend import industry_master_client as backend
from mate_pipelines.industry_master import sync_runtime as runtime
from tests.test_backend_industry_master_client import state, applied, response
from tests.test_industry_master_sync_runtime import CONTEXT, ENV, payload, ingest_result
from tests.test_nara_industry_master_dag import FIRST, POST_FIRST, PLANS, REST, POST_REST, JOIN, READY, COMPLETE

RECEIPT = {"syncRunId": 12, "pageNo": 1, "totalCount": 3, "numOfRows": 2, "expectedPageCount": 2}


class IndustryCompletionPolicyTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, ENV, clear=True); env.start(); self.addCleanup(env.stop)
        context = patch("mate_pipelines.task_execution.get_current_context", return_value={
            "task_instance": SimpleNamespace(try_number=1), "task": SimpleNamespace(retries=1),
        }); context.start(); self.addCleanup(context.stop)

    def test_readiness_waits_then_pins_revision_without_polling_loop(self):
        with patch.object(requests, "get", side_effect=[response(state(pendingPayloadCount=1, processedPayloadCount=0)), response(state(runRevision=8))]) as get:
            self.assertIsNone(runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT))
            self.assertEqual(get.call_count, 1)
            self.assertEqual(runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT), {"syncRunId": 12, "expectedRunRevision": 8})

    def test_failed_missing_blocked_mismatched_or_initial_readiness_is_failure(self):
        for change in ({"failedPayloadCount": 1, "processedPayloadCount": 0},
            {"missingPageCount": 1, "sourcePayloadCount": 1, "processedPayloadCount": 0},
            {"totalCount": 4}, {"runStatus": "BLOCKED", "relationPublicationStatus": "BLOCKED"},
            {"totalCount": None, "expectedPageCount": None, "missingPageCount": None, "sourcePayloadCount": 0, "processedPayloadCount": 0, "partiallyProcessedPayloadCount": 0}):
            with self.subTest(change=change), patch.object(requests, "get", return_value=response(state(**change))):
                with self.assertRaises(AirflowFailException): runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT)

    def test_completion_only_applied_succeeds_and_partial_history_is_allowed(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        with patch.object(requests, "post", return_value=response(applied())):
            result = runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        self.assertEqual(result["runStatus"], "APPLIED")
        self.assertNotIn("payloadJson", result)
        for data in (state(), state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED"),
            state(pendingPayloadCount=1, processedPayloadCount=0, finalUnresolvedItemCount=1), applied(finalDeferredRelationItemCount=1)):
            with patch.object(requests, "post", return_value=response(data)), self.assertRaises(AirflowFailException):
                runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        with patch.object(requests, "post", return_value=response(state(pendingPayloadCount=1, processedPayloadCount=0))):
            self.assertIsNone(runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready))
        with patch.object(requests, "get", return_value=response(applied())):
            self.assertEqual(runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT), ready)

    def test_completion_timeout_reuses_fixed_body_and_never_rebases(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        with patch.object(requests, "post", side_effect=[requests.Timeout(), response(applied(runRevision=9))]) as post, patch.object(requests, "get") as get:
            with self.assertRaises(backend.IndustrySyncContractError): runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [{"expectedRunRevision": 7}] * 2)
        get.assert_not_called()
        for status in (400, 401, 403, 404, 409):
            with patch.object(requests, "post", return_value=response({}, status)) as post, patch.object(requests, "get") as get:
                with self.assertRaises(AirflowFailException):
                    runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            self.assertEqual(post.call_count, 1)
            self.assertEqual(post.call_args.kwargs["json"], {"expectedRunRevision": 7})
            get.assert_not_called()


class IndustryCompletionDagRuntimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture_dir = Path(__file__).resolve().parent / "fixtures"
        bundle = patch.dict(os.environ, {
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps([{
                "name": "mat262-runtime-fixture", "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(fixture_dir)},
            }]), "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
        }); bundle.start(); cls.addClassCleanup(bundle.stop)
        bag = DagBag(dag_folder=str(fixture_dir / "industry_master_completion_runtime_dag.py"), include_examples=False)
        if bag.import_errors: raise AssertionError(bag.import_errors)
        cls.dag = bag.dags["mat262_industry_completion_runtime"]

    def run_scenario(self, scenario, total=3):
        evidence = {"ingests": [], "completions": [], "gets": 0, "producer": None, "source_pages": []}
        pages = max(1, (total + 1) // 2)

        def source(**kwargs):
            evidence["source_pages"].append(kwargs["page_no"])
            if scenario == "source_failed" and kwargs["page_no"] == 2:
                raise AirflowFailException("synthetic source page failure")
            return payload(page=kwargs["page_no"], total=total)["payloadJson"]

        def snapshot(pending=False, committed=False):
            data = (applied if committed else state)(producerRunKey=evidence["producer"], totalCount=total,
                expectedPageCount=pages, sourcePayloadCount=pages, processedPayloadCount=pages - int(pending),
                partiallyProcessedPayloadCount=0, pendingPayloadCount=int(pending))
            if scenario == "empty" and committed:
                data.update(runStatus="BLOCKED", relationPublicationStatus="BLOCKED")
            return data

        def post(url, **kwargs):
            body = kwargs["json"]
            if url.endswith("/sync-runs"):
                evidence["producer"] = body["producerRunKey"]
                return response({"syncRunId": 12, "producerRunKey": body["producerRunKey"], "previousAppliedRunId": None})
            if url.endswith("/ingest"):
                evidence["ingests"].append(copy.deepcopy(body))
                if (scenario == "first_failed" and body["pageNo"] == 1) or (scenario == "remaining_failed" and body["pageNo"] == 2):
                    return response({}, 409)
                return response(ingest_result(body))
            if url.endswith("/completion"):
                evidence["completions"].append(copy.deepcopy(body))
                if scenario == "completion_lost" and len(evidence["completions"]) == 1:
                    raise requests.Timeout("synthetic response lost after commit")
                if scenario == "completion_rate_limited":
                    return response({}, 429)
                if scenario == "completion_pending":
                    return response(snapshot(pending=True))
                return response(snapshot(committed=True))
            raise AssertionError("Unexpected synthetic POST")

        def get(url, **kwargs):
            if not url.endswith("/sync-runs/12"): raise AssertionError("Unexpected synthetic GET")
            evidence["gets"] += 1
            if scenario == "missing_after_delivery":
                return response({**snapshot(), "sourcePayloadCount": pages - 1,
                    "processedPayloadCount": pages - 1, "missingPageCount": 1})
            return response(snapshot(pending=scenario in {"pending", "timeout"} and evidence["gets"] == 1 or scenario == "timeout"))

        timeouts = {name: self.dag.task_dict[name].timeout for name in (READY, COMPLETE)}
        if scenario == "timeout": self.dag.task_dict[READY].timeout = 0
        if scenario == "completion_pending": self.dag.task_dict[COMPLETE].timeout = 0
        # 계획 생산자 자체가 실패할 때 mapping skip이 join 성공을 만들지 않는지 검산한다.
        plan_failure = patch.object(runtime, "build_remaining_page_plans",
            side_effect=AirflowFailException("synthetic page plan failure")) if scenario == "plan_failed" else nullcontext()
        try:
            with patch.dict(os.environ, ENV), patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page", side_effect=source), \
                 patch.object(requests, "post", side_effect=post), patch.object(requests, "get", side_effect=get), plan_failure:
                run = self.dag.test(logical_date=pendulum.now("UTC").add(microseconds=int(uuid4().hex[:5], 16)))
        finally:
            for name, timeout in timeouts.items(): self.dag.task_dict[name].timeout = timeout
        with settings.Session() as session:
            states = {(ti.task_id, ti.map_index): ti.state for ti in session.scalars(select(TaskInstance).where(
                TaskInstance.dag_id == self.dag.dag_id, TaskInstance.run_id == run.run_id))}
            values = {(row.task_id, row.key, row.map_index): json.loads(row.value) if isinstance(row.value, str) else row.value
                for row in session.scalars(select(XComModel).where(XComModel.dag_id == self.dag.dag_id, XComModel.run_id == run.run_id))}
        return str(run.state), states, values, evidence

    def test_one_page_zero_mapping_still_completes(self):
        status, states, values, evidence = self.run_scenario("single", total=1)
        self.assertEqual(status, "success")
        self.assertEqual(states[(REST, -1)], "skipped")
        self.assertEqual(states[(POST_REST, -1)], "skipped")
        self.assertEqual(states[(JOIN, -1)], "success")
        self.assertEqual(values[(COMPLETE, "return_value", -1)]["runStatus"], "APPLIED")
        self.assertEqual(len(evidence["completions"]), 1)

    def test_multiple_pages_are_delivered_before_completion(self):
        status, states, values, evidence = self.run_scenario("multiple")
        self.assertEqual(status, "success")
        self.assertEqual(states[(POST_REST, 0)], "success")
        self.assertEqual([item["pageNo"] for item in evidence["ingests"]], [1, 2])
        self.assertNotIn("payloadJson", values[(POST_FIRST, "return_value", -1)])
        self.assertEqual(values[(READY, "return_value", -1)], {"syncRunId": 12, "expectedRunRevision": 7})

    def test_empty_page_is_preserved_and_cannot_publish(self):
        status, states, _, evidence = self.run_scenario("empty", total=0)
        self.assertEqual(status, "failed")
        self.assertEqual(states[(JOIN, -1)], "success")
        self.assertEqual(states[(COMPLETE, -1)], "failed")
        self.assertEqual(len(evidence["ingests"]), 1)

    def test_first_and_mapped_delivery_failure_block_final_success(self):
        for scenario in ("first_failed", "remaining_failed", "source_failed", "plan_failed"):
            with self.subTest(scenario=scenario):
                status, states, _, evidence = self.run_scenario(scenario)
                self.assertEqual(status, "failed")
                self.assertNotEqual(states[(COMPLETE, -1)], "success")
                self.assertEqual(evidence["completions"], [])
                self.assertEqual(evidence["gets"], 0)
                self.assertNotEqual(states[(JOIN, -1)], "success")
                if scenario == "plan_failed": self.assertEqual(evidence["source_pages"], [1])

    def test_backend_missing_page_after_successful_delivery_cannot_complete(self):
        status, states, _, evidence = self.run_scenario("missing_after_delivery")
        self.assertEqual(status, "failed")
        self.assertEqual(states[(JOIN, -1)], "success")
        self.assertEqual(states[(READY, -1)], "failed")
        self.assertEqual([item["pageNo"] for item in evidence["ingests"]], [1, 2])
        self.assertEqual(evidence["gets"], 1)
        self.assertEqual(evidence["completions"], [])

    def test_completion_retry_exhaustion_and_pending_timeout_fail_with_fixed_revision(self):
        for scenario, calls in (("completion_rate_limited", 2), ("completion_pending", 1)):
            with self.subTest(scenario=scenario):
                status, states, _, evidence = self.run_scenario(scenario)
                self.assertEqual(status, "failed")
                self.assertEqual(states[(COMPLETE, -1)], "failed")
                self.assertEqual(evidence["gets"], 1)
                self.assertEqual(evidence["completions"], [{"expectedRunRevision": 7}] * calls)
                self.assertEqual(evidence["source_pages"], [1, 2])

    def test_response_lost_after_commit_retries_same_completion(self):
        status, states, _, evidence = self.run_scenario("completion_lost")
        self.assertEqual(status, "success")
        self.assertEqual(evidence["completions"], [{"expectedRunRevision": 7}] * 2)

    def test_pending_reschedules_and_timeout_fails(self):
        status, _, _, evidence = self.run_scenario("pending")
        self.assertEqual(status, "success")
        self.assertGreaterEqual(evidence["gets"], 2)
        status, states, _, evidence = self.run_scenario("timeout")
        self.assertEqual(status, "failed")
        self.assertEqual(states[(READY, -1)], "failed")
        self.assertEqual(evidence["completions"], [])
