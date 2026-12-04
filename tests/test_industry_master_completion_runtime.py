"""합성 HTTP와 실제 DAG.test runner/API/metadata DB로 업종 final leaf를 검산한다."""
import copy
import json
import logging
import os
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

import pendulum
import requests
from airflow import settings
from airflow.dag_processing.dagbag import DagBag
from airflow.models.taskinstance import TaskInstance
from airflow.models.xcom import XComModel
from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend import industry_master_client as backend
from mate_pipelines.industry_master import sync_runtime as runtime
from sqlalchemy import select

from tests.test_backend_industry_master_client import MAT267_WIRE_JSON, applied, partially_applied, response, state
from tests.test_industry_master_sync_runtime import CONTEXT, ENV, ingest_result, payload
from tests.test_nara_industry_master_dag import COMPLETE, JOIN, POST_FIRST, POST_REST, READY, REST

RECEIPT = {"syncRunId": 12, "pageNo": 1, "totalCount": 3, "numOfRows": 2, "expectedPageCount": 2}


class IndustryCompletionPolicyTests(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, ENV, clear=True)
        env.start()
        self.addCleanup(env.stop)
        context = patch(
            "mate_pipelines.task_execution.get_current_context",
            return_value={
                "task_instance": SimpleNamespace(try_number=1),
                "task": SimpleNamespace(retries=1),
            },
        )
        context.start()
        self.addCleanup(context.stop)

    def test_actual_producer_completion_envelopes_map_to_full_partial_pending_or_failure(self):
        cases = {case["id"]: case for case in json.loads(MAT267_WIRE_JSON)["cases"]}
        outcomes = {
            "v3_full": "FULL", "v3_zero_relation_full": "FULL", "legacy_v2_applied_replay": "FULL",
            "v3_partial": "PARTIAL", "partial_replay": "PARTIAL", "v3_unchanged_partial": "PARTIAL",
            "all_workers_processed_cross_page_conflict": "PARTIAL", "v3_pending": None,
            "v3_basic_blocked": "BLOCKED", "v3_zero_accepted_blocked": "BLOCKED", "blocked_revision_replay": "BLOCKED",
        }
        self.assertEqual(set(outcomes), {key for key, case in cases.items() if case["path"].endswith("/completion")})
        for case_id, outcome in outcomes.items():
            case = cases[case_id]
            data = case["response"]["envelope"]["data"]
            context = {**CONTEXT, "syncRunId": data["syncRunId"], "producerRunKey": data["producerRunKey"]}
            receipt = {**RECEIPT, **{field: data[field] for field in ("syncRunId", "totalCount", "expectedPageCount")}}
            readiness = {"syncRunId": data["syncRunId"], **case["requestJson"]}
            res = response(case["response"]["envelope"], envelope=False)
            with self.subTest(case=case_id), patch.object(requests, "post", return_value=res) as post, \
                 patch.object(requests, "get") as get, self.assertLogs(runtime.LOGGER, level="INFO") as logs:
                if outcome == "BLOCKED":
                    with self.assertRaisesRegex(AirflowFailException, "^Industry sync run is blocked$"):
                        runtime.complete_industry_sync_run(context, receipt, readiness)
                    result = None
                else:
                    result = runtime.complete_industry_sync_run(context, receipt, readiness)
            events = [record for record in logs.records if record.eventCode == "INDUSTRY_SYNC_COMPLETED"]
            if outcome in {"FULL", "PARTIAL"}:
                self.assertEqual(result, {field: data[field] for field in (
                    "syncRunId", "runStatus", "relationPublicationStatus", *backend.FINAL_COUNTS,
                )} | {"completionOutcome": outcome})
                self.assertEqual(len(result), 10)
                self.assertEqual(len(events), 1)
                self.assertEqual(
                    (events[0].status, events[0].levelno, events[0].finalDeferredRelationItemCount),
                    (
                        outcome,
                        logging.WARNING if outcome == "PARTIAL" else logging.INFO,
                        data["finalDeferredRelationItemCount"],
                    ),
                )
            else:
                self.assertIsNone(result)
                self.assertEqual(events, [])
            post.assert_called_once()
            self.assertEqual(post.call_args.args, ("http://backend.test" + case["path"],))
            self.assertEqual(post.call_args.kwargs["json"], case["requestJson"])
            res.close.assert_called_once()
            get.assert_not_called()

    def test_readiness_waits_then_pins_revision_without_polling_loop(self):
        with patch.object(
            requests,
            "get",
            side_effect=[
                response(state(pendingPayloadCount=1, processedPayloadCount=0)),
                response(state(runRevision=8)),
            ],
        ) as get:
            self.assertIsNone(runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT))
            self.assertEqual(get.call_count, 1)
            self.assertEqual(
                runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT), {"syncRunId": 12, "expectedRunRevision": 8}
            )

    def test_failed_missing_blocked_mismatched_or_initial_readiness_is_failure(self):
        for change in (
            {"failedPayloadCount": 1, "processedPayloadCount": 0},
            {"missingPageCount": 1, "sourcePayloadCount": 1, "processedPayloadCount": 0},
            {"totalCount": 4},
            {"runStatus": "BLOCKED", "relationPublicationStatus": "BLOCKED"},
            {
                "totalCount": None,
                "expectedPageCount": None,
                "missingPageCount": None,
                "sourcePayloadCount": 0,
                "processedPayloadCount": 0,
                "partiallyProcessedPayloadCount": 0,
            },
        ):
            with self.subTest(change=change), patch.object(requests, "get", return_value=response(state(**change))):
                with self.assertRaises(AirflowFailException):
                    runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT)

    def test_full_completion_and_pending_or_invalid_final_state(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        with patch.object(requests, "post", return_value=response(applied())):
            result = runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        self.assertEqual(result["runStatus"], "APPLIED")
        self.assertEqual(result["completionOutcome"], "FULL")
        self.assertNotIn("payloadJson", result)
        for data in (
            state(),
            state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED"),
            state(pendingPayloadCount=1, processedPayloadCount=0, finalUnresolvedItemCount=1),
            applied(finalDeferredRelationItemCount=1),
        ):
            with patch.object(requests, "post", return_value=response(data)), self.assertRaises(AirflowFailException):
                runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        with patch.object(
            requests, "post", return_value=response(state(pendingPayloadCount=1, processedPayloadCount=0))
        ):
            self.assertIsNone(runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready))
        with patch.object(requests, "get", return_value=response(applied())):
            self.assertEqual(runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT), ready)

    def test_terminal_outcome_has_ten_safe_fields_and_one_business_event(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        for data, outcome, level in ((applied(), "FULL", logging.INFO),
            (partially_applied(acceptedRelationPairCount=8, addedRelationCount=3, updatedRelationCount=5,
                resolvedNameCount=20, finalDeferredRelationItemCount=3,
                processedPayloadCount=2, partiallyProcessedPayloadCount=0), "PARTIAL", logging.WARNING)):
            data.update(payloadJson={"raw": "synthetic-private-raw"}, message="synthetic-free-text",
                authorization="synthetic-auth-secret", failures=["synthetic-private-failure"])
            with self.subTest(outcome=outcome), patch.object(requests, "post", return_value=response(data)), \
                 self.assertLogs(runtime.LOGGER, level="INFO") as logs:
                result = runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            expected = {name: data[name] for name in (
                "syncRunId", "runStatus", "relationPublicationStatus", *backend.FINAL_COUNTS,
            )} | {"completionOutcome": outcome}
            self.assertEqual(result, expected)
            self.assertEqual(len(result), 10)
            events = [record for record in logs.records if record.eventCode == "INDUSTRY_SYNC_COMPLETED"]
            self.assertEqual(len(events), 1)
            record = events[0]
            self.assertEqual((record.levelno, record.status, record.getMessage()),
                (level, outcome, f"industry_sync_{outcome.lower()} | eventCode=INDUSTRY_SYNC_COMPLETED "
                    f"operation=getIndstrytyBaseLawrgltInfoList requestKey=industry-sync:12 status={outcome} "
                    f"finalDeferredRelationItemCount={data['finalDeferredRelationItemCount']}"))
            self.assertEqual(record.finalDeferredRelationItemCount, data["finalDeferredRelationItemCount"])
            self.assertEqual(record.requestKey, "industry-sync:12")
            for field in ("collectionRunId", "failedItemCount", "pendingCount", "acceptedRelationPairCount"):
                self.assertFalse(hasattr(record, field))
            rendered = "\n".join(logging.Formatter(fmt="%(levelname)s:%(message)s").format(r) for r in logs.records)
            for marker in (
                "synthetic-private",
                "synthetic-free-text",
                "synthetic-auth-secret",
                "acceptedRelationPairCount",
            ):
                self.assertNotIn(marker, rendered + json.dumps(result))
            if outcome == "PARTIAL":
                self.assertNotIn("industry_sync_full", rendered)
                self.assertNotIn("status=FULL", rendered)

    def test_pending_completion_keeps_readiness_revision_until_partial(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        original = copy.deepcopy((CONTEXT, RECEIPT, ready))
        snapshots = [state(runRevision=revision, pendingPayloadCount=1, processedPayloadCount=0) for revision in (8, 9)]
        snapshots.append(partially_applied(runRevision=10))
        with (
            patch.object(requests, "post", side_effect=[response(data) for data in snapshots]) as post,
            patch.object(requests, "get") as get,
            patch.object(runtime, "collect_industry_master_source_payload") as source,
            patch.object(runtime, "log_pipeline_event", wraps=runtime.log_pipeline_event) as event,
        ):
            for _ in range(2):
                self.assertIsNone(runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready))
                event.assert_not_called()
            result = runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        self.assertEqual(result["completionOutcome"], "PARTIAL")
        self.assertEqual(result["runStatus"], "PARTIALLY_APPLIED")
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [{"expectedRunRevision": 7}] * 3)
        event.assert_called_once()
        get.assert_not_called()
        source.assert_not_called()
        self.assertEqual((CONTEXT, RECEIPT, ready), original)

    def test_partial_receipt_mismatch_is_failure_before_terminal_event(self):
        for change in (
            {"totalCount": 4},
            {"expectedPageCount": 3, "sourcePayloadCount": 3, "processedPayloadCount": 2},
        ):
            for method in ("get", "post"):
                with self.subTest(change=change, method=method), \
                     patch.object(requests, method, return_value=response(partially_applied(**change))) as request, \
                     patch.object(runtime, "log_pipeline_event") as event, self.assertRaises(AirflowFailException):
                    if method == "get":
                        runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT)
                    else:
                        runtime.complete_industry_sync_run(
                            CONTEXT, RECEIPT, {"syncRunId": 12, "expectedRunRevision": 7}
                        )
                request.assert_called_once()
                event.assert_not_called()

    def test_exhausted_transport_errors_remain_errors_without_terminal_outcome(self):
        failures = (
            requests.Timeout("synthetic-private-timeout"),
            requests.ConnectionError("synthetic-private-connection"),
            response({"message": "synthetic-private-error"}, 408),
            response({}, 429),
            response({}, 503),
        )
        for failure in failures:
            with (
                self.subTest(failure=type(failure).__name__),
                patch(
                    "mate_pipelines.task_execution.get_current_context",
                    return_value={"task_instance": SimpleNamespace(try_number=2), "task": SimpleNamespace(retries=1)},
                ),
                patch.object(requests, "post", side_effect=[failure]) as post,
                patch.object(requests, "get") as get,
                patch.object(runtime, "log_pipeline_event") as event,
                self.assertLogs(runtime.LOGGER, level="INFO") as logs,
            ):
                with self.assertRaises(backend.IndustrySyncContractError) as caught:
                    runtime.complete_industry_sync_run(CONTEXT, RECEIPT, {"syncRunId": 12, "expectedRunRevision": 7})
            self.assertTrue(caught.exception.retryable)
            self.assertEqual(len(logs.records), 1)
            record = logs.records[0]
            self.assertEqual((record.eventCode, record.levelno, record.willRetry, record.attempt, record.maxAttempts),
                ("REMOTE_REQUEST_FAILED", logging.ERROR, False, 2, 2))
            rendered = record.getMessage()
            self.assertNotIn("synthetic-private", str(caught.exception) + rendered)
            self.assertNotIn("status=PARTIAL", rendered)
            self.assertNotIn("status=FULL", rendered)
            event.assert_not_called()
            get.assert_not_called()
            post.assert_called_once()
            self.assertEqual(post.call_args.kwargs["json"], {"expectedRunRevision": 7})

    def test_pending_and_failures_emit_no_terminal_business_event(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        examples = [state(), state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED"),
            partially_applied(acceptedRelationPairCount=0), partially_applied(deactivatedRelationCount=1)]
        for data in examples:
            with self.subTest(data=data), patch.object(requests, "post", return_value=response(data)), \
                 patch.object(runtime, "log_pipeline_event") as event, self.assertRaises(AirflowFailException):
                runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            event.assert_not_called()
        for status in (409, 429, 503):
            with self.subTest(status=status), patch.object(requests, "post", return_value=response({}, status)), \
                 patch.object(runtime, "log_pipeline_event") as event, \
                 self.assertRaises((AirflowFailException, backend.IndustrySyncContractError)):
                runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            event.assert_not_called()
        with (
            patch.object(
                requests, "post", return_value=response(state(pendingPayloadCount=1, processedPayloadCount=0))
            ),
            patch.object(runtime, "log_pipeline_event") as event,
        ):
            self.assertIsNone(runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready))
        event.assert_not_called()

    def test_valid_blocked_has_fixed_reason_and_invalid_wire_stays_contract_failure(self):
        blocked = state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED", acceptedRelationPairCount=0,
            finalDeferredRelationItemCount=3, message="synthetic-free-text")
        for data, reason in ((blocked, "Industry sync run is blocked"),
            ({**blocked, "addedRelationCount": 0}, "Industry sync contract is invalid")):
            for method in ("get", "post"):
                with (
                    self.subTest(reason=reason, method=method),
                    patch.object(requests, method, return_value=response(data)),
                ):
                    with self.assertRaisesRegex(AirflowFailException, f"^{reason}$"):
                        if method == "get":
                            runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT)
                        else:
                            runtime.complete_industry_sync_run(
                                CONTEXT, RECEIPT, {"syncRunId": 12, "expectedRunRevision": 7}
                            )

    def test_blocked_deferred_above_total_remains_permanent_failure_without_terminal_event(self):
        # legacy/v3 형태의 합성 응답이며 실제 Backend 반례 직렬화 증거는 별도 연결한다.
        for total, deferred in ((0, 1), (1, 2)):
            receipt = {**RECEIPT, "totalCount": total, "expectedPageCount": 1}
            for accepted_field in ({}, {"acceptedRelationPairCount": None}, {"acceptedRelationPairCount": 0}):
                data = state(runStatus="BLOCKED", relationPublicationStatus="BLOCKED",
                    totalCount=total, expectedPageCount=1, sourcePayloadCount=1,
                    processedPayloadCount=0, partiallyProcessedPayloadCount=1,
                    finalUnresolvedItemCount=0, finalDeferredRelationItemCount=deferred,
                    resolvedNameCount=0, **accepted_field)
                for method in ("get", "post"):
                    res = response(data)
                    with self.subTest(total=total, accepted=accepted_field, method=method), \
                         patch.object(requests, method, return_value=res) as request, \
                         self.assertLogs(runtime.LOGGER, level="INFO") as logs:
                        with self.assertRaisesRegex(AirflowFailException, "^Industry sync run is blocked$"):
                            if method == "get":
                                runtime.fetch_industry_sync_readiness(CONTEXT, receipt)
                            else:
                                runtime.complete_industry_sync_run(CONTEXT, receipt,
                                    {"syncRunId": 12, "expectedRunRevision": 7})
                    request.assert_called_once()
                    res.close.assert_called_once()
                    if method == "post":
                        self.assertEqual(request.call_args.kwargs["json"], {"expectedRunRevision": 7})
                    self.assertEqual(len(logs.records), 1)
                    event = logs.records[0]
                    self.assertEqual((event.eventCode, event.levelno, event.retryable, event.willRetry),
                        ("REMOTE_REQUEST_FAILED", logging.ERROR, False, False))

    def test_partial_replay_keeps_revision_outcome_and_does_not_poll_or_refetch(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        terminal = partially_applied(runRevision=9)
        with patch.object(requests, "get", return_value=response(terminal)):
            self.assertEqual(runtime.fetch_industry_sync_readiness(CONTEXT, RECEIPT),
                {"syncRunId": 12, "expectedRunRevision": 9})
        with (
            patch.object(
                requests, "post", side_effect=[requests.Timeout(), response(terminal), response(terminal)]
            ) as post,
            patch.object(requests, "get") as get,
            patch.object(runtime, "collect_industry_master_source_payload") as source,
            patch.object(runtime, "log_pipeline_event", wraps=runtime.log_pipeline_event) as event,
        ):
            with self.assertRaises(backend.IndustrySyncContractError):
                runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            event.assert_not_called()
            first = runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            replay = runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        self.assertEqual(first, replay)
        self.assertEqual(first["completionOutcome"], "PARTIAL")
        self.assertEqual(event.call_count, 2)  # 실행별 관측이며 전역 exactly-once 로그를 주장하지 않는다.
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [{"expectedRunRevision": 7}] * 3)
        get.assert_not_called()
        source.assert_not_called()

    def test_completion_timeout_reuses_fixed_body_and_never_rebases(self):
        ready = {"syncRunId": 12, "expectedRunRevision": 7}
        with (
            patch.object(requests, "post", side_effect=[requests.Timeout(), response(applied(runRevision=9))]) as post,
            patch.object(requests, "get") as get,
        ):
            with self.assertRaises(backend.IndustrySyncContractError):
                runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [{"expectedRunRevision": 7}] * 2)
        get.assert_not_called()
        for status in (400, 401, 403, 404, 409):
            with (
                patch.object(requests, "post", return_value=response({}, status)) as post,
                patch.object(requests, "get") as get,
            ):
                with self.assertRaises(AirflowFailException):
                    runtime.complete_industry_sync_run(CONTEXT, RECEIPT, ready)
            self.assertEqual(post.call_count, 1)
            self.assertEqual(post.call_args.kwargs["json"], {"expectedRunRevision": 7})
            get.assert_not_called()


class IndustryCompletionDagRuntimeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        fixture_dir = Path(__file__).resolve().parent / "fixtures"
        bundle = patch.dict(
            os.environ,
            {
                "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
                    [
                        {
                            "name": "mat262-runtime-fixture",
                            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                            "kwargs": {"path": str(fixture_dir)},
                        }
                    ]
                ),
                "AIRFLOW__CORE__LOAD_EXAMPLES": "false",
            },
        )
        bundle.start()
        cls.addClassCleanup(bundle.stop)
        bag = DagBag(dag_folder=str(fixture_dir / "industry_master_completion_runtime_dag.py"), include_examples=False)
        if bag.import_errors:
            raise AssertionError(bag.import_errors)
        cls.dag = bag.dags["mat262_industry_completion_runtime"]

    def run_scenario(self, scenario, total=3):
        evidence = {
            "ingests": [],
            "completions": [],
            "gets": 0,
            "producer": None,
            "source_pages": [],
            "terminal_events": [],
        }
        pages = max(1, (total + 1) // 2)

        def source(**kwargs):
            evidence["source_pages"].append(kwargs["page_no"])
            if scenario == "source_failed" and kwargs["page_no"] == 2:
                raise AirflowFailException("synthetic source page failure")
            return payload(page=kwargs["page_no"], total=total)["payloadJson"]

        def snapshot(pending=False, committed=False):
            factory = (
                partially_applied
                if committed and scenario in {"partial", "partial_lost", "partial_pending", "malformed_partial"}
                else applied
                if committed
                else state
            )
            data = factory(producerRunKey=evidence["producer"], totalCount=total,
                expectedPageCount=pages, sourcePayloadCount=pages, processedPayloadCount=pages - int(pending),
                partiallyProcessedPayloadCount=0, pendingPayloadCount=int(pending))
            if scenario in {"empty", "blocked"} and committed:
                data.update(runStatus="BLOCKED", relationPublicationStatus="BLOCKED")
                data.update(dict.fromkeys(("addedRelationCount", "updatedRelationCount", "deactivatedRelationCount")))
            if scenario == "blocked" and committed:
                data.update(acceptedRelationPairCount=0, finalDeferredRelationItemCount=total)
            if scenario == "malformed_partial" and committed:
                data["deactivatedRelationCount"] = 1
            if scenario == "terminal_incomplete" and committed:
                data.update(runStatus="INCOMPLETE", relationPublicationStatus="WAITING_FOR_RUN")
                data.update(dict.fromkeys(backend.FINAL_COUNTS))
            if scenario == "partial_pending" and (pending or committed):
                data["runRevision"] = 9 if committed else 8
            return data

        def post(url, **kwargs):
            body = kwargs["json"]
            if url.endswith("/sync-runs"):
                evidence["producer"] = body["producerRunKey"]
                return response(
                    {"syncRunId": 12, "producerRunKey": body["producerRunKey"], "previousAppliedRunId": None}
                )
            if url.endswith("/ingest"):
                evidence["ingests"].append(copy.deepcopy(body))
                if (scenario == "first_failed" and body["pageNo"] == 1) or (
                    scenario == "remaining_failed" and body["pageNo"] == 2
                ):
                    return response({}, 409)
                return response(ingest_result(body))
            if url.endswith("/completion"):
                evidence["completions"].append(copy.deepcopy(body))
                if scenario in {"completion_lost", "partial_lost"} and len(evidence["completions"]) == 1:
                    raise requests.Timeout("synthetic response lost after commit")
                if scenario == "completion_rate_limited":
                    return response({}, 429)
                if scenario == "completion_conflict":
                    return response({}, 409)
                if scenario == "completion_pending":
                    return response(snapshot(pending=True))
                if scenario == "partial_pending" and len(evidence["completions"]) == 1:
                    return response(snapshot(pending=True))
                return response(snapshot(committed=True))
            raise AssertionError("Unexpected synthetic POST")

        def get(url, **kwargs):
            if not url.endswith("/sync-runs/12"):
                raise AssertionError("Unexpected synthetic GET")
            evidence["gets"] += 1
            if scenario == "missing_after_delivery":
                return response({**snapshot(), "sourcePayloadCount": pages - 1,
                    "processedPayloadCount": pages - 1, "missingPageCount": 1})
            if scenario == "failed_after_delivery":
                return response({**snapshot(), "processedPayloadCount": pages - 1, "failedPayloadCount": 1})
            return response(
                snapshot(pending=scenario in {"pending", "timeout"} and evidence["gets"] == 1 or scenario == "timeout")
            )

        timeouts = {name: self.dag.task_dict[name].timeout for name in (READY, COMPLETE)}
        if scenario == "timeout":
            self.dag.task_dict[READY].timeout = 0
        if scenario == "completion_pending":
            self.dag.task_dict[COMPLETE].timeout = 0
        # 계획 생산자 자체가 실패할 때 mapping skip이 join 성공을 만들지 않는지 검산한다.
        plan_failure = (
            patch.object(
                runtime, "build_remaining_page_plans", side_effect=AirflowFailException("synthetic page plan failure")
            )
            if scenario == "plan_failed"
            else nullcontext()
        )
        try:
            with (
                patch.dict(os.environ, ENV),
                patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page", side_effect=source),
                patch.object(requests, "post", side_effect=post),
                patch.object(requests, "get", side_effect=get),
                plan_failure,
                patch.object(runtime, "log_pipeline_event", wraps=runtime.log_pipeline_event) as events,
            ):
                run = self.dag.test(logical_date=pendulum.now("UTC").add(microseconds=int(uuid4().hex[:5], 16)))
                evidence["terminal_events"] = [{"event": call.args[1].value, "message": call.args[2],
                    "level": call.kwargs["level"], "extra": call.kwargs["context"].to_log_extra()}
                    for call in events.call_args_list]
        finally:
            for name, timeout in timeouts.items():
                self.dag.task_dict[name].timeout = timeout
        with settings.Session() as session:
            states = {(ti.task_id, ti.map_index): ti.state for ti in session.scalars(select(TaskInstance).where(
                TaskInstance.dag_id == self.dag.dag_id, TaskInstance.run_id == run.run_id))}
            values = {
                (row.task_id, row.key, row.map_index): json.loads(row.value)
                if isinstance(row.value, str)
                else row.value
                for row in session.scalars(
                    select(XComModel).where(XComModel.dag_id == self.dag.dag_id, XComModel.run_id == run.run_id)
                )
            }
        if str(run.state) == "failed":
            self.assertEqual(evidence["terminal_events"], [])
            self.assertNotIn((COMPLETE, "return_value", -1), values)
        return str(run.state), states, values, evidence

    def test_pending_completion_reschedules_to_partial_with_fixed_revision(self):
        status, states, values, evidence = self.run_scenario("partial_pending")
        self.assertEqual(status, "success")
        self.assertEqual(states[(COMPLETE, -1)], "success")
        self.assertEqual(values[(READY, "return_value", -1)], {"syncRunId": 12, "expectedRunRevision": 7})
        result = values[(COMPLETE, "return_value", -1)]
        self.assertEqual(len(result), 10)
        self.assertEqual((result["runStatus"], result["completionOutcome"], result["finalDeferredRelationItemCount"]),
            ("PARTIALLY_APPLIED", "PARTIAL", 1))
        self.assertEqual(evidence["completions"], [{"expectedRunRevision": 7}] * 2)
        self.assertEqual(evidence["gets"], 1)
        self.assertEqual(evidence["source_pages"], [1, 2])
        self.assertEqual(len(evidence["terminal_events"]), 1)
        self.assertEqual(evidence["terminal_events"][0]["level"], logging.WARNING)
        self.assertEqual(evidence["terminal_events"][0]["extra"]["status"], "PARTIAL")

    def test_partial_single_and_multiple_pages_succeed_with_warning_and_exact_xcom(self):
        for total in (1, 3):
            with self.subTest(total=total):
                status, states, values, evidence = self.run_scenario("partial", total=total)
                self.assertEqual(status, "success")
                self.assertEqual(states[(COMPLETE, -1)], "success")
                result = values[(COMPLETE, "return_value", -1)]
                self.assertEqual(result, {"syncRunId": 12, "runStatus": "PARTIALLY_APPLIED",
                    "relationPublicationStatus": "PARTIALLY_COMMITTED", "completionOutcome": "PARTIAL",
                    **dict.fromkeys(backend.FINAL_COUNTS, 0), "finalDeferredRelationItemCount": 1})
                self.assertEqual(evidence["terminal_events"], [{"event": "INDUSTRY_SYNC_COMPLETED",
                    "message": "industry_sync_partial", "level": logging.WARNING, "extra": {
                        "operation": "getIndstrytyBaseLawrgltInfoList", "requestKey": "industry-sync:12",
                        "status": "PARTIAL", "finalDeferredRelationItemCount": 1}}])
                self.assertEqual(evidence["source_pages"], [1] if total == 1 else [1, 2])
                self.assertEqual(evidence["completions"], [{"expectedRunRevision": 7}])
                if total == 1:
                    self.assertEqual(states[(REST, -1)], "skipped")

    def test_partial_response_loss_retries_without_new_fetch_or_rebase(self):
        status, _, values, evidence = self.run_scenario("partial_lost")
        self.assertEqual(status, "success")
        self.assertEqual(values[(COMPLETE, "return_value", -1)]["completionOutcome"], "PARTIAL")
        self.assertEqual(evidence["completions"], [{"expectedRunRevision": 7}] * 2)
        self.assertEqual(evidence["gets"], 1)
        self.assertEqual(evidence["source_pages"], [1, 2])
        self.assertEqual(len(evidence["terminal_events"]), 1)

    def test_blocked_invalid_partial_incomplete_and_conflict_do_not_succeed(self):
        for scenario in ("blocked", "malformed_partial", "terminal_incomplete", "completion_conflict"):
            with self.subTest(scenario=scenario):
                status, states, _, evidence = self.run_scenario(scenario)
                self.assertEqual(status, "failed")
                self.assertEqual(states[(COMPLETE, -1)], "failed")
                self.assertEqual(evidence["completions"], [{"expectedRunRevision": 7}])
                self.assertEqual(evidence["gets"], 1)

    def test_backend_failed_page_after_delivery_cannot_complete(self):
        status, states, _, evidence = self.run_scenario("failed_after_delivery")
        self.assertEqual(status, "failed")
        self.assertEqual(states[(READY, -1)], "failed")
        self.assertEqual(evidence["completions"], [])

    def test_one_page_zero_mapping_still_completes(self):
        status, states, values, evidence = self.run_scenario("single", total=1)
        self.assertEqual(status, "success")
        self.assertEqual(states[(REST, -1)], "skipped")
        self.assertEqual(states[(POST_REST, -1)], "skipped")
        self.assertEqual(states[(JOIN, -1)], "success")
        self.assertEqual(values[(COMPLETE, "return_value", -1)]["runStatus"], "APPLIED")
        self.assertEqual(values[(COMPLETE, "return_value", -1)]["completionOutcome"], "FULL")
        self.assertEqual(evidence["terminal_events"][0]["extra"]["status"], "FULL")
        self.assertEqual(evidence["terminal_events"][0]["level"], logging.INFO)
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
                if scenario == "plan_failed":
                    self.assertEqual(evidence["source_pages"], [1])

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
