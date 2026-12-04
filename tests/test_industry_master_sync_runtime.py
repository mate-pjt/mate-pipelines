import copy
import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.backend import industry_master_client as backend
from mate_pipelines.industry_master import sync_runtime as runtime
from mate_pipelines.nara.industry_payloads import collect_industry_master_source_payload
from mate_pipelines.nara.keys import build_industry_sync_page_key

from tests.test_backend_industry_master_client import response

ENV = {
    "MATE_BACKEND_BASE_URL": "http://backend.test",
    "MATE_BACKEND_INGESTION_TOKEN": "synthetic",
    "NARA_SERVICE_KEY": "synthetic",
}
CONTEXT = {
    "snapshotDate": "2026-10-07",
    "pageNo": 1,
    "numOfRows": 2,
    "producerRunKey": "producer",
    "syncRunId": 12,
    "previousAppliedRunId": None,
}


def payload(page=1, total=3, rows=2, items=None):
    count = min(rows, max(0, total - (page - 1) * rows))
    return {"source": "NARA", "operation": "getIndstrytyBaseLawrgltInfoList", "syncRunId": 12, "pageNo": page,
        "requestKey": build_industry_sync_page_key(12, page),
        "requestParams": {"pageNo": page, "numOfRows": rows, "type": "json", "snapshotDate": "2026-10-07"},
        "payloadJson": {"response": {"header": {"resultCode": "00"}, "body": {
            "pageNo": page, "numOfRows": rows, "totalCount": total,
            "items": [{"synthetic": i} for i in range(count)] if items is None else items,
        }}}, "fetchedAt": "2026-10-07T03:20:00+09:00"}


def ingest_result(source, **changes):
    return {"syncRunId": 12, "pageNo": source["pageNo"], "requestKey": source["requestKey"],
        "sourcePayloadId": source["pageNo"] + 10, "processingJobId": source["pageNo"] + 20,
        "status": "PARTIALLY_PROCESSED", "relationPublicationStatus": "WAITING_FOR_RUN", "duplicate": False,
        **dict.fromkeys(backend.INGEST_COUNTS, 0), **changes}


class IndustryRuntimeTests(unittest.TestCase):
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

    def plan(self, **params):
        return runtime.build_collection_plan(params={"snapshot_date": "", "page_no": 1, "num_of_rows": "2", **params},
            logical_date=pendulum.datetime(2026, 10, 6, 18, 20, tz="UTC"), dag_id="dag", run_id="manual__one")

    def post(self, source, receipt=None):
        with patch.object(backend.requests, "post", return_value=response(ingest_result(source))) as post:
            result = runtime.post_industry_source_payload(source, CONTEXT, receipt)
        return result, post

    def test_full_plan_and_actual_identity(self):
        plan = self.plan()
        self.assertEqual(plan["snapshotDate"], "2026-10-07")
        self.assertEqual(plan["numOfRows"], 2)
        for params in (
            {"page_no": 2},
            {"page_no": True},
            {"num_of_rows": 1.1},
            {"num_of_rows": "1000"},
            {"code": "filter"},
        ):
            with self.subTest(params=params), self.assertRaises(AirflowFailException):
                self.plan(**params)
        for run_id in (None, "", " "):
            with self.assertRaises(AirflowFailException):
                runtime.build_collection_plan(
                    params={"page_no": 1, "num_of_rows": 2}, logical_date=pendulum.now(), dag_id="dag", run_id=run_id
                )
        with self.assertRaises(AirflowFailException):
            runtime.build_collection_plan(
                params={"page_no": 1, "num_of_rows": 2}, logical_date=None, dag_id="dag", run_id="run"
            )
        self.assertEqual(
            runtime.build_collection_plan(
                params={"snapshot_date": "2026-10-07", "page_no": 1, "num_of_rows": 2},
                logical_date=None,
                dag_id="dag",
                run_id="run",
            )["snapshotDate"],
            "2026-10-07",
        )

    def test_filtered_source_is_rejected_before_registration(self):
        with (
            patch.dict(os.environ, {"NARA_INDUSTRY_MASTER_URL": "https://source.test/path?code=filter"}),
            patch.object(backend.requests, "post") as post,
        ):
            with self.assertRaises(AirflowFailException):
                self.plan()
            with self.assertRaises(AirflowFailException):
                runtime.register_industry_sync_run(CONTEXT)
        post.assert_not_called()

    def test_register_and_collect_pass_membership_and_preserve_raw(self):
        with patch.object(
            backend.requests,
            "post",
            return_value=response({"syncRunId": 12, "producerRunKey": "producer", "previousAppliedRunId": None}),
        ):
            self.assertEqual(runtime.register_industry_sync_run(CONTEXT), CONTEXT)
        raw = payload()["payloadJson"]
        with patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page", return_value=raw):
            source = runtime.collect_industry_master_page(CONTEXT)
        self.assertIs(source["payloadJson"], raw)
        self.assertEqual(source["syncRunId"], 12)
        self.assertEqual(source["requestKey"], build_industry_sync_page_key(12, 1))
        self.assertNotIn("serviceKey", source["requestParams"])
        with (
            patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page") as fetch,
            self.assertRaises(backend.IndustrySyncContractError),
        ):
            runtime.collect_industry_master_page({**CONTEXT, "syncRunId": None})
        fetch.assert_not_called()

    def test_registration_response_loss_reuses_actual_run_identity_and_full_body(self):
        import requests
        plan = self.plan()
        original = copy.deepcopy(plan)
        data = {"syncRunId": 12, "producerRunKey": plan["producerRunKey"], "previousAppliedRunId": None}
        with (
            patch.object(
                backend.requests,
                "post",
                side_effect=[requests.Timeout("private registration response"), response(data)],
            ) as post,
            patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page") as source,
        ):
            with self.assertRaises(backend.IndustrySyncContractError):
                runtime.register_industry_sync_run(plan)
            result = runtime.register_industry_sync_run(plan)
        self.assertEqual(plan, original)
        self.assertEqual(result, {**original, **data})
        self.assertEqual(len(post.call_args_list), 2)
        self.assertEqual(post.call_args_list[0], post.call_args_list[1])
        self.assertEqual(post.call_args.kwargs["json"]["producerRunKey"], original["producerRunKey"])
        source.assert_not_called()

    def test_receipts_propagate_total_run_and_last_page(self):
        source = payload()
        original = copy.deepcopy(source)
        first, post = self.post(source)
        self.assertIs(post.call_args.kwargs["json"], source)
        self.assertEqual(source, original)
        self.assertEqual(
            set(first),
            {
                "syncRunId",
                "pageNo",
                "sourcePayloadId",
                "processingJobId",
                "requestKey",
                "totalCount",
                "numOfRows",
                "expectedPageCount",
            },
        )
        plans = runtime.build_remaining_page_plans(CONTEXT, first)
        self.assertEqual(plans, [{**CONTEXT, "pageNo": 2, "expectedTotalCount": 3}])
        self.assertEqual(self.post(payload(page=2), first)[0]["totalCount"], 3)
        with self.assertRaises(AirflowFailException):
            self.post(payload(page=2, total=4), first)

    def test_mapping_limit_fails_before_allocating_or_truncating_full_plan(self):
        receipt = {
            "syncRunId": 12,
            "pageNo": 1,
            "numOfRows": 2,
            "totalCount": 2000000000,
            "expectedPageCount": 1000000000,
        }
        with (
            patch("airflow.configuration.conf.getint", return_value=1024),
            self.assertRaisesRegex(AirflowFailException, "max_map_length"),
        ):
            runtime.build_remaining_page_plans(CONTEXT, receipt)

    def test_invalid_metadata_is_preserved_before_failure(self):
        invalid = []
        for field, value in (
            ("totalCount", True),
            ("numOfRows", 1),
            ("pageNo", 2),
            ("items", None),
            ("items", {}),
            ("items", []),
        ):
            source = payload()
            source["payloadJson"]["response"]["body"][field] = value
            invalid.append(source)
        missing = payload()
        del missing["payloadJson"]["response"]["body"]["items"]
        invalid.append(missing)
        for source in invalid:
            with (
                self.subTest(source=source),
                patch.object(backend.requests, "post", return_value=response(ingest_result(source))) as post,
            ):
                with self.assertRaises(AirflowFailException):
                    runtime.post_industry_source_payload(source, CONTEXT)
                post.assert_called_once()
                self.assertIs(post.call_args.kwargs["json"], source)

    def test_explicit_zero_is_delivered_but_missing_items_is_not_empty(self):
        for items in ([], {"item": []}):
            receipt, _ = self.post(payload(total=0, items=items))
            self.assertEqual(receipt["expectedPageCount"], 1)
            self.assertEqual(runtime.build_remaining_page_plans(CONTEXT, receipt), [])
        source = payload(total=0)
        del source["payloadJson"]["response"]["body"]["items"]
        with self.assertRaises(AirflowFailException):
            self.post(source)
        with self.assertRaises(AirflowFailException):
            self.post(payload(total=0, items=""))

    def test_post_retry_reuses_exact_body_and_conflict_is_permanent(self):
        import requests

        source = payload()
        original = copy.deepcopy(source)
        with patch.object(
            backend.requests, "post", side_effect=[requests.Timeout("private"), response(ingest_result(source))]
        ) as post:
            with self.assertRaises(backend.IndustrySyncContractError):
                runtime.post_industry_source_payload(source, CONTEXT)
            runtime.post_industry_source_payload(source, CONTEXT)
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [original, original])
        with (
            patch.object(backend.requests, "post", return_value=response({"message": "private"}, 409)),
            self.assertRaises(AirflowFailException) as error,
        ):
            runtime.post_industry_source_payload(source, CONTEXT)
        self.assertNotIn("private", str(error.exception))

    def test_full_collect_defers_metadata_check_but_legacy_retains_it(self):
        raw = payload(rows=1)["payloadJson"]
        args = dict(
            nara_base_url="https://source.test",
            service_key="synthetic",
            snapshot_date="2026-10-07",
            page_no=1,
            num_of_rows=2,
            timeout_seconds=10,
        )
        with patch("mate_pipelines.nara.industry_payloads.fetch_industry_master_page", return_value=raw):
            full = collect_industry_master_source_payload(**args, sync_run_id=12)
            self.assertIs(full["payloadJson"], raw)
            from mate_pipelines.nara.industry_payloads import IndustryMasterPayloadError

            with self.assertRaises(IndustryMasterPayloadError):
                collect_industry_master_source_payload(**args)
