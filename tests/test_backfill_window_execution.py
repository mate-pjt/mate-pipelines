import json
import subprocess
import sys
import unittest
from copy import deepcopy
from dataclasses import FrozenInstanceError, asdict, replace
from datetime import datetime
from unittest.mock import Mock, patch

import requests
from mate_pipelines.backend.client import BackendCollectionRunError, BackendIngestionError
from mate_pipelines.backfill.coverage import CoverageInvalidError, CoverageReadinessTimeout
from mate_pipelines.backfill.page_runtime import BackfillRuntime, get_backfill_total_count
from mate_pipelines.backfill.planning import KST, SUPPORTED_GROUPS, PlanningLimits, plan_date_range, plan_range
from mate_pipelines.backfill.window_execution import (
    WindowExecutionError,
    WindowExecutionLimits,
    collect_prepared_window,
    collect_window,
    finalize_window,
    prepare_window,
)
from mate_pipelines.nara.client import NaraApiError
from mate_pipelines.nara.payloads import BidNoticePayloadError


class BackfillWindowExecutionTests(unittest.TestCase):
    def setUp(self):
        self.options = dict(
            request_id=85, attempt_id=1, page_size=2, limits=PlanningLimits(3, 1, 999, 10),
            eligible_end_exclusive=datetime(2026, 9, 10, tzinfo=KST),
        )
        self.plan = plan_date_range("2026-09-01", "2026-09-02", **self.options)
        self.window = self.plan.windows[0]
        self.runtime = BackfillRuntime(
            "http://backend.test", {group.source_operation: f"http://source.test/{group.source_operation}"
                                    for group in self.plan.groups}, "dummy-source-key", "dummy-backend-token",
        )
        self.limits = WindowExecutionLimits(100, 100)
        self.claim = Mock()
        self.source_calls = []
        self.delivered = []
        self.created = []
        self.completed = []
        self.total_count = 5
        self.raw_override = None
        self.create_override = None
        self.fail_delivery_page = None
        self.delivery_failure = None
        self.readiness_status = "PENDING"
        self.get_patch = patch("mate_pipelines.nara.client.requests.get", side_effect=self.get)
        self.post_patch = patch("mate_pipelines.backend.client.requests.post", side_effect=self.post)
        self.get_mock = self.get_patch.start()
        self.post_mock = self.post_patch.start()
        self.addCleanup(self.get_patch.stop)
        self.addCleanup(self.post_patch.stop)

    def response(self, payload, status=200):
        return Mock(status_code=status, json=Mock(return_value=payload))

    def test_bound_page_adds_owner_only_to_ingress_and_legacy_still_omits_it(self):
        from mate_pipelines.backfill.page_runtime import sync_window_page
        self.select_one_group()
        owner = {"attemptId": "3", "claimKey": "773fc5e1-6615-5fb7-bc5d-c2778f5386dc", "generation": "1"}
        for supplied in (owner, None):
            sync_window_page(plan=self.plan, window=self.window, group=self.plan.groups[0], page_no=1,
                collection_run_id=101, runtime=self.runtime, assert_claim_active=lambda: None,
                range_ownership=supplied)
            sent = self.post_mock.call_args.kwargs["json"]
            self.assertEqual(sent.get("rangeOwnership"), supplied)
            self.assertNotIn("rangeOwnership", self.get_mock.call_args.kwargs["params"])

    def select_one_group(self):
        self.plan = plan_date_range("2026-09-01", "2026-09-02", **self.options, groups=SUPPORTED_GROUPS[:1])
        self.window = self.plan.windows[0]

    def get(self, url, **kwargs):
        if url.endswith("/readiness"):
            coverage = self.coverage()
            pending = self.readiness_status == "PENDING"
            pages = sum(group["receivedPageCount"] for group in coverage["groups"])
            return self.response({"data": {
                "collectionRunId": 101, "operation": "BID_NOTICE_LIST", "coverage": coverage,
                "readyToComplete": not pending, "sourcePayloadCount": pages,
                "processedPayloadCount": 0 if pending else pages, "pendingPayloadCount": pages if pending else 0,
                "partiallyProcessedPayloadCount": 0, "failedPayloadCount": 0, "failedItemCount": 0,
                "itemCount": 0,
            }, "isSuccess": True})
        params = kwargs["params"]
        count = self.total_count(params) if callable(self.total_count) else self.total_count
        raw = self.raw_override(params) if callable(self.raw_override) else self.raw_override
        if raw is None:
            first = (params["pageNo"] - 1) * params["numOfRows"]
            raw = {"response": {"header": {"resultCode": "00"}, "body": {
                "pageNo": params["pageNo"], "numOfRows": params["numOfRows"], "totalCount": count,
                "items": [{"bidNtceNo": f"fixture-{index}", "bidNtceOrd": "000"}
                          for index in range(first, min(first + params["numOfRows"], count))],
            }}}
        self.source_calls.append({"url": url, "params": deepcopy(params), "raw": raw, "timeout": kwargs["timeout"]})
        return self.response(raw)

    def post(self, url, **kwargs):
        if url.endswith("/collection-runs"):
            request = kwargs["json"]
            self.created.append(deepcopy(request))
            response = {"collectionRunId": 101, "collectionRunKey": request["collectionRunKey"],
                        "coveragePlan": deepcopy(request["coverage"])}
            if self.create_override:
                response = self.create_override(response)
            return self.response({"isSuccess": True, "data": response})
        if url.endswith("/source-payloads"):
            payload = kwargs["json"]
            self.delivered.append(payload)
            if payload["requestParams"]["pageNo"] == self.fail_delivery_page:
                self.fail_delivery_page = None
                raise requests.Timeout()
            if self.delivery_failure:
                return self.response({}, status=self.delivery_failure)
            return self.response({"isSuccess": True, "data": {
                "status": "RECEIVED", "requestKey": payload["requestKey"],
            }})
        if url.endswith("/complete"):
            self.completed.append(url)
            return self.response({"isSuccess": True, "data": {
                "collectionRunId": 101, "operation": "BID_NOTICE_LIST", "operationStatus": "COMPLETED",
                "runStatus": "COMPLETED", "duplicate": False, "coverage": self.coverage(persisted=True),
                "totalNoticeCount": 0, "hasRowsCount": 0, "noRowsCount": 0, "failedCount": 0,
            }})
        raise AssertionError("Unexpected Backend endpoint")

    def coverage(self, persisted=False):
        verified = self.readiness_status == "VERIFIED"
        return {
            "status": self.readiness_status,
            "queryProof": "COMPLETE" if verified else "PENDING",
            "normalization": "COMPLETE" if verified else "PENDING",
            "reason": None,
            "checkedAt": "2026-09-03T00:00:00Z",
            "verifiedAt": "2026-09-03T00:00:00Z" if persisted else None,
            "groups": [
                {
                    "sourceOperation": group.source_operation,
                    "queryType": group.query_type,
                    "queryProof": "COMPLETE" if verified else "PENDING",
                    "normalization": "COMPLETE" if verified else "PENDING",
                    "reason": None,
                    "totalCount": self.total_count if verified else None,
                    "expectedPageCount": len(self.plan.page_numbers(self.total_count)) if verified else None,
                    "receivedPageCount": len(self.plan.page_numbers(self.total_count)) if verified else 0,
                }
                for group in self.plan.groups
            ],
        }

    def collect(self):
        return collect_window(plan=self.plan, window=self.window, runtime=self.runtime,
                              limits=self.limits, assert_claim_active=self.claim)

    def finalize(self, delivery, poll_number=1, max_polls=3):
        return finalize_window(delivery, plan=self.plan, window=self.window, runtime=self.runtime,
                               poll_number=poll_number, max_polls=max_polls, assert_claim_active=self.claim)

    def prepare(self):
        return prepare_window(plan=self.plan, window=self.window, runtime=self.runtime,
                              limits=self.limits, assert_claim_active=self.claim)

    def collect_prepared(self, prepared):
        return collect_prepared_window(prepared, plan=self.plan, window=self.window, runtime=self.runtime,
                                       limits=self.limits, assert_claim_active=self.claim)

    def test_prepare_returns_small_immutable_context_without_source_calls_or_secrets(self):
        prepared = self.prepare()
        self.assertEqual(prepared.collection_run_id, 101)
        self.assertEqual(prepared.window, self.window)
        self.assertEqual(prepared.groups, self.plan.groups)
        self.assertEqual(len(self.created), 1)
        self.assertEqual(self.source_calls, [])
        self.assertEqual(self.delivered, [])
        self.assertEqual(self.completed, [])
        with self.assertRaises(FrozenInstanceError):
            prepared.collection_run_id = 102
        serialized = json.dumps(asdict(prepared), default=str)
        self.assertLess(len(serialized), 2500)
        for excluded in ("dummy-", "payloadJson", "http://", "service_key", "auth_token"):
            self.assertNotIn(excluded, serialized)

    def test_prepared_run_context_survives_mid_collection_failure_and_retry_never_creates_run(self):
        self.select_one_group()
        self.total_count = 3
        prepared = self.prepare()
        snapshot = asdict(prepared)
        self.fail_delivery_page = 2
        with self.assertRaises(BackendIngestionError):
            self.collect_prepared(prepared)
        self.assertEqual(prepared.collection_run_id, 101)
        self.assertEqual(asdict(prepared), snapshot)
        self.assertEqual(len(self.created), 1)
        result = self.collect_prepared(prepared)
        self.assertEqual(result.collection_run_id, prepared.collection_run_id)
        self.assertEqual(len(self.created), 1)
        self.assertEqual([item["requestKey"] for item in self.delivered[:2]],
                         [item["requestKey"] for item in self.delivered[2:]])

    def test_prepared_context_rejects_mixed_window_plan_or_limits_before_source_calls(self):
        prepared = self.prepare()
        for change in ({"window": self.plan.windows[1]}, {"request_key": "other-request"},
                       {"attempt_key": "other-attempt"}, {"groups": self.plan.groups[:1]},
                       {"page_size": 3}, {"max_pages_per_group": 11},
                       {"limits": WindowExecutionLimits(99, 100)},
                       {"collection_run_id": True}, {"collection_run_id": 0}):
            with self.subTest(fields=tuple(change)), self.assertRaises(ValueError):
                self.collect_prepared(replace(prepared, **change))
        self.window = self.plan.windows[1]
        with self.assertRaises(ValueError):
            self.collect_prepared(prepared)
        self.assertEqual(len(self.created), 1)
        self.assertEqual(self.source_calls, [])
        self.assertEqual(self.delivered, [])

    def test_all_six_groups_deliver_all_pages_with_compact_summary(self):
        result = self.collect()
        self.assertEqual(len(self.created), 1)
        self.assertEqual(len(self.source_calls), 18)
        self.assertEqual(len(self.delivered), 18)
        self.assertEqual([call["params"]["pageNo"] for call in self.source_calls[:6]], [1] * 6)
        self.assertEqual([(group.page_count, group.total_count) for group in result.groups], [(3, 5)] * 6)
        self.assertEqual(len({payload["requestKey"] for payload in self.delivered}), 18)
        for source, delivered in zip(self.source_calls, self.delivered, strict=True):
            self.assertIs(source["raw"], delivered["payloadJson"])
            self.assertEqual(delivered["collectionRunId"], 101)
            self.assertEqual(delivered["collectionOperation"], "BID_NOTICE_LIST")
            self.assertNotIn("serviceKey", delivered["requestParams"])
        serialized = json.dumps(asdict(result))
        self.assertNotIn("payloadJson", serialized)
        self.assertNotIn("fixture-", serialized)
        self.assertNotIn("dummy-", serialized)
        self.assertLess(len(serialized), 2000)
        self.assertEqual(self.completed, [])

    def test_subset_and_partial_window_never_expand_to_other_targets(self):
        self.plan = plan_range(datetime(2026, 9, 1, 23, 59, tzinfo=KST),
                               datetime(2026, 9, 2, 0, 1, tzinfo=KST),
                               **self.options, groups=SUPPORTED_GROUPS[3:4])
        self.window = self.plan.windows[0]
        self.total_count = 0
        self.collect()
        self.assertEqual(len(self.source_calls), 1)
        params = self.source_calls[0]["params"]
        self.assertEqual((params["inqryBgnDt"], params["inqryEndDt"], params["inqryDiv"]),
                         ("202609012359", "202609012359", "3"))
        self.assertTrue(self.source_calls[0]["url"].endswith(SUPPORTED_GROUPS[3].source_operation))

    def test_missing_or_mismatched_create_plan_stops_before_any_source_call(self):
        for override in (lambda value: {"collectionRunId": 101},
                         lambda value: value | {"coveragePlan": value["coveragePlan"] | {"pageSize": 3}}):
            self.create_override = override
            with self.assertRaises(BackendCollectionRunError):
                self.collect()
            self.assertEqual(self.source_calls, [])
            self.assertEqual(self.delivered, [])

    def test_first_page_aggregate_overflow_stops_immediately_after_preserving_raw(self):
        for total, limits in ((19, WindowExecutionLimits(100, 18)),
                              (5, WindowExecutionLimits(7, 100))):
            self.total_count, self.limits = total, limits
            with self.assertRaisesRegex(WindowExecutionError, "aggregate"):
                self.collect()
            self.assertEqual(len(self.source_calls), 1)
            self.assertIs(self.delivered[0]["payloadJson"], self.source_calls[0]["raw"])
            self.source_calls.clear()
            self.delivered.clear()

    def test_sum_across_groups_and_group_page_limit_stop_remaining_calls(self):
        self.total_count = 12
        self.limits = WindowExecutionLimits(100, 20)
        with self.assertRaises(WindowExecutionError):
            self.collect()
        self.assertEqual(len(self.source_calls), 2)
        self.select_one_group()
        self.plan = replace(self.plan, limits=replace(self.plan.limits, max_pages_per_group=2))
        with self.assertRaises(WindowExecutionError):
            self.collect()
        self.assertEqual(len(self.source_calls), 3)

    def test_impossible_limits_and_foreign_windows_fail_before_create(self):
        for pages, items in ((60_001, 100), (100, 100_001), (True, 100), (100, 0)):
            with self.assertRaises(ValueError):
                WindowExecutionLimits(pages, items)
        self.limits = WindowExecutionLimits(5, 100)
        with self.assertRaises(ValueError):
            self.collect()
        self.limits = WindowExecutionLimits(100, 100)
        self.window = replace(self.window, run_key="foreign")
        with self.assertRaises(ValueError):
            self.collect()
        self.assertEqual(self.created, [])

    def test_no_data_03_header_is_preserved_without_manufacturing_body(self):
        self.select_one_group()
        self.raw_override = {"response": {"header": {"resultCode": "03"}}}
        result = self.collect()
        self.assertEqual(result.groups[0].total_count, 0)
        self.assertEqual(result.groups[0].page_count, 1)
        self.assertIs(self.delivered[0]["payloadJson"], self.raw_override)
        self.assertNotIn("body", self.raw_override["response"])
        self.readiness_status = "INVALID"
        with self.assertRaises(CoverageInvalidError):
            self.finalize(result)
        self.assertEqual(self.completed, [])

    def test_malformed_00_body_is_preserved_before_page_contract_failure(self):
        self.raw_override = {"response": {"header": {"resultCode": "00"}, "body": {"totalCount": "bad"}}}
        with self.assertRaises(BidNoticePayloadError):
            self.collect()
        self.assertEqual(len(self.source_calls), 1)
        self.assertIs(self.delivered[0]["payloadJson"], self.raw_override)

    def test_integer_string_count_collects_page_two_without_changing_raw_string(self):
        self.select_one_group()
        self.plan = replace(self.plan, page_size=1)
        self.raw_override = lambda params: {"response": {"header": {"resultCode": "00"}, "body": {
            "pageNo": str(params["pageNo"]), "numOfRows": "1", "totalCount": "2",
            "items": [{"bidNtceNo": f"fixture-{params['pageNo']}", "bidNtceOrd": "000"}],
        }}}
        result = self.collect()
        self.assertEqual((result.groups[0].page_count, result.groups[0].total_count), (2, 2))
        self.assertEqual([call["params"]["pageNo"] for call in self.source_calls], [1, 2])
        self.assertEqual(len(self.delivered), 2)
        for delivered, source in zip(self.delivered, self.source_calls, strict=True):
            self.assertIs(delivered["payloadJson"], source["raw"])
            self.assertEqual(delivered["payloadJson"]["response"]["body"]["totalCount"], "2")

    def test_invalid_numeric_count_is_preserved_then_rejected_without_more_calls(self):
        self.select_one_group()
        for value in (True, False, 1.0, -1, None, "", "-1", "+1", "01", " 1", "1 ",
                      "1.0", "1e2", "１２", "2147483648", 2_147_483_648, "9" * 10_000):
            self.raw_override = {"response": {"header": {"resultCode": "00"}, "body": {"totalCount": value}}}
            previous = len(self.delivered)
            with self.subTest(value_type=type(value).__name__), self.assertRaises(BidNoticePayloadError):
                self.collect()
            self.assertEqual(len(self.delivered), previous + 1)
            self.assertIs(self.delivered[-1]["payloadJson"], self.raw_override)
        self.assertEqual(len(self.source_calls), len(self.delivered))

    def test_bounded_numeric_parser_matches_backend_integer_range(self):
        for value, expected in ((0, 0), ("0", 0), ("2", 2), ("2147483647", 2_147_483_647),
                                (2_147_483_647, 2_147_483_647)):
            self.assertEqual(get_backfill_total_count({"response": {
                "header": {"resultCode": "00"}, "body": {"totalCount": value},
            }}), expected)

    def test_missing_00_body_or_count_is_preserved_and_never_means_zero(self):
        self.select_one_group()
        for response in ({"header": {"resultCode": "00"}},
                         {"header": {"resultCode": "00"}, "body": {}},
                         {"header": {"resultCode": "00"}, "body": None}):
            self.raw_override = {"response": response}
            with self.assertRaises(BidNoticePayloadError):
                self.collect()
            self.assertIs(self.delivered[-1]["payloadJson"], self.raw_override)

    def test_no_data_empty_representations_preserve_raw_and_positive_count_or_rows_fail(self):
        self.select_one_group()
        for body in (None, "", [], {}, {"totalCount": "0", "items": []},
                     {"totalCount": 0, "items": {"item": []}}, {"items": {"item": ""}}):
            self.raw_override = {"response": {"header": {"resultCode": "03"}, "body": body}}
            self.assertEqual(self.collect().groups[0].total_count, 0)
            self.assertIs(self.delivered[-1]["payloadJson"], self.raw_override)
        for body in ({"totalCount": "2"}, {"totalCount": 1}, {"totalCount": "bad"},
                     {"items": [{"bidNtceNo": "unexpected"}]}, {"items": {"item": {}}},
                     {"items": {"item": None}}):
            self.raw_override = {"response": {"header": {"resultCode": "03"}, "body": body}}
            previous = len(self.delivered)
            with self.assertRaises(BidNoticePayloadError):
                self.collect()
            self.assertEqual(len(self.delivered), previous + 1)
            self.assertIs(self.delivered[-1]["payloadJson"], self.raw_override)

    def test_existing_header_error_boundary_cannot_return_original_for_delivery(self):
        self.raw_override = {"response": {"body": {"totalCount": 0}}}
        with self.assertRaises(NaraApiError):
            self.collect()
        self.assertEqual(len(self.source_calls), 1)
        self.assertEqual(self.delivered, [])
        self.assertEqual(self.completed, [])

    def test_delivery_timeout_retry_uses_same_run_and_page_keys(self):
        self.select_one_group()
        self.total_count = 3
        self.fail_delivery_page = 2
        with self.assertRaises(BackendIngestionError) as failure:
            self.collect()
        self.assertTrue(failure.exception.retryable)
        result = self.collect()
        self.assertEqual(result.groups[0].page_count, 2)
        self.assertEqual(self.created[0]["collectionRunKey"], self.created[1]["collectionRunKey"])
        self.assertEqual([item["requestKey"] for item in self.delivered[:2]],
                         [item["requestKey"] for item in self.delivered[2:]])

    def test_changed_retry_payload_conflict_never_replaces_page_key(self):
        self.select_one_group()
        self.total_count = 3
        self.fail_delivery_page = 1
        with self.assertRaises(BackendIngestionError):
            self.collect()
        original_key = self.delivered[0]["requestKey"]
        self.total_count = 4
        self.delivery_failure = 409
        with self.assertRaises(BackendIngestionError) as failure:
            self.collect()
        self.assertFalse(failure.exception.retryable)
        self.assertEqual(self.delivered[-1]["requestKey"], original_key)
        self.assertNotEqual(self.delivered[0]["payloadJson"], self.delivered[-1]["payloadJson"])
        self.assertEqual(self.completed, [])

    def test_page_total_drift_preserves_current_raw_and_stops(self):
        self.select_one_group()
        self.total_count = lambda params: 5 if params["pageNo"] == 1 else 6
        with self.assertRaisesRegex(WindowExecutionError, "changed"):
            self.collect()
        self.assertEqual(len(self.delivered), 2)
        self.assertEqual(self.delivered[-1]["payloadJson"]["response"]["body"]["totalCount"], 6)

    def test_local_claim_denial_stops_next_call_but_does_not_claim_inflight_fencing(self):
        for checks, source_count in (([RuntimeError("claim denied")], 0),
                                     ([None, RuntimeError("claim expired")], 0),
                                     ([None, None, RuntimeError("claim expired")], 1)):
            self.claim.side_effect = checks
            with self.assertRaisesRegex(RuntimeError, "claim"):
                self.collect()
            self.assertEqual(len(self.source_calls), source_count)
            self.assertEqual(self.delivered, [])

    def test_delivered_pages_wait_for_backend_and_require_persisted_completion(self):
        result = self.collect()
        self.assertEqual(self.finalize(result)["status"], "PENDING")
        self.assertEqual(self.completed, [])
        with self.assertRaises(CoverageReadinessTimeout):
            self.finalize(result, poll_number=3)
        self.readiness_status = "VERIFIED"
        self.assertEqual(self.finalize(result, poll_number=2)["status"], "COMPLETED")
        self.assertEqual(len(self.completed), 1)

    def test_orchestration_import_does_not_load_airflow_or_requests(self):
        output = subprocess.check_output([  # noqa: S603 -- 현재 인터프리터로 고정 코드만 실행한다.
            sys.executable, "-c",
            "import sys; import mate_pipelines.backfill.window_execution; "
            "assert 'requests' not in sys.modules; assert 'airflow' not in sys.modules; print('lightweight')",
        ], text=True)
        self.assertEqual(output.strip(), "lightweight")


if __name__ == "__main__":
    unittest.main()
