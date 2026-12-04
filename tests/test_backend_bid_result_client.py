import unittest
from unittest.mock import patch

from mate_pipelines.backend.bid_result_client import (
    BackendBidResultError,
    create_bid_result_detail_targets,
    create_bid_result_recheck_run,
    fetch_bid_result_readiness,
    fetch_unresolved_bid_result_targets,
    ingest_bid_result_source_payload,
    report_bid_result_target_failure,
    validate_bid_result_complete,
)


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code

    def json(self):
        return self.payload


def wrapped(data):
    return {"isSuccess": True, "data": data}


def summary_target(**overrides):
    value = {
        "targetId": 55,
        "bidNoticeId": 77,
        "bidNtceNo": "20260811001",
        "bidNtceOrd": "00",
        "businessType": "GOODS",
        "sourceOperation": "GET_OPENG_RESULT_LIST_INFO_THNG",
        "phase": "OPENING_RESULT",
        "baseOpenAt": "2026-08-11T10:00:00+09:00",
        "nextCheckAt": "2026-08-11T10:05:00+09:00",
        "requestKey": "BID_RESULT:summary:20260811001:00",
    }
    value.update(overrides)
    return value


def recheck_response(**overrides):
    value = {
        "collectionRunId": 101,
        "collectionRunKey": "bid-result-recheck:key",
        "operation": "BID_RESULT",
        "runStatus": "RUNNING",
        "operationStatus": "PENDING",
        "selectedTargetCount": 1,
        "selectedRecheckStateCount": 1,
        "targets": [summary_target()],
        "duplicate": False,
    }
    value.update(overrides)
    return wrapped(value)


def unresolved_target(**overrides):
    value = {
        "targetId": 80,
        "targetBinding": "RESULT",
        "sourceOperation": "GET_OPENG_RESULT_LIST_INFO_OPENG_COMPT",
        "businessType": "GOODS",
        "bidNoticeId": 77,
        "bidNtceNo": "20260811001",
        "bidNtceOrd": "00",
        "bidResultId": 90,
        "bidClsfcNo": "46",
        "rbidNo": "07",
        "directRequestKey": "BID_RESULT:participant:20260811001:00:46:07",
    }
    value.update(overrides)
    return value


def target_counts(selected=0, pending=0, received=0, no_data=0, external=0, deleted=0):
    return {
        "selectedTargetCount": selected,
        "pendingTargetCount": pending,
        "sourcePayloadReceivedTargetCount": received,
        "noDataTargetCount": no_data,
        "externalCallFailedTargetCount": external,
        "noticeDeletedTargetCount": deleted,
    }


def phase_summary(targets=None, payload_count=0, pending_payloads=0):
    return {
        "targets": targets or target_counts(),
        "payloads": {
            "sourcePayloadCount": payload_count,
            "pendingPayloadCount": pending_payloads,
            "processedPayloadCount": payload_count - pending_payloads,
            "partiallyProcessedPayloadCount": 0,
            "failedPayloadCount": 0,
        },
    }


class BackendBidResultClientTests(unittest.TestCase):
    @patch("mate_pipelines.backend.bid_result_client.requests.post")
    def test_recheck_request_and_snapshot_contract_are_exact(self, post):
        post.return_value = FakeResponse(recheck_response())
        result = create_bid_result_recheck_run(
            "http://backend/recheck", collection_run_key="bid-result-recheck:key",
            window_start="start", window_end="end", limit=100,
            timeout_seconds=7, auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
        )
        self.assertEqual(result["targets"][0]["directRequestKey"], summary_target()["requestKey"])
        post.assert_called_once_with(
            "http://backend/recheck",
            timeout=7,
            json={
                "collectionRunKey": "bid-result-recheck:key",
                "windowStart": "start",
                "windowEnd": "end",
                "limit": 100,
            },
            headers={"Accept": "application/json", "Content-Type": "application/json", "Authorization": "Bearer token"},
        )

    @patch("mate_pipelines.backend.bid_result_client.requests.post")
    def test_zero_target_snapshot_is_valid_and_keeps_collection_run(self, post):
        post.return_value = FakeResponse(
            recheck_response(selectedTargetCount=0, selectedRecheckStateCount=0, targets=[])
        )
        result = create_bid_result_recheck_run(
            "http://backend/recheck", collection_run_key="bid-result-recheck:key",
            window_start="start", window_end="end", limit=100,
            timeout_seconds=7, auth_token=None,
        )
        self.assertEqual(result["collectionRunId"], 101)
        self.assertEqual(result["targets"], [])

    @patch("mate_pipelines.backend.bid_result_client.requests.post")
    def test_recheck_rejects_mismatched_counts_ids_duplicates_and_source_scope(self, post):
        duplicate = summary_target(targetId=56)
        cases = (
            recheck_response(selectedTargetCount=2),
            recheck_response(collectionRunKey="wrong"),
            recheck_response(operation="BID_NOTICE"),
            recheck_response(selectedTargetCount=2, selectedRecheckStateCount=2, targets=[summary_target(), duplicate]),
            recheck_response(targets=[summary_target(businessType="SERVICE")]),
            recheck_response(targets=[summary_target(phase="UNKNOWN")]),
            recheck_response(duplicate=1),
        )
        for payload in cases:
            with self.subTest(payload=payload):
                post.return_value = FakeResponse(payload)
                with self.assertRaises(BackendBidResultError):
                    create_bid_result_recheck_run(
                        "http://backend/recheck", collection_run_key="bid-result-recheck:key",
                        window_start="start", window_end="end", limit=100,
                        timeout_seconds=7, auth_token=None,
                    )

    def test_recheck_input_rejects_bool_float_strings_and_key_boundaries(self):
        for limit in (True, 0, 101, 1.5, "100"):
            with self.subTest(limit=limit), self.assertRaises((TypeError, ValueError)):
                create_bid_result_recheck_run(
                    "http://backend/recheck", collection_run_key="key",
                    window_start="start", window_end="end", limit=limit,
                    timeout_seconds=7, auth_token=None,
                )
        for key in ("", " " * 3, "x" * 251):
            with self.subTest(key=key), self.assertRaises(ValueError):
                create_bid_result_recheck_run(
                    "http://backend/recheck", collection_run_key=key,
                    window_start="start", window_end="end", limit=1,
                    timeout_seconds=7, auth_token=None,
                )

    @patch("mate_pipelines.backend.bid_result_client.requests.get")
    def test_unresolved_result_target_preserves_multi_execution_identity(self, get):
        get.return_value = FakeResponse(wrapped({
            "collectionRunId": 101, "operation": "BID_RESULT",
            "targets": [unresolved_target()], "hasNext": False,
            "nextAfterTargetId": None,
        }))
        result = fetch_unresolved_bid_result_targets(
            "http://backend/unresolved", collection_run_id=101,
            after_target_id=None, limit=1000, timeout_seconds=7, auth_token=None,
        )
        self.assertEqual(result["targets"][0]["bidClsfcNo"], "46")
        self.assertEqual(result["targets"][0]["rbidNo"], "07")

    @patch("mate_pipelines.backend.bid_result_client.requests.get")
    def test_unresolved_input_rejects_non_integer_limit_and_cursor_before_http(self, get):
        for limit in (True, 0, 1001, 1.5, "100"):
            with self.subTest(limit=limit), self.assertRaises(ValueError):
                fetch_unresolved_bid_result_targets(
                    "http://backend/unresolved", collection_run_id=101,
                    after_target_id=None, limit=limit,
                    timeout_seconds=7, auth_token=None,
                )
        for after_target_id in (True, 0, 1.5, "1"):
            with self.subTest(after_target_id=after_target_id), self.assertRaises(ValueError):
                fetch_unresolved_bid_result_targets(
                    "http://backend/unresolved", collection_run_id=101,
                    after_target_id=after_target_id, limit=1000,
                    timeout_seconds=7, auth_token=None,
                )
        get.assert_not_called()

    @patch("mate_pipelines.backend.bid_result_client.requests.get")
    def test_unresolved_rejects_cursor_order_scope_and_binding_identity(self, get):
        base = {"collectionRunId": 101, "operation": "BID_RESULT", "hasNext": False, "nextAfterTargetId": None}
        cases = (
            {**base, "targets": [unresolved_target(targetId=10)]},
            {**base, "targets": [unresolved_target(targetBinding="NOTICE")]},
            {**base, "targets": [unresolved_target(sourceOperation="GET_SCSBID_LIST_STTUS_THNG")]},
            {**base, "targets": [unresolved_target(bidClsfcNo="")]},
            {**base, "targets": [], "hasNext": True, "nextAfterTargetId": None},
            {**base, "targets": [], "hasNext": False, "nextAfterTargetId": 80},
        )
        for payload in cases:
            with self.subTest(payload=payload):
                get.return_value = FakeResponse(wrapped(payload))
                with self.assertRaises(BackendBidResultError):
                    fetch_unresolved_bid_result_targets(
                        "http://backend/unresolved", collection_run_id=101,
                        after_target_id=10, limit=1000, timeout_seconds=7, auth_token=None,
                    )

    @patch("mate_pipelines.backend.bid_result_client.requests.post")
    def test_ingest_accepts_duplicate_response_and_rejects_key_or_count_types(self, post):
        request = {"requestKey": "stable-key"}
        response = {
            "sourcePayloadId": 1, "processingJobId": 2, "requestKey": "stable-key",
            "status": "RECEIVED", "receivedItemCount": 0, "succeededItemCount": 0,
            "failedItemCount": 0, "excludedItemCount": 0, "duplicate": True,
        }
        post.return_value = FakeResponse(wrapped(response))
        self.assertTrue(ingest_bid_result_source_payload(
            "http://backend/ingest", request_payload=request,
            timeout_seconds=7, auth_token=None,
        )["duplicate"])
        for invalid in (
            {**response, "requestKey": "wrong"},
            {**response, "status": "UNKNOWN"},
            {**response, "receivedItemCount": True},
            {**response, "failedItemCount": -1},
            {**response, "duplicate": 1},
        ):
            with self.subTest(invalid=invalid):
                post.return_value = FakeResponse(wrapped(invalid))
                with self.assertRaises(BackendBidResultError):
                    ingest_bid_result_source_payload(
                        "http://backend/ingest", request_payload=request,
                        timeout_seconds=7, auth_token=None,
                    )

    @patch("mate_pipelines.backend.bid_result_client.requests.post")
    def test_detail_snapshot_allows_zero_and_rejects_identity_mismatch(self, post):
        valid = {"collectionRunId": 101, "operation": "BID_RESULT", "selectedTargetCount": 0, "duplicate": False}
        post.return_value = FakeResponse(wrapped(valid))
        self.assertEqual(create_bid_result_detail_targets(
            "http://backend/snapshot", collection_run_id=101,
            timeout_seconds=7, auth_token=None,
        )["selectedTargetCount"], 0)
        post.return_value = FakeResponse(wrapped({**valid, "collectionRunId": 102}))
        with self.assertRaises(BackendBidResultError):
            create_bid_result_detail_targets(
                "http://backend/snapshot", collection_run_id=101,
                timeout_seconds=7, auth_token=None,
            )

    @patch("mate_pipelines.backend.bid_result_client.requests.get")
    def test_readiness_rejects_count_mismatch_and_false_ready_state(self, get):
        stage = {
            "readyToFinalizeDetailTargets": False,
            "detailTargetsFinalized": True,
            "selectedDetailTargetCount": 0,
            "summary": phase_summary(),
            "detail": phase_summary(),
        }
        base = {
            "collectionRunId": 101, "operation": "BID_RESULT",
            "sourcePayloadCount": 0, "pendingPayloadCount": 0,
            "processedPayloadCount": 0, "partiallyProcessedPayloadCount": 0,
            "failedPayloadCount": 0, "itemCount": 0, "failedItemCount": 0,
            "readyToComplete": True, "bidResultStage": stage,
        }
        get.return_value = FakeResponse(wrapped(base))
        self.assertTrue(fetch_bid_result_readiness(
            "http://backend/readiness", collection_run_id=101,
            timeout_seconds=7, auth_token=None,
        )["readyToComplete"])
        invalid = (
            {**base, "sourcePayloadCount": 1},
            {**base, "failedItemCount": 1},
            {**base, "bidResultStage": {**stage, "detailTargetsFinalized": False, "selectedDetailTargetCount": None}},
            {**base, "bidResultStage": {**stage, "detail": phase_summary(target_counts(selected=1, pending=1))}},
        )
        for payload in invalid:
            with self.subTest(payload=payload):
                get.return_value = FakeResponse(wrapped(payload))
                with self.assertRaises(BackendBidResultError):
                    fetch_bid_result_readiness(
                        "http://backend/readiness", collection_run_id=101,
                        timeout_seconds=7, auth_token=None,
                    )

    @patch("mate_pipelines.backend.bid_result_client.requests.post")
    def test_failure_report_accepts_only_sanitized_code_and_exact_target_outcome(self, post):
        request = {"errorCode": "NARA_TIMEOUT"}
        valid = {
            "collectionRunId": 101, "operation": "BID_RESULT", "targetId": 55,
            "outcome": "EXTERNAL_FAILED", "failureEventId": 9, "duplicate": False,
        }
        post.return_value = FakeResponse(wrapped(valid))
        self.assertEqual(report_bid_result_target_failure(
            "http://backend/failure", request_payload=request, target_id=55,
            collection_run_id=101, timeout_seconds=7, auth_token=None,
        )["outcome"], "EXTERNAL_FAILED")
        for code in ("", "secret value", "x\nAuthorization: token", "A" * 101):
            with self.subTest(code=code), self.assertRaises(ValueError):
                report_bid_result_target_failure(
                    "http://backend/failure", request_payload={"errorCode": code},
                    target_id=55, collection_run_id=101,
                    timeout_seconds=7, auth_token=None,
                )
        post.return_value = FakeResponse(wrapped({**valid, "targetId": 56}))
        with self.assertRaises(BackendBidResultError):
            report_bid_result_target_failure(
                "http://backend/failure", request_payload=request, target_id=55,
                collection_run_id=101, timeout_seconds=7, auth_token=None,
            )

    def test_complete_accepts_clean_zero_target_run_and_rejects_pending_or_false_completed(self):
        base_summary = {
            "selectedDetailTargetCount": 0, "sourcePayloadCount": 0,
            "processedPayloadCount": 0, "partiallyProcessedPayloadCount": 0,
            "failedPayloadCount": 0, "itemCount": 0, "failedItemCount": 0,
            "summaryTargets": target_counts(), "detailTargets": target_counts(),
        }
        base = {
            "collectionRunId": 101, "operation": "BID_RESULT",
            "operationStatus": "COMPLETED", "bidResultSummary": base_summary,
        }
        self.assertEqual(validate_bid_result_complete(base, collection_run_id=101)["operationStatus"], "COMPLETED")
        invalid = (
            {**base, "operationStatus": "PENDING"},
            {**base, "bidResultSummary": {**base_summary, "sourcePayloadCount": 1}},
            {**base, "bidResultSummary": {**base_summary, "summaryTargets": target_counts(selected=1, pending=1)}},
            {**base, "bidResultSummary": {**base_summary, "failedPayloadCount": 1, "sourcePayloadCount": 1}},
        )
        for payload in invalid:
            with self.subTest(payload=payload), self.assertRaises(BackendBidResultError):
                validate_bid_result_complete(payload, collection_run_id=101)


if __name__ == "__main__":
    unittest.main()
