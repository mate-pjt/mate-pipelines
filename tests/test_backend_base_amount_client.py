import unittest
from unittest.mock import patch

from mate_pipelines.backend.base_amount_client import (
    BackendBaseAmountCollectionError,
    BackendBaseAmountRecheckError,
    BackendManualCollectionError,
    claim_base_amount_manual_request,
    complete_base_amount_collection_operation,
    complete_base_amount_recheck_operation,
    create_base_amount_recheck_run,
    report_base_amount_automatic_collection_failure,
    report_base_amount_manual_collection_failure,
)


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code

    def json(self):
        return self.payload


TARGET = {
    "bidNoticeId": 55,
    "bidNtceNo": "20260805001",
    "bidNtceOrd": "00",
    "targetType": "BASE_AMOUNT",
    "businessType": "CONSTRUCTION",
    "nextCheckAt": "2026-08-05T00:00:00+09:00",
    "requestKey": "backend-key-1",
}


def run_response(**overrides):
    payload = {
        "collectionRunId": 101,
        "collectionRunKey": "base-amount-recheck:2026-08-05T00:02:00Z",
        "runStatus": "RUNNING",
        "operationStatus": "PENDING",
        "selectedTargetCount": 1,
        "targets": [dict(TARGET)],
        "duplicate": False,
    }
    payload.update(overrides)
    return {"isSuccess": True, "data": payload}


class BackendBaseAmountClientTests(unittest.TestCase):
    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_create_recheck_run_sends_contract_and_returns_snapshot(self, post):
        post.return_value = FakeResponse(run_response())

        result = create_base_amount_recheck_run(
            "http://backend/internal/v1/nara/base-amount-recheck-runs",
            collection_run_key="base-amount-recheck:2026-08-05T00:02:00Z",
            window_start="2026-08-05T09:00:00+09:00",
            window_end="2026-08-05T09:04:59+09:00",
            limit=100,
            timeout_seconds=7,
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
        )

        self.assertEqual(result["collectionRunId"], 101)
        self.assertEqual(result["targets"], [TARGET])
        post.assert_called_once_with(
            "http://backend/internal/v1/nara/base-amount-recheck-runs",
            timeout=7,
            json={
                "collectionRunKey": "base-amount-recheck:2026-08-05T00:02:00Z",
                "windowStart": "2026-08-05T09:00:00+09:00",
                "windowEnd": "2026-08-05T09:04:59+09:00",
                "limit": 100,
            },
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": "Bearer token",
            },
        )

    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_empty_recheck_does_not_invent_a_run(self, post):
        post.return_value = FakeResponse(
            run_response(
                collectionRunId=None,
                runStatus=None,
                operationStatus=None,
                selectedTargetCount=0,
                targets=[],
            )
        )

        result = create_base_amount_recheck_run(
            "http://backend/recheck",
            collection_run_key="base-amount-recheck:2026-08-05T00:02:00Z",
            window_start="start",
            window_end="end",
            limit=100,
        )

        self.assertIsNone(result["collectionRunId"])
        self.assertEqual(result["targets"], [])
        self.assertFalse(result["duplicate"])

    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_recheck_rejects_mismatched_counts_duplicate_targets_and_invalid_empty(self, post):
        cases = (
            run_response(selectedTargetCount=2),
            run_response(targets=[dict(TARGET), dict(TARGET)], selectedTargetCount=2),
            run_response(
                collectionRunId=101,
                runStatus="RUNNING",
                operationStatus="PENDING",
                selectedTargetCount=0,
                targets=[],
            ),
            run_response(collectionRunKey="wrong-key"),
            run_response(targets=[{**TARGET, "targetType": "UNKNOWN"}]),
        )
        for payload in cases:
            with self.subTest(payload=payload):
                post.return_value = FakeResponse(payload)
                with self.assertRaises(BackendBaseAmountRecheckError):
                    create_base_amount_recheck_run(
                        "http://backend/recheck",
                        collection_run_key="base-amount-recheck:2026-08-05T00:02:00Z",
                        window_start="start",
                        window_end="end",
                        limit=100,
                    )

    def test_recheck_limit_rejects_bool_and_boundaries(self):
        for limit in (True, 0, 101, 1.5, "100"):
            with self.subTest(limit=limit):
                with self.assertRaises(ValueError):
                    create_base_amount_recheck_run(
                        "http://backend/recheck",
                        collection_run_key="key",
                        window_start="start",
                        window_end="end",
                        limit=limit,
                    )

    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_complete_validates_target_summary_and_terminal_status(self, post):
        payload = {
            "collectionRunId": 101,
            "runStatus": "PARTIALLY_FAILED",
            "operation": "BASE_AMOUNT",
            "operationStatus": "PARTIALLY_FAILED",
            "duplicate": False,
            "totalNoticeCount": 2,
            "hasRowsCount": 1,
            "noRowsCount": 0,
            "failedCount": 1,
            "targetSummary": {
                "selectedTargetCount": 2,
                "sourcePayloadReceivedTargetCount": 1,
                "externalCallFailedTargetCount": 1,
                "missingTargetCount": 0,
            },
        }
        post.return_value = FakeResponse({"isSuccess": True, "data": payload})

        result = complete_base_amount_recheck_operation(
            "http://backend/complete", collection_run_id=101, selected_target_count=2
        )
        self.assertEqual(result["operationStatus"], "PARTIALLY_FAILED")

        invalid = (
            {**payload, "operationStatus": "PENDING"},
            {**payload, "targetSummary": {**payload["targetSummary"], "missingTargetCount": 1}},
            {**payload, "targetSummary": {**payload["targetSummary"], "selectedTargetCount": 3}},
        )
        for value in invalid:
            with self.subTest(value=value):
                post.return_value = FakeResponse({"isSuccess": True, "data": value})
                with self.assertRaises(BackendBaseAmountRecheckError):
                    complete_base_amount_recheck_operation(
                        "http://backend/complete",
                        collection_run_id=101,
                        selected_target_count=2,
                    )

    @patch("mate_pipelines.backend.base_amount_client.complete_collection_operation")
    def test_window_and_manual_complete_require_successful_base_amount_result(
        self, complete_operation
    ):
        result = {
            "collectionRunId": 101,
            "runStatus": "PARTIALLY_FAILED",
            "operation": "BASE_AMOUNT",
            "operationStatus": "PARTIALLY_FAILED",
            "targetSummary": None,
            "duplicate": False,
        }
        complete_operation.return_value = result

        self.assertEqual(
            complete_base_amount_collection_operation(
                "http://backend/complete",
                collection_run_id=101,
            ),
            result,
        )

        invalid_results = (
            {**result, "runStatus": "FAILED", "operationStatus": "FAILED"},
            {**result, "runStatus": "COMPLETED"},
            {**result, "targetSummary": {"selectedTargetCount": 1}},
        )
        for invalid_result in invalid_results:
            with self.subTest(invalid_result=invalid_result):
                complete_operation.return_value = invalid_result
                with self.assertRaises(BackendBaseAmountCollectionError):
                    complete_base_amount_collection_operation(
                        "http://backend/complete",
                        collection_run_id=101,
                    )

    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_manual_claim_loser_has_no_execution_context(self, post):
        post.return_value = FakeResponse(
            {
                "requestId": 9,
                "claimed": False,
                "collectionRunId": None,
                "bidNoticeId": None,
                "bidNtceNo": None,
                "bidNtceOrd": None,
                "targetType": None,
                "businessType": None,
                "requestKey": None,
                "processingToken": None,
            }
        )
        self.assertEqual(
            claim_base_amount_manual_request("http://backend/claim", 9),
            {"requestId": 9, "claimed": False},
        )

    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_manual_claim_requires_valid_uuid_and_target(self, post):
        claimed = {
            "requestId": 9,
            "claimed": True,
            "collectionRunId": 101,
            "bidNoticeId": 55,
            "bidNtceNo": "20260805001",
            "bidNtceOrd": "00",
            "targetType": "A_VALUE",
            "businessType": "CONSTRUCTION",
            "requestKey": "manual-key",
            "processingToken": "383410a5-da10-4e80-a39a-bf8787d45790",
        }
        post.return_value = FakeResponse(claimed)
        result = claim_base_amount_manual_request("http://backend/claim", 9)
        self.assertEqual(result["targetType"], "A_VALUE")
        self.assertEqual(result["businessType"], "CONSTRUCTION")

        for override in (
            {"processingToken": "not-uuid"},
            {"targetType": "UNKNOWN"},
            {"businessType": None},
            {"businessType": "UNKNOWN"},
            {"businessType": "GOODS"},
            {"businessType": " construction"},
            {"businessType": True},
            {"targetType": " A_VALUE"},
        ):
            with self.subTest(override=override):
                post.return_value = FakeResponse({**claimed, **override})
                with self.assertRaises(BackendManualCollectionError):
                    claim_base_amount_manual_request("http://backend/claim", 9)

    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_recheck_business_type_is_required_and_a_value_is_construction_only(
        self,
        post,
    ):
        for target in (
            {key: value for key, value in TARGET.items() if key != "businessType"},
            {**TARGET, "businessType": "UNKNOWN"},
            {**TARGET, "businessType": "GOODS", "targetType": "A_VALUE"},
            {**TARGET, "businessType": "CONSTRUCTION "},
            {**TARGET, "businessType": False},
            {**TARGET, "targetType": "base_amount"},
        ):
            with self.subTest(target=target):
                post.return_value = FakeResponse(run_response(targets=[target]))
                with self.assertRaises(BackendBaseAmountRecheckError):
                    create_base_amount_recheck_run(
                        "http://backend/recheck",
                        collection_run_key=(
                            "base-amount-recheck:2026-08-05T00:02:00Z"
                        ),
                        window_start="start",
                        window_end="end",
                        limit=100,
                    )

    @patch("mate_pipelines.backend.base_amount_client.requests.post")
    def test_failure_reports_forward_the_validated_business_type(self, post):
        post.return_value = FakeResponse(
            {
                "requestKey": "backend-key-1",
                "duplicate": False,
                "technicalStatus": "EXTERNAL_CALL_FAILED",
                "consecutiveFailureCount": 1,
                "technicalRetryAt": None,
                "needsReviewAt": None,
            }
        )
        common = {
            "endpoint_url": "http://backend/failure",
            "request_key": "backend-key-1",
            "collection_run_id": 101,
            "bid_notice_id": 55,
            "business_type": "GOODS",
            "target_type": "BASE_AMOUNT",
            "error_code": "NARA_TIMEOUT",
            "error_message": "safe failure",
        }

        report_base_amount_automatic_collection_failure(
            **common,
            next_check_at="2026-08-05T00:00:00+09:00",
        )
        automatic_body = post.call_args.kwargs["json"]
        self.assertEqual(automatic_body["businessType"], "GOODS")

        report_base_amount_manual_collection_failure(
            **common,
            manual_request_id=9,
            manual_processing_token="383410a5-da10-4e80-a39a-bf8787d45790",  # noqa: S106 - 테스트용 가짜 토큰
        )
        manual_body = post.call_args.kwargs["json"]
        self.assertEqual(manual_body["businessType"], "GOODS")

        for business_type, target_type in (
            ("UNKNOWN", "BASE_AMOUNT"),
            ("SERVICE", "A_VALUE"),
            (" GOODS", "BASE_AMOUNT"),
            (True, "BASE_AMOUNT"),
            ("CONSTRUCTION", "a_value"),
        ):
            with self.subTest(
                business_type=business_type,
                target_type=target_type,
            ):
                with self.assertRaises(ValueError):
                    report_base_amount_automatic_collection_failure(
                        **{
                            **common,
                            "business_type": business_type,
                            "target_type": target_type,
                        },
                        next_check_at="2026-08-05T00:00:00+09:00",
                    )


if __name__ == "__main__":
    unittest.main()
