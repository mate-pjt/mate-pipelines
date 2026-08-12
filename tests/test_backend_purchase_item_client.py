import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backend.purchase_item_client import (
    BackendPurchaseItemError,
    claim_purchase_item_manual_request,
    complete_purchase_item_manual_request,
    create_purchase_item_target_snapshot,
    fail_purchase_item_manual_request,
    fetch_purchase_item_readiness,
    fetch_unresolved_purchase_item_targets,
    post_purchase_item_source_payload,
    report_purchase_item_collection_failure,
)


TOKEN = "11111111-2222-3333-4444-555555555555"


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code

    def json(self):
        return self.payload


def readiness_payload(**overrides):
    payload = {
        "collectionRunId": 101,
        "operation": "PURCHASE_ITEM",
        "sourcePayloadCount": 2,
        "pendingPayloadCount": 0,
        "processedPayloadCount": 2,
        "partiallyProcessedPayloadCount": 0,
        "failedPayloadCount": 0,
        "itemCount": 3,
        "failedItemCount": 0,
        "readyToComplete": True,
        "targetSummary": {
            "selectedTargetCount": 2,
            "sourcePayloadReceivedTargetCount": 2,
            "externalCallFailedTargetCount": 0,
            "skippedTargetCount": 0,
            "missingTargetCount": 0,
        },
    }
    payload.update(overrides)
    return payload


def target(target_id=1, request_key="direct-1"):
    return {
        "targetId": target_id,
        "bidNoticeId": target_id + 10,
        "bidNtceNo": f"20260807{target_id:03d}",
        "bidNtceOrd": "00",
        "businessType": "GOODS",
        "directRequestKey": request_key,
    }


class BackendPurchaseItemClientTests(unittest.TestCase):
    @patch("mate_pipelines.backend.purchase_item_client.requests.post")
    def test_snapshot_validates_identity_counts_bool_and_rejects_bool_as_count(self, post):
        base = {
            "collectionRunId": 101,
            "operation": "PURCHASE_ITEM",
            "selectedTargetCount": 3,
            "goodsTargetCount": 2,
            "serviceTargetCount": 1,
            "duplicate": False,
        }
        post.return_value = FakeResponse(base)
        self.assertEqual(
            create_purchase_item_target_snapshot("https://backend/targets", collection_run_id=101),
            {
                "collectionRunId": 101,
                "selectedTargetCount": 3,
                "goodsTargetCount": 2,
                "serviceTargetCount": 1,
                "duplicate": False,
            },
        )

        for override in (
            {"collectionRunId": 102},
            {"operation": "BID_NOTICE_LIST"},
            {"selectedTargetCount": 4},
            {"goodsTargetCount": True},
            {"duplicate": 0},
        ):
            with self.subTest(override=override):
                post.return_value = FakeResponse({**base, **override})
                with self.assertRaises(BackendPurchaseItemError):
                    create_purchase_item_target_snapshot(
                        "https://backend/targets", collection_run_id=101
                    )

    @patch("mate_pipelines.backend.purchase_item_client.requests.get")
    def test_readiness_rejects_impossible_counts_and_ready_state(self, get):
        get.return_value = FakeResponse(readiness_payload())
        result = fetch_purchase_item_readiness(
            "https://backend/readiness", collection_run_id=101
        )
        self.assertTrue(result["readyToComplete"])

        invalid_payloads = (
            readiness_payload(pendingPayloadCount=True),
            readiness_payload(pendingPayloadCount=1),
            readiness_payload(
                targetSummary={
                    "selectedTargetCount": 2,
                    "sourcePayloadReceivedTargetCount": 1,
                    "externalCallFailedTargetCount": 0,
                    "skippedTargetCount": 0,
                    "missingTargetCount": 0,
                }
            ),
            readiness_payload(
                targetSummary={
                    "selectedTargetCount": 2,
                    "sourcePayloadReceivedTargetCount": 1,
                    "externalCallFailedTargetCount": 0,
                    "skippedTargetCount": 0,
                    "missingTargetCount": 1,
                }
            ),
        )
        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                get.return_value = FakeResponse(payload)
                with self.assertRaises(BackendPurchaseItemError):
                    fetch_purchase_item_readiness(
                        "https://backend/readiness", collection_run_id=101
                    )

    @patch("mate_pipelines.backend.purchase_item_client.requests.get")
    def test_unresolved_targets_are_bounded_unique_and_small(self, get):
        targets = [target(1, "direct-1"), target(2, "direct-2")]
        response = {
            "collectionRunId": 101,
            "limit": 1000,
            "targetCount": 2,
            "targets": targets,
        }
        get.return_value = FakeResponse(response)
        self.assertEqual(
            fetch_unresolved_purchase_item_targets(
                "https://backend/unresolved", collection_run_id=101
            ),
            targets,
        )
        self.assertEqual(get.call_args.kwargs["params"], {"limit": 1000})

        for bad_targets in (
            [target(1, "direct-1"), target(1, "direct-2")],
            [target(1, "direct-1"), target(2, "direct-1")],
            [target(1, "direct-1"), {**target(2, "direct-2"), "targetId": True}],
        ):
            with self.subTest(targets=bad_targets):
                get.return_value = FakeResponse(
                    {**response, "targetCount": len(bad_targets), "targets": bad_targets}
                )
                with self.assertRaises(BackendPurchaseItemError):
                    fetch_unresolved_purchase_item_targets(
                        "https://backend/unresolved", collection_run_id=101
                    )

        oversized = [target(index + 1, f"direct-{index + 1}") for index in range(1001)]
        get.return_value = FakeResponse(
            {**response, "targetCount": len(oversized), "targets": oversized}
        )
        with self.assertRaisesRegex(BackendPurchaseItemError, "exceed"):
            fetch_unresolved_purchase_item_targets(
                "https://backend/unresolved", collection_run_id=101
            )

    @patch("mate_pipelines.backend.purchase_item_client.post_source_payload_to_backend")
    def test_source_payload_enforces_direct_page_and_manual_fencing(self, post):
        post.return_value = {"status": "RECEIVED"}
        direct = {
            "collectionOperation": "PURCHASE_ITEM",
            "collectionMode": "MANUAL_REPAIR",
            "requestKey": "direct-1:page=2",
            "requestParams": {
                "inqryDiv": "2",
                "bidNtceNo": "20260807001",
                "bidNtceOrd": "00",
                "pageNo": 2,
            },
            "collectionTargetId": 9,
            "targetPageCount": 3,
            "manualCollectionRequestId": 7,
            "manualProcessingToken": TOKEN,
        }
        post_purchase_item_source_payload(
            "https://backend/source", request_payload=direct
        )
        self.assertIs(post.call_args.kwargs["request_payload"], direct)

        invalid = (
            {**direct, "requestKey": "direct-1"},
            {**direct, "targetPageCount": 1},
            {**direct, "manualProcessingToken": None},
            {**direct, "collectionMode": "INCREMENTAL"},
            {
                **direct,
                "requestParams": {"inqryDiv": "1", "pageNo": 1},
            },
        )
        for payload in invalid:
            with self.subTest(payload=payload):
                with self.assertRaises(ValueError):
                    post_purchase_item_source_payload(
                        "https://backend/source", request_payload=payload
                    )

    @patch("mate_pipelines.backend.purchase_item_client.post_source_payload_to_backend")
    def test_direct_source_payload_rejects_invalid_notice_identity_before_delivery(self, post):
        direct = {
            "collectionOperation": "PURCHASE_ITEM",
            "collectionMode": "INCREMENTAL",
            "requestKey": "direct-1:page=1",
            "requestParams": {
                "inqryDiv": "2",
                "bidNtceNo": "20260807001",
                "bidNtceOrd": "00",
                "pageNo": 1,
            },
            "collectionTargetId": 9,
            "targetPageCount": 1,
        }

        invalid_values = (None, "", "   ", 0, False)
        for field_name in ("bidNtceNo", "bidNtceOrd"):
            missing_params = dict(direct["requestParams"])
            missing_params.pop(field_name)
            invalid_params = [missing_params]
            invalid_params.extend(
                {**direct["requestParams"], field_name: value}
                for value in invalid_values
            )
            for request_params in invalid_params:
                with self.subTest(field_name=field_name, value=request_params.get(field_name)):
                    with self.assertRaisesRegex(ValueError, field_name):
                        post_purchase_item_source_payload(
                            "https://backend/source",
                            request_payload={**direct, "requestParams": request_params},
                        )

        post.assert_not_called()

    @patch("mate_pipelines.backend.purchase_item_client.post_source_payload_to_backend")
    def test_window_source_payload_does_not_require_direct_notice_identity(self, post):
        post.return_value = {"status": "RECEIVED"}
        window = {
            "collectionOperation": "PURCHASE_ITEM",
            "collectionMode": "INCREMENTAL",
            "requestKey": "window-page-1",
            "requestParams": {"inqryDiv": "1", "pageNo": 1},
        }

        post_purchase_item_source_payload(
            "https://backend/source",
            request_payload=window,
        )

        post.assert_called_once_with(
            endpoint_url="https://backend/source",
            request_payload=window,
            timeout_seconds=10,
            auth_token=None,
        )

    @patch("mate_pipelines.backend.purchase_item_client.requests.post")
    def test_manual_token_is_preserved_from_claim_through_terminal_requests(self, post):
        claim = {
            "requestId": 7,
            "claimed": True,
            "collectionRunId": 101,
            "collectionMode": "MANUAL_REPAIR",
            "collectionOperation": "PURCHASE_ITEM",
            "collectionTargetId": 9,
            "bidNoticeId": 55,
            "bidNtceNo": "20260807001",
            "bidNtceOrd": "00",
            "businessType": "GOODS",
            "sourceOperation": "getBidPblancListInfoThngPurchsObjPrdct",
            "directRequestKey": "direct-1",
            "processingToken": TOKEN,
            "triggerGeneration": 3,
        }
        post.return_value = FakeResponse(claim)
        claimed = claim_purchase_item_manual_request(
            "https://backend/claim", request_id=7, trigger_generation=3
        )
        self.assertEqual(claimed["processingToken"], TOKEN)
        self.assertEqual(post.call_args.kwargs["json"], {"triggerGeneration": 3})

        success = {
            "requestId": 7,
            "collectionRunId": 101,
            "operation": "PURCHASE_ITEM",
            "status": "SUCCEEDED",
            "operationStatus": "COMPLETED",
            "duplicate": False,
        }
        post.return_value = FakeResponse(success)
        complete_purchase_item_manual_request(
            "https://backend/complete",
            request_id=7,
            manual_processing_token=claimed["processingToken"],
        )
        self.assertEqual(post.call_args.kwargs["json"], {"manualProcessingToken": TOKEN})

        failed = {**success, "status": "FAILED", "operationStatus": "FAILED"}
        post.return_value = FakeResponse(failed)
        fail_purchase_item_manual_request(
            "https://backend/failure",
            request_id=7,
            manual_processing_token=claimed["processingToken"],
            error_code="PIPELINE_FAILED",
            error_message="safe failure",
        )
        self.assertEqual(post.call_args.kwargs["json"]["manualProcessingToken"], TOKEN)

    @patch("mate_pipelines.backend.purchase_item_client.requests.post")
    def test_target_failure_uses_seed_key_and_manual_fencing_as_a_pair(self, post):
        post.return_value = FakeResponse(
            {
                "collectionRunId": 101,
                "collectionTargetId": 9,
                "outcome": "EXTERNAL_FAILED",
                "duplicate": False,
            }
        )
        report_purchase_item_collection_failure(
            "https://backend/failures",
            collection_run_id=101,
            collection_target_id=9,
            direct_request_key="direct-1",
            error_code="NARA_TIMEOUT",
            error_message="safe timeout",
            failed_at="2026-08-07T00:00:00+09:00",
            manual_collection_request_id=7,
            manual_processing_token=TOKEN,
        )
        body = post.call_args.kwargs["json"]
        self.assertEqual(body["directRequestKey"], "direct-1")
        self.assertNotIn(":page=", body["directRequestKey"])
        self.assertEqual(body["manualProcessingToken"], TOKEN)

        with self.assertRaises(ValueError):
            report_purchase_item_collection_failure(
                "https://backend/failures",
                collection_run_id=101,
                collection_target_id=9,
                direct_request_key="direct-1",
                error_code="NARA_TIMEOUT",
                error_message="safe timeout",
                failed_at="2026-08-07T00:00:00+09:00",
                manual_collection_request_id=7,
            )


if __name__ == "__main__":
    unittest.main()
