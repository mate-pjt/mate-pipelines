import os
import unittest
from unittest.mock import Mock, patch

import requests

from mate_pipelines.backend.client import (
    BackendCollectionRunError,
    BackendIngestionError,
    BackendTargetFetchError,
    build_source_payload_request,
    complete_collection_operation,
    create_collection_run,
    fetch_license_limit_collection_targets,
    post_source_payload_to_backend,
)
from mate_pipelines.runtime_config import (
    get_env,
    get_env_int,
    get_optional_env,
    get_required_env,
    join_url,
)


REQUEST_PAYLOAD = {
    "source": "NARA",
    "operation": "GET_BID_PBLANC_LIST_INFO_CNSTWK",
    "collectionMode": "BACKFILL",
    "requestKey": "NARA:key",
    "requestParams": {"pageNo": 1},
    "payloadJson": {"response": {"header": {"resultCode": "00"}}},
    "fetchedAt": "2026-06-16T12:00:00+09:00",
}


class FakeResponse:
    def __init__(self, payload):
        self.payload = payload
        self.raise_for_status = Mock()

    def json(self):
        return self.payload


class BackendClientTests(unittest.TestCase):
    def test_build_source_payload_request_matches_backend_contract(self):
        payload = build_source_payload_request(
            source="NARA",
            operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
            collection_mode="BACKFILL",
            request_key="NARA:key",
            request_params={"pageNo": 1},
            payload_json={"response": {}},
            fetched_at="2026-06-16T12:00:00+09:00",
        )

        self.assertEqual(
            payload,
            {
                "source": "NARA",
                "operation": "GET_BID_PBLANC_LIST_INFO_CNSTWK",
                "collectionMode": "BACKFILL",
                "requestKey": "NARA:key",
                "requestParams": {"pageNo": 1},
                "payloadJson": {"response": {}},
                "fetchedAt": "2026-06-16T12:00:00+09:00",
            },
        )

    def test_build_source_payload_request_includes_collection_run_metadata_when_present(self):
        payload = build_source_payload_request(
            source="NARA",
            operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
            collection_mode="INCREMENTAL",
            request_key="NARA:key",
            request_params={"pageNo": 1},
            payload_json={"response": {}},
            fetched_at="2026-07-08T03:40:00+09:00",
            collection_run_id=101,
            collection_operation="BID_NOTICE_LIST",
        )

        self.assertEqual(payload["collectionRunId"], 101)
        self.assertEqual(payload["collectionOperation"], "BID_NOTICE_LIST")

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_returns_accepted_response(self, requests_post):
        requests_post.return_value = FakeResponse(
            {"id": 1, "requestKey": "NARA:key", "status": "RECEIVED", "duplicate": False}
        )

        response_payload = post_source_payload_to_backend(
            endpoint_url="http://backend/internal/v1/nara/source-payloads",
            request_payload=REQUEST_PAYLOAD,
            timeout_seconds=5,
            auth_token="token",
        )

        self.assertEqual(response_payload["status"], "RECEIVED")
        requests_post.assert_called_once_with(
            "http://backend/internal/v1/nara/source-payloads",
            json=REQUEST_PAYLOAD,
            headers={
                "Content-Type": "application/json",
                "Authorization": "Bearer token",
            },
            timeout=5,
        )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_treats_duplicate_as_success(self, requests_post):
        requests_post.return_value = FakeResponse(
            {"id": 1, "requestKey": "NARA:key", "status": "RECEIVED", "duplicate": True}
        )

        response_payload = post_source_payload_to_backend(
            endpoint_url="http://backend/internal/v1/nara/source-payloads",
            request_payload=REQUEST_PAYLOAD,
        )

        self.assertTrue(response_payload["duplicate"])

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_accepts_processed_statuses(self, requests_post):
        for status in ("PROCESSED", "PARTIALLY_PROCESSED"):
            with self.subTest(status=status):
                requests_post.reset_mock()
                requests_post.return_value = FakeResponse(
                    {"id": 1, "requestKey": "NARA:key", "status": status}
                )

                response_payload = post_source_payload_to_backend(
                    endpoint_url="http://backend/internal/v1/nara/source-payloads",
                    request_payload=REQUEST_PAYLOAD,
                )

                self.assertEqual(response_payload["status"], status)

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_unwraps_common_response(self, requests_post):
        requests_post.return_value = FakeResponse(
            {
                "isSuccess": True,
                "data": {"id": 1, "requestKey": "NARA:key", "status": "PROCESSED"},
            }
        )

        response_payload = post_source_payload_to_backend(
            endpoint_url="http://backend/internal/v1/nara/source-payloads",
            request_payload=REQUEST_PAYLOAD,
        )

        self.assertEqual(
            response_payload,
            {"id": 1, "requestKey": "NARA:key", "status": "PROCESSED"},
        )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_unwraps_success_common_response(self, requests_post):
        requests_post.return_value = FakeResponse(
            {
                "success": True,
                "data": {"id": 1, "requestKey": "NARA:key", "status": "PROCESSED"},
            }
        )

        response_payload = post_source_payload_to_backend(
            endpoint_url="http://backend/internal/v1/nara/source-payloads",
            request_payload=REQUEST_PAYLOAD,
        )

        self.assertEqual(
            response_payload,
            {"id": 1, "requestKey": "NARA:key", "status": "PROCESSED"},
        )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_raises_for_common_response_failure(
        self,
        requests_post,
    ):
        requests_post.return_value = FakeResponse(
            {"isSuccess": False, "code": "BAD_REQUEST", "message": "invalid payload"}
        )

        with self.assertRaisesRegex(BackendIngestionError, "BAD_REQUEST"):
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_raises_for_backend_rejection(self, requests_post):
        requests_post.return_value = FakeResponse(
            {"id": 1, "requestKey": "NARA:key", "status": "FAILED"}
        )

        with self.assertRaisesRegex(BackendIngestionError, "status=FAILED"):
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_rejects_legacy_partial_status(
        self,
        requests_post,
    ):
        requests_post.return_value = FakeResponse(
            {"id": 1, "requestKey": "NARA:key", "status": "PROCESSED_WITH_ERRORS"}
        )

        with self.assertRaisesRegex(BackendIngestionError, "PROCESSED_WITH_ERRORS"):
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_raises_for_request_key_mismatch(
        self,
        requests_post,
    ):
        requests_post.return_value = FakeResponse(
            {"id": 1, "requestKey": "NARA:other", "status": "RECEIVED"}
        )

        with self.assertRaisesRegex(BackendIngestionError, "requestKey mismatch"):
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_raises_for_non_object_response(self, requests_post):
        requests_post.return_value = FakeResponse(["not", "object"])

        with self.assertRaisesRegex(BackendIngestionError, "not a JSON object"):
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_propagates_timeout(self, requests_post):
        requests_post.side_effect = requests.Timeout("timed out")

        with self.assertRaises(requests.Timeout):
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_license_limit_collection_targets_unwraps_common_response(self, requests_get):
        requests_get.return_value = FakeResponse(
            {
                "isSuccess": True,
                "data": {
                    "items": [
                        {"bidNtceNo": "R25BK00937461", "bidNtceOrd": "000"},
                        {"bidNtceNo": "R25BK00937462", "bidNtceOrd": "001"},
                    ]
                },
            }
        )

        targets = fetch_license_limit_collection_targets(
            endpoint_url="http://backend/internal/targets",
            limit=50,
            business_type="공사",
            mode="RECENT",
            include_failed=True,
            only_open=False,
            from_bid_notice_date="2026-07-01",
            to_bid_notice_date="2026-07-06",
            timeout_seconds=4,
            auth_token="token",
        )

        self.assertEqual(
            targets,
            [
                {"bidNtceNo": "R25BK00937461", "bidNtceOrd": "000"},
                {"bidNtceNo": "R25BK00937462", "bidNtceOrd": "001"},
            ],
        )
        requests_get.assert_called_once_with(
            "http://backend/internal/targets",
            params={
                "mode": "RECENT",
                "includeFailed": True,
                "limit": 50,
                "businessType": "공사",
                "onlyOpen": False,
                "fromBidNoticeDate": "2026-07-01",
                "toBidNoticeDate": "2026-07-06",
            },
            headers={
                "Accept": "application/json",
                "Authorization": "Bearer token",
            },
            timeout=4,
        )

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_license_limit_collection_targets_rejects_malformed_response(
        self,
        requests_get,
    ):
        requests_get.return_value = FakeResponse({"isSuccess": True, "data": {"items": {}}})

        with self.assertRaisesRegex(BackendTargetFetchError, "items is not a list"):
            fetch_license_limit_collection_targets(
                endpoint_url="http://backend/internal/targets",
                limit=50,
            )

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_license_limit_collection_targets_propagates_timeout(self, requests_get):
        requests_get.side_effect = requests.Timeout("timed out")

        with self.assertRaises(requests.Timeout):
            fetch_license_limit_collection_targets(
                endpoint_url="http://backend/internal/targets",
                limit=50,
            )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_create_collection_run_unwraps_common_response_and_normalizes_id(self, requests_post):
        requests_post.return_value = FakeResponse(
            {
                "success": True,
                "data": {
                    "id": "101",
                    "collectionRunKey": "NARA:ENRICHMENT:INCREMENTAL:from:to",
                    "status": "RUNNING",
                },
            }
        )

        response_payload = create_collection_run(
            endpoint_url="http://backend/internal/v1/nara/collection-runs",
            collection_run_key="NARA:ENRICHMENT:INCREMENTAL:from:to",
            collection_mode="INCREMENTAL",
            window_start="2026-07-08T03:00:00+09:00",
            window_end="2026-07-08T03:29:59+09:00",
            operations=["BID_NOTICE_LIST", "LICENSE_LIMIT"],
            timeout_seconds=6,
            auth_token="token",
        )

        self.assertEqual(response_payload["collectionRunId"], 101)
        requests_post.assert_called_once_with(
            "http://backend/internal/v1/nara/collection-runs",
            json={
                "collectionRunKey": "NARA:ENRICHMENT:INCREMENTAL:from:to",
                "collectionMode": "INCREMENTAL",
                "windowStart": "2026-07-08T03:00:00+09:00",
                "windowEnd": "2026-07-08T03:29:59+09:00",
                "operations": ["BID_NOTICE_LIST", "LICENSE_LIMIT"],
            },
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": "Bearer token",
            },
            timeout=6,
        )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_create_collection_run_rejects_missing_id(self, requests_post):
        requests_post.return_value = FakeResponse({"success": True, "data": {"status": "RUNNING"}})

        with self.assertRaisesRegex(BackendCollectionRunError, "does not contain id"):
            create_collection_run(
                endpoint_url="http://backend/internal/v1/nara/collection-runs",
                collection_run_key="key",
                collection_mode="INCREMENTAL",
                window_start="start",
                window_end="end",
                operations=["BID_NOTICE_LIST"],
            )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_complete_collection_operation_returns_operation_context(self, requests_post):
        requests_post.return_value = FakeResponse(
            {"success": True, "data": {"status": "COMPLETED"}}
        )

        response_payload = complete_collection_operation(
            endpoint_url="http://backend/internal/v1/nara/collection-runs/101/operations/BID_NOTICE_LIST/complete",
            collection_run_id=101,
            operation="BID_NOTICE_LIST",
            timeout_seconds=7,
            auth_token="token",
        )

        self.assertEqual(
            response_payload,
            {
                "status": "COMPLETED",
                "collectionRunId": 101,
                "operation": "BID_NOTICE_LIST",
            },
        )
        requests_post.assert_called_once_with(
            "http://backend/internal/v1/nara/collection-runs/101/operations/BID_NOTICE_LIST/complete",
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": "Bearer token",
            },
            timeout=7,
        )


class RuntimeConfigTests(unittest.TestCase):
    def test_get_required_env_returns_value_and_rejects_missing_or_empty_values(self):
        with patch.dict(os.environ, {"NARA_SERVICE_KEY": "secret"}, clear=True):
            self.assertEqual(get_required_env("NARA_SERVICE_KEY"), "secret")

        with patch.dict(os.environ, {}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "NARA_SERVICE_KEY"):
                get_required_env("NARA_SERVICE_KEY")

        with patch.dict(os.environ, {"NARA_SERVICE_KEY": ""}, clear=True):
            with self.assertRaisesRegex(RuntimeError, "NARA_SERVICE_KEY"):
                get_required_env("NARA_SERVICE_KEY")

    def test_optional_and_default_env_helpers(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertIsNone(get_optional_env("MATE_BACKEND_INGESTION_TOKEN"))
            self.assertEqual(get_env("NARA_NUM_OF_ROWS", "100"), "100")
            self.assertEqual(get_env_int("NARA_NUM_OF_ROWS", 100), 100)

        with patch.dict(
            os.environ,
            {
                "MATE_BACKEND_INGESTION_TOKEN": "token",
                "NARA_NUM_OF_ROWS": "50",
            },
            clear=True,
        ):
            self.assertEqual(get_optional_env("MATE_BACKEND_INGESTION_TOKEN"), "token")
            self.assertEqual(get_env("NARA_NUM_OF_ROWS", "100"), "50")
            self.assertEqual(get_env_int("NARA_NUM_OF_ROWS", 100), 50)

    def test_join_url_normalizes_slashes(self):
        self.assertEqual(
            join_url("http://backend/", "/internal/v1/nara/source-payloads"),
            "http://backend/internal/v1/nara/source-payloads",
        )
        self.assertEqual(
            join_url("http://backend", "internal/v1/nara/source-payloads"),
            "http://backend/internal/v1/nara/source-payloads",
        )


if __name__ == "__main__":
    unittest.main()
