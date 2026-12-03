import json
import os
import unittest
from unittest.mock import Mock, patch

import requests
from mate_pipelines.backend.client import (
    BackendCollectionRunError,
    BackendIngestionError,
    BackendTargetFetchError,
    _request_backend_json,
    build_source_payload_request,
    complete_collection_operation,
    create_collection_run,
    fetch_collection_operation_readiness,
    fetch_license_limit_collection_targets,
    get_total_notice_count,
    post_source_payload_to_backend,
)
from mate_pipelines.remote_errors import RemoteErrorType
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

READINESS_PAYLOAD = {
    "collectionRunId": 101,
    "operation": "BID_NOTICE_LIST",
    "sourcePayloadCount": 3,
    "pendingPayloadCount": 1,
    "processedPayloadCount": 1,
    "partiallyProcessedPayloadCount": 1,
    "failedPayloadCount": 0,
    "itemCount": 20,
    "failedItemCount": 2,
    "readyToComplete": False,
}


class FakeResponse:
    def __init__(self, payload, *, status_code=200, json_error=None):
        self.payload = payload
        self.status_code = status_code
        self.json_error = json_error
        self.raise_for_status = Mock()

    def json(self):
        if self.json_error is not None:
            raise self.json_error
        return self.payload


class BoundedBackendResponseTests(unittest.TestCase):
    def test_expected_success_status_before_parse(self):
        for status in (200, 201, 204, 503):
            response = self.response([b"{}"], status=status)
            request = Mock(return_value=response)
            args = dict(timeout_seconds=7, max_response_bytes=10, expected_success_status=200)
            if status == 200:
                self.assertEqual(
                    _request_backend_json(request, "https://fixture.invalid", BackendCollectionRunError, **args), {}
                )
            else:
                with self.assertRaises(BackendCollectionRunError) as error:
                    _request_backend_json(request, "https://fixture.invalid", BackendCollectionRunError, **args)
                self.assertEqual(error.exception.retryable, status == 503)
                response.iter_content.assert_not_called()
            response.close.assert_called_once_with()

    def test_expected_success_status_configuration(self):
        for expected, bound in ((True, 10), ("200", 10), (199, 10), (300, 10), (200, None)):
            request = Mock()
            with self.assertRaises(ValueError):
                _request_backend_json(request, "https://fixture.invalid", BackendCollectionRunError,
                                      timeout_seconds=7, max_response_bytes=bound, expected_success_status=expected)
            request.assert_not_called()

    def response(self, chunks, status=200):
        response = Mock(status_code=status)
        response.iter_content.return_value = iter(chunks)
        response.headers = {"Content-Length": "1", "Content-Encoding": "gzip"}
        return response

    def call(self, response, limit=8 * 1024 * 1024):
        request = Mock(return_value=response)
        result = _request_backend_json(request, "https://fixture.invalid/progress", BackendCollectionRunError,
                                       timeout_seconds=7, max_response_bytes=limit,
                                       headers={"Authorization": "Bearer fixture"})
        request.assert_called_once_with("https://fixture.invalid/progress", timeout=7, stream=True,
                                        headers={"Authorization": "Bearer fixture"})
        return result

    def test_exact_eight_mib_and_chunk_boundaries(self):
        limit = 8 * 1024 * 1024
        body = b'{"v":"' + b'x' * (limit - 8) + b'"}'
        self.assertEqual(len(body), limit)
        response = self.response([b"", *[body[i:i + 65536] for i in range(0, len(body), 65536)], b""])
        self.assertEqual(len(self.call(response)["v"]), limit - 8)
        response.close.assert_called_once_with()
        response.json.assert_not_called()
        response.iter_content.assert_called_once_with(chunk_size=65536)

    def test_excess_rejected_before_parsing(self):
        limit = 8 * 1024 * 1024
        for chunks in ([b"x" * (limit + 1)], [b"x" * limit, b"", b"x"]):
            response = self.response(chunks)
            with patch("mate_pipelines.backend.client.json.loads") as loads:
                with self.assertRaises(BackendCollectionRunError) as error:
                    self.call(response)
                loads.assert_not_called()
            self.assertEqual(error.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
            self.assertFalse(error.exception.retryable)
            response.close.assert_called_once_with()
            response.json.assert_not_called()

    def test_untrusted_content_length_ignored(self):
        response = self.response([b"{", b"", b"}"])
        response.headers["Content-Length"] = "999999999999999999999"
        self.assertEqual(self.call(response, 2), {})
        response.close.assert_called_once_with()

    def test_bad_json_and_non_object_close(self):
        for body in (b"invalid secret body", b"[]", b"null", b"\xff"):
            response = self.response([body])
            with self.subTest(body=body), self.assertRaises(BackendCollectionRunError) as error:
                self.call(response)
            self.assertFalse(error.exception.retryable)
            self.assertEqual(error.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
            self.assertNotIn("secret", str(error.exception))
            response.close.assert_called_once_with()

    def test_http_error_does_not_read_body_and_closes(self):
        response = self.response([b"secret"], status=503)
        with self.assertRaises(BackendCollectionRunError) as error:
            self.call(response)
        self.assertTrue(error.exception.retryable)
        self.assertEqual(error.exception.http_status, 503)
        response.iter_content.assert_not_called()
        response.json.assert_not_called()
        response.close.assert_called_once_with()

    def test_deep_json_is_safe_contract_error_and_closes(self):
        body = b'{"data":' + b'[' * 10000 + b'0' + b']' * 10000 + b'}'
        response = self.response([body])
        # 실제 Airflow Python 3.13 parser에서 한계 초과임을 먼저 확인하며 parser를 mock하지 않는다.
        with self.assertRaises(RecursionError):
            json.loads(body)
        with self.assertRaises(BackendCollectionRunError) as error:
            self.call(response)
        self.assertEqual(error.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
        self.assertFalse(error.exception.retryable)
        self.assertEqual(str(error.exception), "Mate Backend response is not valid JSON")
        response.close.assert_called_once_with()
        response.json.assert_not_called()

    def test_stream_network_errors_are_safe_and_close(self):
        cases = [(requests.Timeout, RemoteErrorType.TIMEOUT),
                 (requests.ConnectionError, RemoteErrorType.CONNECTION_ERROR),
                 (requests.RequestException, RemoteErrorType.UNKNOWN_REMOTE_ERROR)]
        for exception, category in cases:
            def chunks(exception=exception):
                yield b"{"
                raise exception("secret token https://private.invalid")
            response = self.response([])
            response.iter_content.return_value = chunks()
            with self.subTest(exception=exception), self.assertRaises(BackendCollectionRunError) as error:
                self.call(response)
            self.assertEqual(error.exception.error_type, category)
            self.assertTrue(error.exception.retryable)
            self.assertNotIn("secret", str(error.exception))
            self.assertNotIn("private", str(error.exception))
            response.close.assert_called_once_with()

    def test_request_network_error_safe_without_response(self):
        request = Mock(side_effect=requests.Timeout("secret"))
        with self.assertRaises(BackendCollectionRunError) as error:
            _request_backend_json(request, "https://fixture.invalid", BackendCollectionRunError,
                                  timeout_seconds=7, max_response_bytes=1)
        self.assertEqual(error.exception.error_type, RemoteErrorType.TIMEOUT)
        self.assertNotIn("secret", str(error.exception))
        self.assertEqual(request.call_count, 1)

    def test_bad_limit_fails_before_request(self):
        for value in (True, False, 0, -1, 8388609, "1", 1.0):
            request = Mock()
            with self.subTest(value=value), self.assertRaises(ValueError):
                _request_backend_json(request, "https://fixture.invalid", BackendCollectionRunError,
                                      timeout_seconds=7, max_response_bytes=value)
            request.assert_not_called()

    def test_legacy_none_preserves_request_and_json_path(self):
        response = Mock(status_code=200)
        response.json.return_value = {"legacy": True}
        request = Mock(return_value=response)
        self.assertEqual(_request_backend_json(request, "https://fixture.invalid", BackendCollectionRunError,
                                              timeout_seconds=7, max_response_bytes=None), {"legacy": True})
        request.assert_called_once_with("https://fixture.invalid", timeout=7)
        response.json.assert_called_once_with()
        response.iter_content.assert_not_called()
        response.close.assert_not_called()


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
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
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
    def test_post_source_payload_to_backend_classifies_timeout(self, requests_post):
        requests_post.side_effect = requests.Timeout(
            "https://backend.test?token=backend-secret"
        )

        with self.assertRaises(BackendIngestionError) as raised:
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

        error = raised.exception
        self.assertEqual(error.remote_system, "MATE_BACKEND")
        self.assertEqual(error.error_type, RemoteErrorType.TIMEOUT)
        self.assertTrue(error.retryable)
        self.assertIsNone(error.http_status)
        self.assertNotIn("backend-secret", str(error))

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_classifies_http_failures(self, requests_post):
        cases = (
            (408, RemoteErrorType.TIMEOUT, True),
            (429, RemoteErrorType.RATE_LIMITED, True),
            (503, RemoteErrorType.REMOTE_SERVER_ERROR, True),
            (400, RemoteErrorType.INVALID_REQUEST, False),
            (401, RemoteErrorType.AUTHENTICATION_ERROR, False),
            (403, RemoteErrorType.AUTHENTICATION_ERROR, False),
        )

        for status_code, error_type, retryable in cases:
            with self.subTest(status_code=status_code):
                requests_post.return_value = FakeResponse({}, status_code=status_code)

                with self.assertRaises(BackendIngestionError) as raised:
                    post_source_payload_to_backend(
                        endpoint_url="http://backend/internal/v1/nara/source-payloads",
                        request_payload=REQUEST_PAYLOAD,
                    )

                self.assertEqual(raised.exception.error_type, error_type)
                self.assertEqual(raised.exception.retryable, retryable)
                self.assertEqual(raised.exception.http_status, status_code)

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_classifies_connection_error(self, requests_post):
        requests_post.side_effect = requests.ConnectionError("backend-secret")

        with self.assertRaises(BackendIngestionError) as raised:
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.CONNECTION_ERROR)
        self.assertTrue(raised.exception.retryable)
        self.assertNotIn("backend-secret", str(raised.exception))

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_classifies_unknown_request_error(
        self,
        requests_post,
    ):
        requests_post.side_effect = requests.RequestException("backend-secret")

        with self.assertRaises(BackendIngestionError) as raised:
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.UNKNOWN_REMOTE_ERROR)
        self.assertTrue(raised.exception.retryable)
        self.assertNotIn("backend-secret", str(raised.exception))

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_rejects_invalid_json(self, requests_post):
        requests_post.return_value = FakeResponse(
            None,
            json_error=ValueError("raw backend response with backend-secret"),
        )

        with self.assertRaises(BackendIngestionError) as raised:
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
        self.assertFalse(raised.exception.retryable)
        self.assertEqual(raised.exception.http_status, 200)
        self.assertNotIn("backend-secret", str(raised.exception))

    @patch("mate_pipelines.backend.client.requests.post")
    def test_post_source_payload_to_backend_rejects_non_integer_http_status(
        self,
        requests_post,
    ):
        requests_post.return_value = FakeResponse({}, status_code="200")

        with self.assertRaises(BackendIngestionError) as raised:
            post_source_payload_to_backend(
                endpoint_url="http://backend/internal/v1/nara/source-payloads",
                request_payload=REQUEST_PAYLOAD,
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
        self.assertFalse(raised.exception.retryable)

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
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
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
    def test_fetch_license_limit_collection_targets_classifies_timeout(self, requests_get):
        requests_get.side_effect = requests.Timeout("timed out")

        with self.assertRaises(BackendTargetFetchError) as raised:
            fetch_license_limit_collection_targets(
                endpoint_url="http://backend/internal/targets",
                limit=50,
            )

        error = raised.exception
        self.assertEqual(error.remote_system, "MATE_BACKEND")
        self.assertEqual(error.error_type, RemoteErrorType.TIMEOUT)
        self.assertTrue(error.retryable)
        self.assertIsNone(error.http_status)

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
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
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
        backend_result = {
            "collectionRunId": 101,
            "runStatus": "RUNNING",
            "operation": "BID_NOTICE_LIST",
            "operationStatus": "COMPLETED",
            "totalNoticeCount": 12,
            "hasRowsCount": 0,
            "noRowsCount": 0,
            "failedCount": 0,
            "targetSummary": None,
            "duplicate": False,
        }
        requests_post.return_value = FakeResponse(
            {
                "isSuccess": True,
                "data": backend_result,
            }
        )

        response_payload = complete_collection_operation(
            endpoint_url="http://backend/internal/v1/nara/collection-runs/101/operations/BID_NOTICE_LIST/complete",
            collection_run_id=101,
            operation="BID_NOTICE_LIST",
            timeout_seconds=7,
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
        )

        self.assertEqual(response_payload, backend_result)
        requests_post.assert_called_once_with(
            "http://backend/internal/v1/nara/collection-runs/101/operations/BID_NOTICE_LIST/complete",
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": "Bearer token",
            },
            timeout=7,
        )

    @patch("mate_pipelines.backend.client.requests.post")
    def test_complete_collection_operation_rejects_contract_mismatches(self, requests_post):
        backend_result = {
            "collectionRunId": 101,
            "runStatus": "COMPLETED",
            "operation": "BASE_AMOUNT",
            "operationStatus": "COMPLETED",
            "totalNoticeCount": 1,
            "hasRowsCount": 1,
            "noRowsCount": 0,
            "failedCount": 0,
            "targetSummary": None,
            "duplicate": False,
        }
        invalid_results = (
            {**backend_result, "collectionRunId": 999},
            {**backend_result, "operation": "LICENSE_LIMIT"},
            {**backend_result, "operationStatus": "PENDING"},
            {**backend_result, "duplicate": "false"},
            {**backend_result, "failedCount": -1},
        )

        for invalid_result in invalid_results:
            with self.subTest(invalid_result=invalid_result):
                requests_post.return_value = FakeResponse(
                    {"isSuccess": True, "data": invalid_result}
                )
                with self.assertRaises(BackendCollectionRunError):
                    complete_collection_operation(
                        endpoint_url="http://backend/complete",
                        collection_run_id=101,
                        operation="BASE_AMOUNT",
                    )

    def test_get_total_notice_count_accepts_zero_and_positive_values(self):
        self.assertEqual(get_total_notice_count({"totalNoticeCount": 0}), 0)
        self.assertEqual(get_total_notice_count({"totalNoticeCount": 1}), 1)

    def test_get_total_notice_count_rejects_invalid_values(self):
        cases = (
            ({}, "integer"),
            ({"totalNoticeCount": None}, "integer"),
            ({"totalNoticeCount": True}, "integer"),
            ({"totalNoticeCount": "1"}, "integer"),
            ({"totalNoticeCount": -1}, "non-negative"),
        )

        for payload, message in cases:
            with self.subTest(payload=payload):
                with self.assertRaisesRegex(BackendCollectionRunError, message) as raised:
                    get_total_notice_count(payload)

                self.assertEqual(
                    raised.exception.error_type,
                    RemoteErrorType.CONTRACT_ERROR,
                )
                self.assertFalse(raised.exception.retryable)

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_collection_operation_readiness_validates_and_returns_snapshot(
        self,
        requests_get,
    ):
        requests_get.return_value = FakeResponse(
            {"isSuccess": True, "data": READINESS_PAYLOAD}
        )

        result = fetch_collection_operation_readiness(
            endpoint_url=(
                "http://backend/internal/v1/nara/collection-runs/101/"
                "operations/BID_NOTICE_LIST/readiness"
            ),
            collection_run_id=101,
            operation="BID_NOTICE_LIST",
            timeout_seconds=9,
            auth_token="token",  # noqa: S106 - 테스트용 가짜 토큰
        )

        self.assertEqual(result, READINESS_PAYLOAD)
        self.assertIsNot(result, READINESS_PAYLOAD)
        requests_get.assert_called_once_with(
            "http://backend/internal/v1/nara/collection-runs/101/"
            "operations/BID_NOTICE_LIST/readiness",
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": "Bearer token",
            },
            timeout=9,
        )

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_collection_operation_readiness_rejects_every_invalid_count_field(
        self,
        requests_get,
    ):
        count_fields = (
            "sourcePayloadCount",
            "pendingPayloadCount",
            "processedPayloadCount",
            "partiallyProcessedPayloadCount",
            "failedPayloadCount",
            "itemCount",
            "failedItemCount",
        )
        invalid_values = (None, True, "1", -1)

        for field_name in count_fields:
            for invalid_value in invalid_values:
                with self.subTest(field_name=field_name, invalid_value=invalid_value):
                    payload = dict(READINESS_PAYLOAD)
                    payload[field_name] = invalid_value
                    requests_get.return_value = FakeResponse(
                        {"isSuccess": True, "data": payload}
                    )

                    with self.assertRaises(BackendCollectionRunError) as raised:
                        fetch_collection_operation_readiness(
                            endpoint_url="http://backend/readiness",
                            collection_run_id=101,
                            operation="BID_NOTICE_LIST",
                        )

                    self.assertEqual(
                        raised.exception.error_type,
                        RemoteErrorType.CONTRACT_ERROR,
                    )
                    self.assertFalse(raised.exception.retryable)

        for field_name in count_fields:
            with self.subTest(field_name=field_name, invalid_value="missing"):
                payload = dict(READINESS_PAYLOAD)
                payload.pop(field_name)
                requests_get.return_value = FakeResponse(
                    {"isSuccess": True, "data": payload}
                )

                with self.assertRaises(BackendCollectionRunError):
                    fetch_collection_operation_readiness(
                        endpoint_url="http://backend/readiness",
                        collection_run_id=101,
                        operation="BID_NOTICE_LIST",
                    )

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_collection_operation_readiness_rejects_identity_and_ready_mismatches(
        self,
        requests_get,
    ):
        cases = (
            ("collectionRunId", None),
            ("collectionRunId", True),
            ("collectionRunId", 0),
            ("collectionRunId", 102),
            ("operation", None),
            ("operation", 1),
            ("operation", "LICENSE_LIMIT"),
            ("readyToComplete", None),
            ("readyToComplete", 0),
            ("readyToComplete", 1),
            ("readyToComplete", "false"),
        )

        for field_name, invalid_value in cases:
            with self.subTest(field_name=field_name, invalid_value=invalid_value):
                payload = dict(READINESS_PAYLOAD)
                payload[field_name] = invalid_value
                requests_get.return_value = FakeResponse(
                    {"isSuccess": True, "data": payload}
                )

                with self.assertRaises(BackendCollectionRunError) as raised:
                    fetch_collection_operation_readiness(
                        endpoint_url="http://backend/readiness",
                        collection_run_id=101,
                        operation="BID_NOTICE_LIST",
                    )

                self.assertEqual(
                    raised.exception.error_type,
                    RemoteErrorType.CONTRACT_ERROR,
                )
                self.assertFalse(raised.exception.retryable)

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_collection_operation_readiness_rejects_ready_with_pending_payloads(
        self,
        requests_get,
    ):
        requests_get.return_value = FakeResponse(
            {
                "isSuccess": True,
                "data": {
                    **READINESS_PAYLOAD,
                    "pendingPayloadCount": 1,
                    "readyToComplete": True,
                },
            }
        )

        with self.assertRaisesRegex(
            BackendCollectionRunError,
            "cannot be ready while source payloads are pending",
        ) as raised:
            fetch_collection_operation_readiness(
                endpoint_url="http://backend/readiness",
                collection_run_id=101,
                operation="BID_NOTICE_LIST",
            )

        self.assertEqual(raised.exception.error_type, RemoteErrorType.CONTRACT_ERROR)
        self.assertFalse(raised.exception.retryable)

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_collection_operation_readiness_rejects_malformed_common_response(
        self,
        requests_get,
    ):
        cases = (
            {"isSuccess": False, "code": "C006", "message": "not ready"},
            {"isSuccess": True},
            {"isSuccess": True, "data": []},
        )

        for response_payload in cases:
            with self.subTest(response_payload=response_payload):
                requests_get.return_value = FakeResponse(response_payload)

                with self.assertRaises(BackendCollectionRunError) as raised:
                    fetch_collection_operation_readiness(
                        endpoint_url="http://backend/readiness",
                        collection_run_id=101,
                        operation="BID_NOTICE_LIST",
                    )

                self.assertFalse(raised.exception.retryable)

    @patch("mate_pipelines.backend.client.requests.get")
    def test_fetch_collection_operation_readiness_classifies_transport_and_http_errors(
        self,
        requests_get,
    ):
        cases = (
            (requests.Timeout("token=backend-secret"), RemoteErrorType.TIMEOUT, True),
            (
                requests.ConnectionError("token=backend-secret"),
                RemoteErrorType.CONNECTION_ERROR,
                True,
            ),
        )

        for side_effect, error_type, retryable in cases:
            with self.subTest(error_type=error_type):
                requests_get.side_effect = side_effect

                with self.assertRaises(BackendCollectionRunError) as raised:
                    fetch_collection_operation_readiness(
                        endpoint_url="http://backend/readiness",
                        collection_run_id=101,
                        operation="BID_NOTICE_LIST",
                    )

                self.assertEqual(raised.exception.error_type, error_type)
                self.assertEqual(raised.exception.retryable, retryable)
                self.assertNotIn("backend-secret", str(raised.exception))

        requests_get.side_effect = None
        for status_code, error_type, retryable in (
            (408, RemoteErrorType.TIMEOUT, True),
            (429, RemoteErrorType.RATE_LIMITED, True),
            (503, RemoteErrorType.REMOTE_SERVER_ERROR, True),
            (400, RemoteErrorType.INVALID_REQUEST, False),
            (401, RemoteErrorType.AUTHENTICATION_ERROR, False),
            (403, RemoteErrorType.AUTHENTICATION_ERROR, False),
        ):
            with self.subTest(status_code=status_code):
                requests_get.return_value = FakeResponse({}, status_code=status_code)

                with self.assertRaises(BackendCollectionRunError) as raised:
                    fetch_collection_operation_readiness(
                        endpoint_url="http://backend/readiness",
                        collection_run_id=101,
                        operation="BID_NOTICE_LIST",
                    )

                self.assertEqual(raised.exception.error_type, error_type)
                self.assertEqual(raised.exception.retryable, retryable)
                self.assertEqual(raised.exception.http_status, status_code)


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
