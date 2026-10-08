import copy
import hashlib
import json
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import requests

from mate_pipelines.backend import industry_master_client as client


class BackendWireFixtureTests(unittest.TestCase):
    """Backend DB 상태 전이·HTTP 직렬화로 검증된 fixture를 실제 client에서 소비한다."""

    @classmethod
    def setUpClass(cls):
        cls.fixture_bytes = (Path(__file__).parent / "fixtures" / "mat262-wire-contract.json").read_bytes()
        cls.fixture = json.loads(cls.fixture_bytes)
        cls.cases = {case["id"]: case for case in cls.fixture["cases"]}
        cls.producer_key = cls.cases["register"]["requestJson"]["producerRunKey"]
        cls.run_id = cls.cases["register"]["response"]["envelope"]["data"]["syncRunId"]

    def test_fixture_provenance_and_coverage(self):
        self.assertEqual(hashlib.sha256(self.fixture_bytes).hexdigest(),
            "45209ba637a8d48b474cbfc76164af9ecfb119971fa65ab051de16dbaa56abde")
        self.assertEqual(self.fixture["backendBaseCommit"], "e9f2d94918a9c1cbcdba64c89941e5023284463c")
        self.assertEqual(self.fixture["verificationTest"],
            "IndustryMasterSyncWireContractTest.actualHttpSerializationMatchesSharedFixture")
        self.assertIs(self.fixture["syntheticDataOnly"], True)
        self.assertEqual(self.fixture["schemaVersion"], 1)
        self.assertEqual(len(self.fixture["cases"]), 19)
        self.assertEqual(set(self.cases), {
            "register", "initial_get", "page1_ingest", "processing_get", "processing_duplicate_ingest",
            "payload_processing_get", "partial_get", "partial_duplicate_ingest", "payload_partial_get",
            "page2_ingest", "ready_get", "stale_completion_error", "completion", "applied_get",
            "completion_replay", "committed_duplicate_ingest", "unknown_completion_field_error",
            "unauthorized_completion_error", "page_content_conflict_error",
        })
        # 개별 payload 조회 2건은 MAT-262가 호출하지 않는 Backend 관측 API다.
        self.assertEqual({c["id"] for c in self.cases.values() if c["kind"] == "payload"},
            {"payload_processing_get", "payload_partial_get"})
        self.assertEqual(sum(c["kind"] == "error" for c in self.cases.values()), 4)

    def _consume(self, case):
        url = "http://backend.test" + case["path"]
        body = case["requestJson"]
        options = {"auth_token": "synthetic"} if case["auth"] == "internal" else {}
        if case["kind"] == "register":
            return client.register_sync_run(url, body["producerRunKey"], body["numOfRows"], **options)
        if case["path"].endswith("/ingest"):
            return client.ingest_page(url, body, **options)
        if case["method"] == "GET":
            return client.fetch_sync_run(url, self.run_id, self.producer_key, **options)
        if case["id"] == "unknown_completion_field_error":
            # 공개 completion 함수는 force를 만들지 않는다. 실제 오류 응답은 공통 client transport로 검증한다.
            return client._request(requests.post, url, body=body, **options)
        return client.complete_sync_run(url, self.run_id, self.producer_key, body["expectedRunRevision"], **options)

    def _assert_request(self, request, case):
        self.assertEqual(request.call_count, 1)
        self.assertEqual(request.call_args.args, ("http://backend.test" + case["path"],))
        self.assertEqual(request.call_args.kwargs.get("json"), case["requestJson"])
        self.assertEqual(request.call_args.kwargs["timeout"], 10)
        self.assertTrue(request.call_args.kwargs["stream"])
        expected_auth = "Bearer synthetic" if case["auth"] == "internal" else None
        self.assertEqual(request.call_args.kwargs["headers"].get("Authorization"), expected_auth)

    def test_actual_success_responses_preserve_backend_state(self):
        cases = [c for c in self.cases.values() if c["kind"] not in {"payload", "error"}]
        self.assertEqual(len(cases), 13)
        for case in cases:
            with self.subTest(case=case["id"]):
                wire = case["response"]
                res = response(wire["envelope"], wire["httpStatus"], envelope=False)
                original = copy.deepcopy(case)
                with patch.object(requests, case["method"].lower(), return_value=res) as request:
                    self.assertEqual(self._consume(case), wire["envelope"]["data"])
                self._assert_request(request, case)
                self.assertEqual(case, original)
                res.close.assert_called_once()
        self.assertEqual(self.cases["completion"]["response"], self.cases["completion_replay"]["response"])
        self.assertNotEqual(self.cases["completion"]["requestJson"], self.cases["completion_replay"]["requestJson"])

    def test_actual_error_responses_are_permanent_failures(self):
        for case in (c for c in self.cases.values() if c["kind"] == "error"):
            with self.subTest(case=case["id"]):
                wire = case["response"]
                res = response(wire["envelope"], wire["httpStatus"], envelope=False)
                with patch.object(requests, case["method"].lower(), return_value=res) as request:
                    with self.assertRaises(client.IndustrySyncContractError) as raised:
                        self._consume(case)
                self._assert_request(request, case)
                self.assertEqual(raised.exception.http_status, wire["httpStatus"])
                self.assertFalse(raised.exception.retryable)
                self.assertNotIn(wire["envelope"]["message"], str(raised.exception))
                res.close.assert_called_once()


def state(**changes):
    result = {
        "syncRunId": 12, "producerRunKey": "producer", "runRevision": 7,
        "runStatus": "INCOMPLETE", "relationPublicationStatus": "WAITING_FOR_RUN",
        "totalCount": 3, "expectedPageCount": 2, "sourcePayloadCount": 2,
        "missingPageCount": 0, "pendingPayloadCount": 0, "processedPayloadCount": 1,
        "partiallyProcessedPayloadCount": 1, "failedPayloadCount": 0,
        **dict.fromkeys(client.FINAL_COUNTS),
    }
    result.update(changes)
    return result


def applied(**changes):
    return state(**{
        "runStatus": "APPLIED", "relationPublicationStatus": "COMMITTED",
        **dict.fromkeys(client.FINAL_COUNTS, 0), **changes,
    })


def response(data, status=200, envelope=True):
    result = Mock(status_code=status)
    result.iter_content.return_value = [json.dumps({"isSuccess": True, "data": data} if envelope else data).encode()]
    return result


class IndustryClientTests(unittest.TestCase):
    def test_registration_fixed_full_contract_and_compact_response(self):
        with patch.object(requests, "post", return_value=response({
            "syncRunId": 12, "producerRunKey": "producer", "previousAppliedRunId": None,
        })) as post:
            result = client.register_sync_run("http://backend.test/sync-runs", "producer", 999, auth_token="synthetic")
        self.assertEqual(result["syncRunId"], 12)
        body = post.call_args.kwargs["json"]
        self.assertEqual(body, {"producerRunKey": "producer", "scope": "FULL", "firstPageNo": 1,
            "numOfRows": 999, "source": "NARA", "operation": "getIndstrytyBaseLawrgltInfoList", "requestParams": {"type": "json"}})
        self.assertTrue(post.call_args.kwargs["stream"])
        self.assertEqual(post.call_args.kwargs["headers"]["Authorization"], "Bearer synthetic")

    def test_strict_envelope_registration_ids_and_timeout(self):
        valid = {"syncRunId": 12, "producerRunKey": "producer", "previousAppliedRunId": None}
        bad = [valid, {"success": True, "data": valid}, {"isSuccess": False, "data": valid},
            {"isSuccess": True, "data": {**valid, "syncRunId": True}},
            {"isSuccess": True, "data": {**valid, "producerRunKey": "raw-secret"}},
            {"isSuccess": True, "data": {"syncRunId": 12, "producerRunKey": "producer"}}]
        for body in bad:
            with self.subTest(body=body), patch.object(requests, "post", return_value=response(body, envelope=False)):
                with self.assertRaises(client.IndustrySyncContractError) as error:
                    client.register_sync_run("http://backend.test", "producer", 999)
                self.assertNotIn("raw-secret", str(error.exception))
        for timeout in (0, 31, True, "10"):
            with patch.object(requests, "post") as post, self.assertRaises(client.IndustrySyncContractError):
                client.register_sync_run("http://backend.test", "producer", 999, timeout_seconds=timeout)
            post.assert_not_called()

    def test_bounded_transport_and_safe_error_classification(self):
        for status in (400, 401, 403, 404, 409, 408, 429, 500, 503, 201):
            res = response({"raw": "sensitive"}, status)
            with patch.object(requests, "get", return_value=res), self.assertRaises(client.IndustrySyncContractError) as error:
                client.fetch_sync_run("http://backend.test", 12, "producer")
            self.assertEqual(error.exception.retryable, status in (408, 429, 500, 503))
            self.assertNotIn("sensitive", str(error.exception))
            res.close.assert_called_once()
        for exc in (requests.Timeout("sensitive"), requests.ConnectionError("sensitive")):
            with patch.object(requests, "get", side_effect=exc), self.assertRaises(client.IndustrySyncContractError) as error:
                client.fetch_sync_run("http://backend.test", 12, "producer")
            self.assertTrue(error.exception.retryable)
            self.assertNotIn("sensitive", str(error.exception))
        res = response({})
        res.iter_content.return_value = [b"x" * (1024 * 1024 + 1)]
        with patch.object(requests, "get", return_value=res), self.assertRaises(client.IndustrySyncContractError):
            client.fetch_sync_run("http://backend.test", 12, "producer")
        res.close.assert_called_once()

    def test_run_counts_states_and_applied_proof(self):
        self.assertEqual(client.validate_run_state(state(), 12, "producer")["partiallyProcessedPayloadCount"], 1)
        self.assertEqual(client.validate_run_state(applied(), 12, "producer")["runStatus"], "APPLIED")
        for name in ("runRevision", "totalCount", "expectedPageCount", *client.PAGE_COUNTS, *client.FINAL_COUNTS):
            for bad in (-1, True, "0"):
                with self.subTest(field=name, bad=bad), self.assertRaises(client.IndustrySyncContractError):
                    client.validate_run_state(applied(**{name: bad}), 12, "producer")
            missing = applied(); del missing[name]
            with self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(missing, 12, "producer")
        for change in ({"runStatus": []}, {"runStatus": "UNKNOWN"}, {"syncRunId": 13},
            {"totalCount": 0}, {"finalDeferredRelationItemCount": 1}, {"finalUnresolvedItemCount": 1},
            {"resolvedNameCount": None}, {"pendingPayloadCount": 1}, {"relationPublicationStatus": "WAITING_FOR_RUN"}):
            with self.subTest(change=change), self.assertRaises(client.IndustrySyncContractError):
                client.validate_run_state(applied(**change), 12, "producer")
        initial = state(totalCount=None, expectedPageCount=None, missingPageCount=None,
            sourcePayloadCount=0, processedPayloadCount=0, partiallyProcessedPayloadCount=0)
        self.assertIsNone(client.validate_run_state(initial, 12, "producer")["totalCount"])

    def test_completion_retry_repeats_revision_body(self):
        with patch.object(requests, "post", side_effect=[requests.Timeout(), response(applied())]) as post:
            with self.assertRaises(client.IndustrySyncContractError):
                client.complete_sync_run("http://backend.test/completion", 12, "producer", 6)
            client.complete_sync_run("http://backend.test/completion", 12, "producer", 6)
        self.assertEqual([call.kwargs["json"] for call in post.call_args_list], [{"expectedRunRevision": 6}] * 2)

    def test_ingest_preserves_body_and_rejects_wrong_membership(self):
        payload = {"syncRunId": 12, "pageNo": 1, "requestKey": "key", "payloadJson": {"raw": "original"}, "fetchedAt": "fixed"}
        data = {"syncRunId": 12, "pageNo": 1, "requestKey": "key", "sourcePayloadId": 5, "processingJobId": 6,
            "status": "PARTIALLY_PROCESSED", "relationPublicationStatus": "WAITING_FOR_RUN", "duplicate": False,
            **dict.fromkeys(client.INGEST_COUNTS, 0)}
        original = copy.deepcopy(payload)
        with patch.object(requests, "post", return_value=response(data)) as post:
            self.assertEqual(client.ingest_page("http://backend.test", payload)["status"], "PARTIALLY_PROCESSED")
        self.assertIs(post.call_args.kwargs["json"], payload)
        self.assertEqual(payload, original)
        for change in ({"pageNo": 2}, {"syncRunId": 13}, {"processingJobId": None}, {"status": "FAILED"},
            {"status": "PARTIAL"}, {"status": "PROCESSING"}, {"status": "UNKNOWN"},
            {"relationPublicationStatus": "UNKNOWN"}, {"relationPublicationStatus": "LEGACY_OBSERVATION_ONLY"},
            {"relationPublicationStatus": "BLOCKED"}, {"requestKey": "raw"}, {"duplicate": 1}):
            with patch.object(requests, "post", return_value=response({**data, **change})), self.assertRaises(client.IndustrySyncContractError):
                client.ingest_page("http://backend.test", payload)
        for field in ("syncRunId", "pageNo", "sourcePayloadId", "processingJobId", *client.INGEST_COUNTS):
            for invalid in (True, "1", -1, None):
                with self.subTest(field=field, invalid=invalid), \
                     patch.object(requests, "post", return_value=response({**data, field: invalid})), \
                     self.assertRaises(client.IndustrySyncContractError):
                    client.ingest_page("http://backend.test", payload)
        for field in data:
            missing = {name: value for name, value in data.items() if name != field}
            with self.subTest(missing=field), patch.object(requests, "post", return_value=response(missing)), \
                 self.assertRaises(client.IndustrySyncContractError):
                client.ingest_page("http://backend.test", payload)
