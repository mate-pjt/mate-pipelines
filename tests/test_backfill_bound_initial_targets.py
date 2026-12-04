import copy
import unittest
from unittest.mock import patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_initial_target_client import create_bound_initial_targets

from tests import test_backfill_bound_details as fixtures


class BoundInitialTargetTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.BoundDetailClientTests()
        self.fixture.setUp()
        self.context = self.fixture.context
        self.notices = [
            {"bidNoticeId": 7, "bidNtceNo": "TESTNOTICE", "bidNtceOrd": "00", "businessType": "CONSTRUCTION"}
        ]
        self.data = {
            "collectionRunId": 42,
            "operation": "BASE_AMOUNT",
            "phase": "BASE_AMOUNT",
            "selectedAt": "2026-09-12T10:01:01.123456789+09:00",
            "selectedTargetCount": 1,
            "blockedNoticeCount": 0,
            "duplicate": False,
            "targets": [
                {
                    "targetId": 3,
                    "bidNoticeId": 7,
                    "bidNoticeNo": "TESTNOTICE",
                    "bidNoticeOrder": "00",
                    "businessType": "CONSTRUCTION",
                    "sourceOperation": "BASE_AMOUNT",
                    "requestKey": "initial-request-key",
                    "selectionOrigin": "INITIAL",
                    "nextCheckAt": None,
                }
            ],
        }

    def fetch(self, data, phase="BASE_AMOUNT"):
        with patch("mate_pipelines.backfill.bound_initial_target_client.requests.post",
                   return_value=self.fixture.fixture.response(data)) as post:
            result = create_bound_initial_targets("https://fixture.invalid", context=self.context,
                phase=phase, notices=self.notices)
        return result, post

    def test_exact_owner_and_initial_null_schedule_are_preserved(self):
        result, post = self.fetch(self.data)
        self.assertEqual(result, self.data)
        self.assertTrue(post.call_args.args[0].endswith("/attempts/3/initial-targets/BASE_AMOUNT"))
        self.assertEqual(post.call_args.kwargs["json"], {"requestId": "1", "targetId": "2", "runId": 42,
            "claimKey": self.context.claim_key(), "generation": "1"})
        self.assertEqual(post.call_args.kwargs["timeout"], 10)
        self.assertTrue(post.call_args.kwargs["stream"])

    def test_zero_marker_and_blocked_are_not_collapsed_to_same_result(self):
        for blocked in (0, 1):
            data = {
                **self.data,
                "targets": [],
                "selectedTargetCount": 0,
                "blockedNoticeCount": blocked,
                "duplicate": True,
            }
            self.assertEqual(self.fetch(data)[0]["blockedNoticeCount"], blocked)

    def test_identity_schedule_source_and_count_drift_are_rejected(self):
        for update in ({"nextCheckAt": "2026-09-13T00:00:00Z"}, {"selectionOrigin": "RECHECK"},
                       {"bidNoticeId": 8}, {"bidNoticeNo": "OUTSIDE"}, {"sourceOperation": "A_VALUE"}):
            data = copy.deepcopy(self.data)
            data["targets"][0].update(update)
            with self.subTest(update=update), self.assertRaises(BackendCollectionRunError):
                self.fetch(data)
        for update in ({"selectedTargetCount": True}, {"blockedNoticeCount": 1}, {"collectionRunId": 99},
                       {"selectedAt": "2026-02-30T00:00:00Z"}, {"phase": "A_VALUE"}):
            with self.subTest(update=update), self.assertRaises(BackendCollectionRunError):
                self.fetch({**self.data, **update})

    def test_summary_uses_business_specific_existing_source_enum(self):
        data = copy.deepcopy(self.data)
        data.update(operation="BID_RESULT", phase="BID_RESULT_SUMMARY")
        data["targets"][0]["sourceOperation"] = "GET_OPENG_RESULT_LIST_INFO_CNSTWK"
        self.assertEqual(self.fetch(data, "BID_RESULT_SUMMARY")[0], data)
        data["targets"][0]["sourceOperation"] = "GET_OPENG_RESULT_LIST_INFO_THNG"
        with self.assertRaises(BackendCollectionRunError):
            self.fetch(data, "BID_RESULT_SUMMARY")
