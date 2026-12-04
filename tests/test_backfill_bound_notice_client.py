import copy
import unittest
from dataclasses import replace
from unittest.mock import patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_contract import profile_operations
from mate_pipelines.backfill.bound_notice_client import fetch_bound_notice_page

from tests import test_backfill_bound_client as fixtures


class BoundNoticeClientTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.BoundClientTests()
        self.fixture.setUp()
        self.context = replace(self.fixture.bound, collection_profile="LIST_WITH_DETAILS",
            expected_operations=profile_operations("LIST_WITH_DETAILS", self.fixture.plan))
        self.data = {"runId": 42, "notices": [{"bidNoticeId": 7, "bidNtceNo": "R26TEST00001",
            "bidNtceOrd": "00", "businessType": "CONSTRUCTION"}], "hasNext": True, "nextAfterBidNoticeId": 7}

    def fetch(self, data, **kwargs):
        with patch("mate_pipelines.backfill.bound_notice_client.requests.get",
                   return_value=self.fixture.response(data)) as get:
            result = fetch_bound_notice_page("https://fixture.invalid", context=self.context, **kwargs)
        return result, get

    def test_exact_identity_cursor_and_transport_limits(self):
        result, get = self.fetch(self.data, after_bid_notice_id=3)
        self.assertEqual(result, self.data)
        self.assertTrue(get.call_args.args[0].endswith("/attempts/3/notices"))
        self.assertEqual(get.call_args.kwargs["params"],
            {"requestId": "1", "targetId": "2", "limit": 1000, "afterBidNoticeId": 3})
        self.assertEqual(get.call_args.kwargs["timeout"], 10)
        self.assertTrue(get.call_args.kwargs["stream"])

    def test_explicit_empty_is_valid_but_missing_and_cursor_contradictions_are_not(self):
        empty = {"runId": 42, "notices": [], "hasNext": False, "nextAfterBidNoticeId": None}
        self.assertEqual(self.fetch(empty)[0], empty)
        for patch_data in ({"hasNext": True}, {"nextAfterBidNoticeId": 3}, {"runId": 43}, {"notices": None}):
            with self.subTest(patch_data=patch_data), self.assertRaises(BackendCollectionRunError):
                self.fetch({**empty, **patch_data})

    def test_invalid_rows_and_nonadvancing_cursors_fail_closed(self):
        for mutation in ({"bidNoticeId": 3}, {"bidNoticeId": True}, {"businessType": "UNKNOWN"},
                         {"bidNtceNo": " "}, {"bidNtceOrd": "0000"}):
            data = copy.deepcopy(self.data)
            data["notices"][0].update(mutation)
            with self.subTest(mutation=mutation), self.assertRaises(BackendCollectionRunError):
                self.fetch(data, after_bid_notice_id=3)
        for rows in ([self.data["notices"][0]] * 2, self.data["notices"] * 1001):
            with self.assertRaises(BackendCollectionRunError):
                self.fetch({**self.data, "notices": rows})

    def test_list_only_and_invalid_cursor_do_not_issue_http(self):
        with patch("mate_pipelines.backfill.bound_notice_client.requests.get") as get:
            for context, cursor in ((self.fixture.bound, None), (self.context, 0), (self.context, True)):
                with self.assertRaises(BackendCollectionRunError):
                    fetch_bound_notice_page("https://fixture.invalid", context=context, after_bid_notice_id=cursor)
            get.assert_not_called()
