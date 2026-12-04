import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import Mock, patch

from mate_pipelines.backfill.bound_result_pages import (
    BoundResultSourceFailure,
    collect_bound_result_pages,
    initial_summary_target,
)
from mate_pipelines.backfill.page_runtime import BackfillRuntime
from mate_pipelines.nara.bid_notice_sources import BidNoticeBusinessType
from mate_pipelines.nara.client import NaraApiError
from mate_pipelines.remote_errors import RemoteErrorType

from tests import test_backfill_bound_initial_targets as fixtures


class BoundResultPageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundInitialTargetTests()
        fixture.setUp()
        self.context = replace(fixture.context, plan=replace(fixture.context.plan, page_size=10))
        target = {**fixture.data["targets"][0], "sourceOperation": "GET_OPENG_RESULT_LIST_INFO_CNSTWK"}
        self.target = initial_summary_target(self.context, target)
        self.runtime = BackfillRuntime(
            "https://backend.invalid", {"BID_RESULT": "https://apis.data.go.kr/1230000/as/ScsbidInfoService"}, "fixture"
        )

    def execute(self):
        return collect_bound_result_pages(context=self.context, runtime=self.runtime, target=self.target,
            assert_claim_active=Mock(), collect_with_retry=lambda call: call())

    def fetched(self, page):
        return SimpleNamespace(
            source_operation=self.target["sourceOperation"],
            business_type=BidNoticeBusinessType.CONSTRUCTION,
            request_params={"pageNo": page, "numOfRows": 10},
            payload_json={
                "response": {
                    "header": {"resultCode": "00"},
                    "body": {"totalCount": 21, "items": [{"bidNtceNo": "TESTNOTICE"}] * (1 if page == 3 else 10)},
                }
            },
        )

    def test_existing_page_key_count_and_owner_ingress_boundary_are_reused(self):
        fetched = [self.fetched(page) for page in (1, 2, 3)]
        with patch("mate_pipelines.backfill.bound_result_pages.fetch_bid_result_notice_page", side_effect=fetched), \
                patch("mate_pipelines.backfill.bound_result_pages.post_bound_source_payload") as post:
            self.assertEqual(self.execute(), {"pageCount": 3, "totalCount": 21})
        payloads = [call.kwargs["payload"] for call in post.call_args_list]
        self.assertEqual(
            [payload["requestKey"] for payload in payloads],
            ["initial-request-key:page=1", "initial-request-key:page=2", "initial-request-key:page=3"],
        )
        self.assertTrue(all(payload["targetId"] == 3 and payload["targetPageCount"] == 3 for payload in payloads))
        self.assertIs(payloads[0]["payloadJson"], fetched[0].payload_json)

    def test_result_official_page_size_cap_does_not_change_list_plan(self):
        self.context = replace(self.context, plan=replace(self.context.plan, page_size=1000))
        fetched = self.fetched(1)
        with (
            patch(
                "mate_pipelines.backfill.bound_result_pages.fetch_bid_result_notice_page", return_value=fetched
            ) as fetch,
            patch("mate_pipelines.backfill.bound_result_pages.post_bound_source_payload"),
        ):
            self.execute()
        self.assertEqual(fetch.call_args.kwargs["num_of_rows"], 999)
        self.assertEqual(self.context.plan.page_size, 1000)

    def test_source_failure_keeps_actual_page_but_ingress_error_does_not(self):
        with (
            patch(
                "mate_pipelines.backfill.bound_result_pages.fetch_bid_result_notice_page",
                side_effect=[
                    self.fetched(1),
                    NaraApiError("private", error_type=RemoteErrorType.AUTHENTICATION_ERROR, retryable=False),
                ],
            ),
            patch("mate_pipelines.backfill.bound_result_pages.post_bound_source_payload"),
        ):
            with self.assertRaises(BoundResultSourceFailure) as caught:
                self.execute()
        self.assertEqual(caught.exception.page_no, 2)
        self.assertEqual(caught.exception.error_type, RemoteErrorType.AUTHENTICATION_ERROR)
        self.assertFalse(caught.exception.retryable)
        self.assertNotIn("private", str(caught.exception))
        with patch(
            "mate_pipelines.backfill.bound_result_pages.fetch_bid_result_notice_page", side_effect=ValueError("local")
        ):
            with self.assertRaises(ValueError):
                self.execute()
        with (
            patch(
                "mate_pipelines.backfill.bound_result_pages.fetch_bid_result_notice_page", return_value=self.fetched(1)
            ),
            patch(
                "mate_pipelines.backfill.bound_result_pages.post_bound_source_payload",
                side_effect=ValueError("delivery"),
            ),
        ):
            with self.assertRaises(ValueError):
                self.execute()
