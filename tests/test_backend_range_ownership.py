import unittest
from unittest.mock import patch

from mate_pipelines.backend.base_amount_client import report_base_amount_automatic_collection_failure
from mate_pipelines.backend.range_ownership import range_owner_body

from tests import test_backfill_bound_details as fixtures


class BackendRangeOwnerTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundDetailClientTests()
        fixture.setUp()
        self.owner = {"attemptId": "3", "claimKey": fixture.context.claim_key(), "generation": "1"}

    def test_exact_owner_and_legacy_omission(self):
        self.assertEqual(range_owner_body(None), {})
        self.assertEqual(range_owner_body(self.owner), {"rangeOwnership": self.owner})
        for patch_value in ({"attemptId": "03"}, {"generation": 1}, {"claimKey": "bad"}, {"extra": "x"}):
            with self.assertRaises(ValueError):
                range_owner_body({**self.owner, **patch_value})

    def test_null_schedule_requires_owner_without_weakening_legacy_recheck(self):
        kwargs = dict(request_key="initial", collection_run_id=42, bid_notice_id=7, business_type="CONSTRUCTION",
            target_type="BASE_AMOUNT", next_check_at=None, error_code="SOURCE_FAILED", error_message="Source failed")
        with patch("mate_pipelines.backend.base_amount_client._request_backend_json") as post:
            with self.assertRaises(ValueError):
                report_base_amount_automatic_collection_failure("https://fixture.invalid", **kwargs)
            post.assert_not_called()
            with (
                patch("mate_pipelines.backend.base_amount_client._unwrap_backend_response", return_value={}),
                patch(
                    "mate_pipelines.backend.base_amount_client._validate_collection_failure_response", return_value={}
                ),
            ):
                report_base_amount_automatic_collection_failure(
                    "https://fixture.invalid", **kwargs, range_ownership=self.owner
                )
            self.assertIsNone(post.call_args.kwargs["json"]["nextCheckAt"])
            self.assertEqual(post.call_args.kwargs["json"]["rangeOwnership"], self.owner)
