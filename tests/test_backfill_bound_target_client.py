import unittest
from unittest.mock import patch

from mate_pipelines.backfill.bound_target_client import (
    create_bound_target_snapshot,
    fetch_bound_result_readiness,
    report_bound_target_failure,
)

from tests import test_backfill_bound_initial_base_page as fixtures


class BoundTargetClientTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundInitialBasePageTests()
        fixture.setUp()
        self.context, self.runtime, self.target = fixture.context, fixture.runtime, fixture.target

    def test_existing_snapshot_writer_receives_nested_owner_not_new_run(self):
        for operation, path in (("PURCHASE_ITEM", "purchase_item_client.create_purchase_item_target_snapshot"),
                                ("BID_RESULT", "bid_result_client.create_bid_result_detail_targets")):
            with patch(
                "mate_pipelines.backfill.bound_target_client." + path, return_value={"duplicate": True}
            ) as create:
                self.assertEqual(
                    create_bound_target_snapshot(context=self.context, runtime=self.runtime, operation=operation),
                    {"duplicate": True},
                )
                self.assertEqual(create.call_args.kwargs["collection_run_id"], 42)
                self.assertEqual(create.call_args.kwargs["range_ownership"], {"attemptId": "3",
                    "claimKey": self.context.claim_key(), "generation": "1"})

    def test_initial_base_failure_keeps_null_next_check_and_existing_target_key(self):
        with patch(
            "mate_pipelines.backfill.bound_target_client.base_amount_client.report_base_amount_automatic_collection_failure"
        ) as report:
            report_bound_target_failure(
                context=self.context, runtime=self.runtime, operation="BASE_AMOUNT", target=self.target
            )
        self.assertIsNone(report.call_args.kwargs["next_check_at"])
        self.assertEqual(report.call_args.kwargs["request_key"], self.target["requestKey"])
        self.assertEqual(report.call_args.kwargs["error_code"], "BOUND_DETAIL_SOURCE_FAILED")

    def test_result_readiness_uses_existing_phase_validator_and_same_run(self):
        with patch("mate_pipelines.backfill.bound_target_client.bid_result_client.fetch_bid_result_readiness",
                   return_value={"bidResultStage": {}}) as fetch:
            self.assertEqual(
                fetch_bound_result_readiness(context=self.context, runtime=self.runtime), {"bidResultStage": {}}
            )
        self.assertTrue(fetch.call_args.args[0].endswith("/collection-runs/42/operations/BID_RESULT/readiness"))
        self.assertEqual(fetch.call_args.kwargs["collection_run_id"], 42)
        self.assertEqual(fetch.call_args.kwargs["timeout_seconds"], 10)
