import unittest
from dataclasses import replace
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_initial_base_page import collect_bound_initial_base_page
from mate_pipelines.backfill.page_runtime import BackfillRuntime

from tests import test_backfill_bound_initial_targets as fixtures


class BoundInitialBasePageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundInitialTargetTests()
        fixture.setUp()
        self.target = fixture.data["targets"][0]
        self.context = replace(fixture.context, plan=replace(fixture.context.plan, page_size=100))
        self.runtime = BackfillRuntime("https://backend.invalid", {"BASE_AMOUNT:CONSTRUCTION": "https://base.invalid",
            "A_VALUE": "https://a.invalid"}, "fixture-key", "fixture-token")

    def execute(self):
        return collect_bound_initial_base_page(context=self.context, runtime=self.runtime, target=self.target,
            assert_claim_active=Mock(), collect_with_retry=lambda call: call())

    def test_initial_null_schedule_and_server_key_survive_existing_collector(self):
        raw = {"payload": {"response": {"header": {"resultCode": "00"}, "body": {"totalCount": 0, "items": []}}}}
        with (
            patch(
                "mate_pipelines.backfill.bound_initial_base_page.collect_automatic_base_amount_source_payload",
                return_value=raw,
            ) as collect,
            patch(
                "mate_pipelines.backfill.bound_initial_base_page.post_bound_source_payload",
                return_value={"status": "RECEIVED"},
            ) as post,
        ):
            self.assertEqual(self.execute(), {"status": "RECEIVED"})
        self.assertIsNone(collect.call_args.kwargs["next_check_at"])
        self.assertEqual(collect.call_args.kwargs["request_key"], self.target["requestKey"])
        self.assertIs(post.call_args.kwargs["payload"], raw)

    def test_multiple_or_missing_rows_are_rejected_before_ingress(self):
        for total, items in ((101, [{}] * 100), (1, [])):
            raw = {
                "payload": {"response": {"header": {"resultCode": "00"}, "body": {"totalCount": total, "items": items}}}
            }
            with (
                patch(
                    "mate_pipelines.backfill.bound_initial_base_page.collect_automatic_base_amount_source_payload",
                    return_value=raw,
                ),
                patch("mate_pipelines.backfill.bound_initial_base_page.post_bound_source_payload") as post,
            ):
                with self.assertRaises(BackendCollectionRunError):
                    self.execute()
                post.assert_not_called()
