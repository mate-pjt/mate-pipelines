import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_detail_execution import execute_bound_details

from tests import test_backfill_bound_detail_pages as fixtures


class BoundDetailExecutionTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundRestrictionPageTests()
        fixture.setUp()
        self.context, self.runtime = fixture.context, fixture.runtime
        self.states = {operation: "PENDING" for operation in self.context.expected_operations}
        self.lease = Mock()
        self.lease.reconcile.side_effect = lambda: {"runId": 42, "operationStates": [
            {"operation": operation, "status": status} for operation, status in self.states.items()]}
        self.page = {"runId": 42, "notices": [], "hasNext": False, "nextAfterBidNoticeId": None}
        self.calls = []

    def complete(self, *args, **kwargs):
        operation = kwargs["operation"]
        self.calls.append(operation)
        self.states[operation] = "COMPLETED"
        return {"operation": operation, "operationStatus": "COMPLETED"}

    def execute(self, driver=None):
        return execute_bound_details(context=self.context, runtime=self.runtime, lease=self.lease,
            collect_with_retry=lambda call: call(), execute_target_stage=driver or self.complete)

    def test_list_completion_then_fixed_order_and_actual_final_states(self):
        with (
            patch("mate_pipelines.backfill.bound_detail_execution.complete_bound_operation", side_effect=self.complete),
            patch("mate_pipelines.backfill.bound_detail_execution.fetch_bound_notice_page", return_value=self.page),
            patch(
                "mate_pipelines.backfill.bound_detail_execution.execute_bound_restriction_stage",
                side_effect=self.complete,
            ),
        ):
            self.assertTrue(self.execute())
        self.assertEqual(self.calls, list(self.context.expected_operations))

    def test_prior_failed_dimension_is_preserved_and_other_dimensions_continue(self):
        self.states.update(BID_NOTICE_LIST="COMPLETED", LICENSE_LIMIT="PARTIALLY_FAILED")
        with (
            patch("mate_pipelines.backfill.bound_detail_execution.complete_bound_operation") as complete,
            patch("mate_pipelines.backfill.bound_detail_execution.fetch_bound_notice_page", return_value=self.page),
            patch(
                "mate_pipelines.backfill.bound_detail_execution.execute_bound_restriction_stage",
                side_effect=self.complete,
            ),
        ):
            self.assertFalse(self.execute())
        complete.assert_not_called()
        self.assertEqual(self.states["LICENSE_LIMIT"], "PARTIALLY_FAILED")
        self.assertEqual(self.states["BID_RESULT"], "COMPLETED")

    def test_lost_list_completion_response_uses_actual_completed_state(self):
        def lost(*args, **kwargs):
            self.states["BID_NOTICE_LIST"] = "COMPLETED"
            raise RuntimeError("response lost")

        with (
            patch(
                "mate_pipelines.backfill.bound_detail_execution.complete_bound_operation", side_effect=lost
            ) as complete,
            patch("mate_pipelines.backfill.bound_detail_execution.fetch_bound_notice_page", return_value=self.page),
            patch(
                "mate_pipelines.backfill.bound_detail_execution.execute_bound_restriction_stage",
                side_effect=self.complete,
            ),
        ):
            self.assertTrue(self.execute())
            complete.assert_called_once()

    def test_local_driver_success_does_not_replace_missing_db_completion(self):
        self.states.update(BID_NOTICE_LIST="COMPLETED", LICENSE_LIMIT="COMPLETED", PARTICIPATION_REGION="COMPLETED")
        with patch("mate_pipelines.backfill.bound_detail_execution.fetch_bound_notice_page", return_value=self.page):
            self.assertFalse(self.execute(driver=Mock(return_value={"operationStatus": "COMPLETED"})))

    def test_failed_list_and_duplicate_frozen_notices_never_start_details(self):
        self.states["BID_NOTICE_LIST"] = "FAILED"
        driver = Mock()
        with patch("mate_pipelines.backfill.bound_detail_execution.fetch_bound_notice_page") as fetch:
            self.assertFalse(self.execute(driver))
            fetch.assert_not_called()
        self.states["BID_NOTICE_LIST"] = "COMPLETED"
        row = {"bidNoticeId": 1, "bidNtceNo": "TEST", "bidNtceOrd": "00", "businessType": "CONSTRUCTION"}
        pages = [{**self.page, "notices": [row], "hasNext": True, "nextAfterBidNoticeId": 1},
                 {**self.page, "notices": [{**row, "bidNoticeId": 2}]}]
        with patch("mate_pipelines.backfill.bound_detail_execution.fetch_bound_notice_page", side_effect=pages):
            with self.assertRaises(BackendCollectionRunError):
                self.execute(driver)
        driver.assert_not_called()
