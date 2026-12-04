import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.backfill.bound_restriction_stage import execute_bound_restriction_stage

from tests import test_backfill_bound_detail_pages as fixtures


class BoundRestrictionStageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundRestrictionPageTests()
        fixture.setUp()
        self.context, self.runtime = fixture.context, fixture.runtime
        self.lease = Mock()
        self.lease.reconcile.return_value = {"operationStates": [{"operation": "LICENSE_LIMIT", "status": "PENDING"}]}

    def execute(self):
        return execute_bound_restriction_stage(context=self.context, runtime=self.runtime,
            operation="LICENSE_LIMIT", notices=[], lease=self.lease, collect_with_retry=lambda call: call())

    def test_completed_stage_never_recollects_or_completes_again(self):
        self.lease.reconcile.return_value["operationStates"][0]["status"] = "COMPLETED"
        with patch("mate_pipelines.backfill.bound_restriction_stage.collect_bound_restrictions") as collect:
            self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
            collect.assert_not_called()

    def test_partial_accepted_evidence_is_not_treated_as_ready_or_recollected(self):
        with (
            patch(
                "mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.fetch_bound_operation_readiness",
                return_value={"sourcePayloadCount": 1, "readyToComplete": True},
            ),
            patch("mate_pipelines.backfill.bound_restriction_stage.collect_bound_restrictions") as collect,
            patch(
                "mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.fail_bound_operation",
                return_value={"operationStatus": "FAILED"},
            ) as fail,
        ):
            self.assertEqual(self.execute()["operationStatus"], "FAILED")
        collect.assert_not_called()
        self.assertEqual(fail.call_args.kwargs["error_code"], "BOUND_DETAIL_EVIDENCE_UNCONFIRMED")

    def test_all_local_pages_then_readiness_preserves_partial_completion(self):
        with (
            patch(
                "mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.fetch_bound_operation_readiness",
                side_effect=[{"sourcePayloadCount": 0}, {"readyToComplete": False}, {"readyToComplete": True}],
            ),
            patch("mate_pipelines.backfill.bound_restriction_stage.collect_bound_restrictions") as collect,
            patch(
                "mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.complete_bound_operation",
                return_value={"operationStatus": "PARTIALLY_FAILED"},
            ) as complete,
        ):
            self.assertEqual(self.execute()["operationStatus"], "PARTIALLY_FAILED")
        collect.assert_called_once()
        complete.assert_called_once()
        self.lease.pause.assert_called_once_with(5)

    def test_completion_response_loss_is_reconciled_without_failure_overwrite(self):
        self.lease.reconcile.side_effect = [self.lease.reconcile.return_value,
            {"operationStates": [{"operation": "LICENSE_LIMIT", "status": "COMPLETED"}]}]
        with (
            patch(
                "mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.fetch_bound_operation_readiness",
                side_effect=[{"sourcePayloadCount": 0}, {"readyToComplete": True}],
            ),
            patch("mate_pipelines.backfill.bound_restriction_stage.collect_bound_restrictions"),
            patch(
                "mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.complete_bound_operation",
                side_effect=RuntimeError(),
            ),
            patch("mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.fail_bound_operation") as fail,
        ):
            self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
            fail.assert_not_called()

    def test_lease_loss_does_not_issue_failure_write(self):
        self.lease.check.side_effect = BoundExecutionStopped("stopped")
        with patch("mate_pipelines.backfill.bound_restriction_stage.bound_detail_client.fail_bound_operation") as fail:
            with self.assertRaises(BoundExecutionStopped):
                self.execute()
            fail.assert_not_called()
