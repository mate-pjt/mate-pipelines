import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backfill.bound_purchase_pages import BoundPurchaseSourceFailure
from mate_pipelines.backfill.bound_purchase_stage import execute_bound_purchase_stage

from tests import test_backfill_bound_purchase_pages as fixtures

MODULE = "mate_pipelines.backfill.bound_purchase_stage."


class BoundPurchaseStageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundPurchasePageTests()
        fixture.setUp()
        self.context, self.runtime, self.target = fixture.context, fixture.runtime, fixture.target
        self.lease = Mock()
        self.lease.reconcile.return_value = {"operationStates": [{"operation": "PURCHASE_ITEM", "status": "PENDING"}]}
        self.marker = {"duplicate": False, "selectedTargetCount": 1}
        self.create = self.patch("bound_target_client.create_bound_target_snapshot", return_value=self.marker)
        self.targets = self.patch("bound_target_client.fetch_bound_purchase_targets", return_value=[self.target])
        self.collect = self.patch("collect_bound_purchase_pages")
        self.ready = self.patch(
            "bound_detail_client.fetch_bound_operation_readiness", return_value={"readyToComplete": True}
        )
        self.complete = self.patch(
            "bound_detail_client.complete_bound_operation", return_value={"operationStatus": "COMPLETED"}
        )
        self.fail = self.patch("bound_detail_client.fail_bound_operation", return_value={"operationStatus": "FAILED"})
        self.report = self.patch("bound_target_client.report_bound_target_failure")

    def patch(self, name, **kwargs):
        patcher = patch(MODULE + name, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def execute(self):
        return execute_bound_purchase_stage(context=self.context, runtime=self.runtime,
            notices=[self.target], lease=self.lease, collect_with_retry=lambda call: call())

    def test_existing_targets_then_worker_complete(self):
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.collect.assert_called_once()
        self.complete.assert_called_once()

    def test_duplicate_unresolved_is_not_recollected(self):
        self.marker["duplicate"] = True
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.collect.assert_not_called()

    def test_incomplete_fresh_snapshot_cannot_be_empty_success(self):
        self.targets.return_value = []
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.complete.assert_not_called()

    def test_source_failure_only_reports_target(self):
        self.collect.side_effect = BoundPurchaseSourceFailure("source")
        self.execute()
        self.report.assert_called_once()
        self.report.reset_mock()
        self.collect.side_effect = RuntimeError("delivery uncertain")
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.report.assert_not_called()
