import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backfill.bound_base_stage import execute_bound_base_stage
from mate_pipelines.backfill.bound_lease import BoundExecutionStopped
from mate_pipelines.nara.client import NaraApiError

from tests import test_backfill_bound_initial_base_page as fixtures

MODULE = "mate_pipelines.backfill.bound_base_stage."


class BoundBaseStageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundInitialBasePageTests()
        fixture.setUp()
        self.context, self.runtime, self.target = fixture.context, fixture.runtime, fixture.target
        self.lease = Mock()
        self.lease.reconcile.return_value = {"operationStates": [{"operation": "BASE_AMOUNT", "status": "PENDING"}]}
        self.markers = [{"selectedTargetCount": 1, "blockedNoticeCount": 0,
            "duplicate": False, "targets": [self.target]} for _ in range(2)]
        self.ready = {"pendingPayloadCount": 0, "sourcePayloadCount": 2, "readyToComplete": True,
            "targetSummary": {"selectedTargetCount": 2, "missingTargetCount": 0}}
        self.create = self.patch("create_bound_initial_targets", side_effect=self.markers)
        self.collect = self.patch("collect_bound_initial_base_page")
        self.readiness = self.patch("bound_detail_client.fetch_bound_operation_readiness", return_value=self.ready)
        self.complete = self.patch(
            "bound_detail_client.complete_bound_operation", return_value={"operationStatus": "COMPLETED"}
        )
        self.fail = self.patch("bound_detail_client.fail_bound_operation", return_value={"operationStatus": "FAILED"})
        self.report = self.patch("report_bound_target_failure")

    def patch(self, name, **kwargs):
        patcher = patch(MODULE + name, **kwargs)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def execute(self):
        return execute_bound_base_stage(context=self.context, runtime=self.runtime, notices=[],
            lease=self.lease, collect_with_retry=lambda call: call())

    def test_base_worker_then_a_then_complete_order(self):
        order = Mock()
        for name, child in (
            ("select", self.create),
            ("collect", self.collect),
            ("read", self.readiness),
            ("complete", self.complete),
        ):
            order.attach_mock(child, name)
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.assertEqual(
            [call[0] for call in order.mock_calls],
            ["select", "collect", "read", "select", "collect", "read", "complete"],
        )
        self.assertEqual([call.kwargs["phase"] for call in self.create.call_args_list], ["BASE_AMOUNT", "A_VALUE"])

    def test_duplicate_markers_never_refetch(self):
        for marker in self.markers:
            marker["duplicate"] = True
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.collect.assert_not_called()

    def test_missing_duplicate_target_cannot_complete(self):
        self.markers[1]["duplicate"] = True
        self.ready["targetSummary"]["missingTargetCount"] = 1
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.complete.assert_not_called()

    def test_explicit_two_empty_markers_and_no_payload_allow_empty(self):
        for marker in self.markers:
            marker.update(selectedTargetCount=0, targets=[])
        self.ready.update(targetSummary={"selectedTargetCount": 0, "missingTargetCount": 0}, sourcePayloadCount=0)
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.collect.assert_not_called()

    def test_null_summary_is_not_empty_proof(self):
        self.ready["targetSummary"] = None
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.complete.assert_not_called()

    def test_blocked_selection_is_not_normal_zero(self):
        self.markers[0]["blockedNoticeCount"] = 1
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.collect.assert_not_called()
        self.complete.assert_not_called()

    def test_source_failure_reports_target_but_ingress_loss_does_not(self):
        def source_failure(**kwargs):
            kwargs["collect_with_retry"](Mock(side_effect=NaraApiError("private source error", retryable=False)))
        self.collect.side_effect = source_failure
        self.execute()
        self.assertEqual(self.report.call_count, 2)
        self.report.reset_mock()
        self.create.side_effect = self.markers
        self.collect.side_effect = RuntimeError("delivery uncertain")
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.report.assert_not_called()

    def test_programming_failure_inside_fetch_is_not_external_target_failure(self):
        def invalid_fetch(**kwargs):
            kwargs["collect_with_retry"](Mock(side_effect=ValueError("invalid local settings")))
        self.collect.side_effect = invalid_fetch
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.report.assert_not_called()

    def test_lease_loss_never_reports_failure(self):
        self.collect.side_effect = BoundExecutionStopped("stopped")
        with self.assertRaises(BoundExecutionStopped):
            self.execute()
        self.fail.assert_not_called()
        self.report.assert_not_called()

    def test_completed_stage_skips_every_writer(self):
        self.lease.reconcile.return_value["operationStates"][0]["status"] = "COMPLETED"
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.create.assert_not_called()
        self.complete.assert_not_called()
