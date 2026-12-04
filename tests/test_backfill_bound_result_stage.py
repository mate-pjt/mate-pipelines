import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backfill.bound_execution import collect_source_with_retry
from mate_pipelines.backfill.bound_result_pages import BoundResultSourceFailure, collect_bound_result_pages
from mate_pipelines.backfill.bound_result_stage import execute_bound_result_stage
from mate_pipelines.nara.client import NaraApiError
from mate_pipelines.remote_errors import RemoteErrorType

from tests import test_backfill_bound_result_pages as fixtures

MODULE = "mate_pipelines.backfill.bound_result_stage."


class BoundResultStageTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.BoundResultPageTests()
        fixture.setUp()
        self.context, self.runtime, self.target = fixture.context, fixture.runtime, fixture.target
        self.lease = Mock()
        self.lease.reconcile.return_value = {"operationStates": [{"operation": "BID_RESULT", "status": "PENDING"}]}
        self.marker = {"duplicate": False, "blockedNoticeCount": 0, "targets": [self.target]}
        self.stage = {"readyToFinalizeDetailTargets": True, "detailTargetsFinalized": False,
            "summary": {"targets": {"pendingTargetCount": 0}, "payloads": {"pendingPayloadCount": 0}}}
        self.create = self.patch("create_bound_initial_targets", return_value=self.marker)
        self.collect = self.patch("collect_bound_result_pages")
        self.readiness = self.patch("bound_target_client.fetch_bound_result_readiness",
            return_value={"readyToComplete": True, "bidResultStage": self.stage})
        self.detail = self.patch("bound_target_client.create_bound_target_snapshot", return_value={"duplicate": False})
        self.targets = self.patch("bound_target_client.fetch_bound_result_targets",
            return_value={"targets": [], "hasNext": False, "nextAfterTargetId": None})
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
        return execute_bound_result_stage(context=self.context, runtime=self.runtime, notices=[],
            lease=self.lease, collect_with_retry=lambda call: call())

    def test_summary_then_worker_then_explicit_empty_detail_marker_then_complete(self):
        order = Mock()
        for name, child in (("initial", self.create), ("collect", self.collect), ("read", self.readiness),
                            ("marker", self.detail), ("targets", self.targets), ("complete", self.complete)):
            order.attach_mock(child, name)
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.assertEqual([call[0] for call in order.mock_calls],
            ["initial", "collect", "read", "marker", "targets", "read", "complete"])

    def test_duplicate_summary_with_pending_target_does_not_recollect(self):
        self.marker["duplicate"] = True
        self.stage["summary"]["targets"]["pendingTargetCount"] = 1
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.collect.assert_not_called()
        self.detail.assert_not_called()

    def test_duplicate_detail_with_partial_target_is_not_recollected(self):
        self.marker["duplicate"] = True
        self.detail.return_value = {"duplicate": True}
        self.targets.return_value["targets"] = [self.target]
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.collect.assert_not_called()
        self.complete.assert_not_called()

    def test_fresh_detail_targets_reuse_typed_page_collector(self):
        self.targets.return_value["targets"] = [{**self.target, "targetId": 8}]
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.assertEqual([call.kwargs["target"]["targetId"] for call in self.collect.call_args_list], [3, 8])

    def test_final_source_failure_reports_actual_page_but_delivery_unknown_does_not(self):
        self.collect.side_effect = BoundResultSourceFailure(3)
        self.execute()
        self.assertEqual(self.report.call_args.kwargs["failed_page_no"], 3)
        self.report.reset_mock()
        self.collect.side_effect = RuntimeError("delivery unknown")
        self.assertEqual(self.execute()["operationStatus"], "FAILED")
        self.report.assert_not_called()

    def test_completed_stage_never_reads_or_writes_targets(self):
        self.lease.reconcile.return_value["operationStates"][0]["status"] = "COMPLETED"
        self.assertEqual(self.execute()["operationStatus"], "COMPLETED")
        self.create.assert_not_called()
        self.complete.assert_not_called()

    def test_real_retry_page_stage_chain_preserves_rate_timeout_and_auth_facts(self):
        for kind, retryable, attempts in ((RemoteErrorType.RATE_LIMITED, True, 3),
                                         (RemoteErrorType.TIMEOUT, True, 3),
                                         (RemoteErrorType.AUTHENTICATION_ERROR, False, 1)):
            with self.subTest(kind=kind):
                self.collect.side_effect = collect_bound_result_pages
                self.report.reset_mock()
                self.lease.pause.reset_mock()
                with patch("mate_pipelines.backfill.bound_result_pages.fetch_bid_result_notice_page",
                           side_effect=NaraApiError("private-message", error_type=kind, retryable=retryable)) as source:
                    execute_bound_result_stage(context=self.context, runtime=self.runtime, notices=[], lease=self.lease,
                        collect_with_retry=lambda call: collect_source_with_retry(call, self.lease))
                self.assertEqual(source.call_count, attempts)
                self.assertEqual(self.lease.pause.call_count, attempts - 1)
                self.assertEqual(self.report.call_args.kwargs["error_type"], kind.value)
                self.assertEqual(self.report.call_args.kwargs["retryable"], retryable)
                self.assertEqual(self.report.call_args.kwargs["failed_page_no"], 1)
                self.assertNotIn("private-message", repr(self.report.call_args))
