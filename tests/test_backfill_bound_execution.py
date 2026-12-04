import copy
import unittest
from contextlib import ExitStack
from dataclasses import replace
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError, BackendIngestionError
from mate_pipelines.backfill.bound_execution import (
    SourceRetriesExhausted,
    collect_source_with_retry,
    execute_bound_attempt,
)
from mate_pipelines.backfill.page_runtime import BackfillRuntime
from mate_pipelines.nara.client import NaraApiError
from mate_pipelines.remote_errors import RemoteErrorType

from tests.test_backfill_bound_bootstrap import bound_fixture
from tests.test_backfill_bound_terminal import ready_fixture, terminal_fixture


class FakeLease:
    def __init__(self, **kwargs):
        self.fetch = kwargs["fetch_progress"]
        self.pauses = []
    def __enter__(self): return self
    def __exit__(self, *_): pass
    def check(self, **_): pass
    def reconcile(self): return self.fetch()
    def pause(self, seconds): self.pauses.append(seconds)


class BoundExecutionTests(unittest.TestCase):
    def test_list_success_is_not_final_details_success(self):
        from types import SimpleNamespace

        from mate_pipelines.backfill.bound_contract import profile_operations
        from mate_pipelines.backfill.bound_execution import _collect_and_report
        for profile, detail_success in (("LIST_ONLY", True), ("LIST_WITH_DETAILS", True), ("LIST_WITH_DETAILS", False)):
            context = replace(self.context, collection_profile=profile,
                expected_operations=profile_operations(profile, self.context.plan))
            with (
                patch("mate_pipelines.backfill.bound_execution._candidates", return_value=SimpleNamespace(groups=[])),
                patch("mate_pipelines.backfill.bound_execution.progress_result", return_value=None),
                patch(
                    "mate_pipelines.backfill.bound_execution.bound_client.fetch_bound_readiness",
                    return_value={"coverage": {"status": "VERIFIED"}},
                ),
                patch(
                    "mate_pipelines.backfill.bound_execution.readiness_report", return_value={"outcome": "SUCCEEDED"}
                ),
                patch(
                    "mate_pipelines.backfill.bound_execution.execute_bound_details", return_value=detail_success
                ) as details,
                patch(
                    "mate_pipelines.backfill.bound_execution._submit_terminal", side_effect=lambda report, **kw: report
                ),
            ):
                report = _collect_and_report(
                    context=context, runtime=self.runtime, lease=Mock(), progress={}, failures={}
                )
            self.assertEqual(details.call_count, int(profile == "LIST_WITH_DETAILS"))
            self.assertEqual(report["outcome"], "SUCCEEDED" if detail_success else "FAILED")
            if profile == "LIST_WITH_DETAILS":
                self.assertEqual(report["failedGroups"], [])

    def setUp(self):
        self.context, self.progress, self.identity = bound_fixture()
        self.runtime = BackfillRuntime(
            "https://backend.fixture",
            {g.source_operation: "https://source.fixture" for g in self.context.plan.groups},
            "fixture",
        )

    def run_execution(self, *, progress=None, sync=None, terminal=None, ready=None, fetched=None):
        progress = progress or self.progress
        with ExitStack() as stack:
            stack.enter_context(
                patch(
                    "mate_pipelines.backfill.bound_execution.bound_client.fetch_bootstrap_progress",
                    return_value=(replace(self.context, claim=None), progress),
                )
            )
            fetch = stack.enter_context(
                patch(
                    "mate_pipelines.backfill.bound_execution.bound_client.fetch_attempt_progress",
                    **({"side_effect": fetched} if fetched is not None else {"return_value": progress}),
                )
            )
            source = stack.enter_context(
                patch("mate_pipelines.backfill.bound_execution.sync_window_page", side_effect=sync)
            )
            post = stack.enter_context(
                patch(
                    "mate_pipelines.backfill.bound_execution.bound_client.post_attempt_terminal",
                    side_effect=terminal or (lambda *a, **k: terminal_fixture(k["context"], k["report"])),
                )
            )
            readiness = stack.enter_context(
                patch(
                    "mate_pipelines.backfill.bound_execution.bound_client.fetch_bound_readiness",
                    **({"side_effect": ready} if isinstance(ready, list) else {"return_value": ready}),
                )
            )
            result = execute_bound_attempt(conf=self.identity, dag_run_id=self.context.dag_run_id,
                runtime=self.runtime, enabled=True, clock=lambda: 0, lease_factory=FakeLease)
            return result, source, post, fetch, readiness

    def test_already_terminal_has_no_source_or_terminal_post(self):
        for status in ("SUCCEEDED", "RETRY_WAIT", "NEEDS_REVIEW"):
            progress = copy.deepcopy(self.progress)
            progress.update(targetStatus=status, currentValidity="INACTIVE")
            result, source, post, _, _ = self.run_execution(progress=progress)
            self.assertEqual(result["status"], status)
            self.assertEqual(result["collectionSucceeded"], status == "SUCCEEDED")
            source.assert_not_called()
            post.assert_not_called()

    def test_all_accepted_pages_resume_without_source(self):
        ready, progress = ready_fixture(self.context, self.progress)
        result, source, post, _, _ = self.run_execution(progress=progress, ready=ready)
        self.assertTrue(result["collectionSucceeded"])
        source.assert_not_called()
        self.assertEqual(post.call_args.kwargs["report"]["outcome"], "SUCCEEDED")

    def test_ingress_loss_without_acceptance_never_recollects_or_reports_source_failure(self):
        result, source, post, fetch, _ = self.run_execution(sync=BackendIngestionError("fixture"))
        self.assertFalse(result["collectionSucceeded"])
        self.assertEqual(source.call_count, 1)
        self.assertEqual(fetch.call_count, 3)
        self.assertEqual(post.call_args.kwargs["report"]["failedGroups"], [])

    def test_terminal_unacknowledged_retries_identical_report_three_times(self):
        ready, progress = ready_fixture(self.context, self.progress)
        result, _, post, _, _ = self.run_execution(progress=progress, ready=ready, terminal=RuntimeError("fixture"))
        self.assertEqual(result["status"], "UNCONFIRMED_UNACKNOWLEDGED")
        self.assertEqual(post.call_count, 3)
        self.assertTrue(
            all(call.kwargs["report"] == post.call_args_list[0].kwargs["report"] for call in post.call_args_list)
        )

    def test_only_retryable_source_errors_exhaust(self):
        lease = Mock()
        source = Mock(side_effect=NaraApiError("fixture", retryable=True))
        with self.assertRaises(SourceRetriesExhausted):
            collect_source_with_retry(source, lease)
        self.assertEqual(source.call_count, 3)
        self.assertEqual([c.args[0] for c in lease.pause.call_args_list], [1, 2])
        for error in (
            NaraApiError("fixture", retryable=False),
            BackendIngestionError("fixture"),
            ValueError("fixture"),
        ):
            source = Mock(side_effect=error)
            with self.subTest(error=type(error)), self.assertRaises(type(error)):
                collect_source_with_retry(source, lease)
            self.assertEqual(source.call_count, 1)

    def test_exhaustion_keeps_only_last_safe_classification_and_retryable(self):
        lease = Mock()
        source = Mock(
            side_effect=[
                NaraApiError("private-first", error_type=RemoteErrorType.CONNECTION_ERROR, retryable=True),
                NaraApiError("private-second", error_type=RemoteErrorType.RATE_LIMITED, retryable=True),
                NaraApiError(
                    "private-last",
                    error_type=RemoteErrorType.TIMEOUT,
                    retryable=True,
                    http_status=408,
                    result_code="private-code",
                ),
            ]
        )
        with self.assertRaises(SourceRetriesExhausted) as caught:
            collect_source_with_retry(source, lease)
        self.assertEqual(source.call_count, 3)
        self.assertEqual(vars(caught.exception), {"error_type": RemoteErrorType.TIMEOUT, "retryable": True})
        self.assertEqual(str(caught.exception), "Source retry limit reached")
        self.assertIsNone(caught.exception.__cause__)

    def test_source_exhaustion_waits_for_other_delivered_group_before_terminal(self):
        ready, received = ready_fixture(self.context, self.progress)
        group = self.context.plan.groups[0]
        first_ready = copy.deepcopy(ready)
        first_ready["coverage"].update(status="PENDING", queryProof="PENDING", normalization="PENDING")
        for row in first_ready["coverage"]["groups"]:
            if (row["sourceOperation"], row["queryType"]) == (group.source_operation, group.query_type):
                row.update(queryProof="PENDING", normalization="PENDING")
        other = next(
            row
            for row in first_ready["coverage"]["groups"]
            if (row["sourceOperation"], row["queryType"]) != (group.source_operation, group.query_type)
        )
        other["normalization"] = "PENDING"
        second_ready = copy.deepcopy(first_ready)
        for row in second_ready["coverage"]["groups"]:
            if row["queryProof"] == "COMPLETE":
                row["normalization"] = "COMPLETE"

        def sync(**kwargs):
            if kwargs["group"] == group:
                raise SourceRetriesExhausted("fixture")
            identity = {"sourceOperation": kwargs["group"].source_operation, "queryType": kwargs["group"].query_type}
            for entry in self.progress["acceptedPageSnapshot"]["groups"]:
                if entry["group"] == identity:
                    entry["pages"] = [
                        {"pageNo": 1, "totalCount": 0, "itemCount": 0, "normalizationStatus": "PROCESSED"}
                    ]

        result, source, post, _, readiness = self.run_execution(sync=sync, ready=[first_ready, second_ready])
        self.assertEqual(readiness.call_count, 2)
        self.assertEqual(source.call_count, len(self.context.plan.groups))
        self.assertEqual(
            post.call_args.kwargs["report"]["failedGroups"],
            [
                {
                    "sourceOperation": group.source_operation,
                    "queryType": group.query_type,
                    "failureKind": "SOURCE_RETRIES_EXHAUSTED",
                }
            ],
        )
        self.assertFalse(result["collectionSucceeded"])

    def test_lost_terminal_response_after_heartbeat_observed_completion_reads_without_repost(self):
        from mate_pipelines.backfill.bound_execution import _submit_terminal
        from mate_pipelines.backfill.bound_lease import BoundLease
        from mate_pipelines.backfill.bound_terminal import build_report
        ended = copy.deepcopy(self.progress)
        ended.update(targetStatus="SUCCEEDED", currentValidity="INACTIVE")
        fetch = Mock(return_value=ended)
        lease = BoundLease(context=self.context, progress=self.progress, request_started=0, task_started=0,
            fetch_progress=fetch, renew=Mock(), clock=lambda: 0)
        def lost(*args, **kwargs):
            lease.update(ended, 0)
            raise RuntimeError("response lost after commit")

        with patch(
            "mate_pipelines.backfill.bound_execution.bound_client.post_attempt_terminal", side_effect=lost
        ) as post:
            result = _submit_terminal(
                build_report(self.context, succeeded=True), context=self.context, runtime=self.runtime, lease=lease
            )
        self.assertTrue(result["collectionSucceeded"])
        post.assert_called_once()
        fetch.assert_called_once()

    def test_noncurrent_success_is_superseded_and_default_flag_does_not_call(self):
        progress = copy.deepcopy(self.progress)
        progress.update(isCurrentAttempt=False, targetStatus="SUCCEEDED")
        result, source, post, _, _ = self.run_execution(progress=progress)
        self.assertEqual(result["status"], "SUPERSEDED")
        source.assert_not_called()
        post.assert_not_called()
        with patch("mate_pipelines.backfill.bound_execution.bound_client.fetch_bootstrap_progress") as get:
            with self.assertRaises(BackendCollectionRunError):
                execute_bound_attempt(conf=self.identity, dag_run_id=self.context.dag_run_id, runtime=self.runtime)
            get.assert_not_called()

    def test_invalid_readiness_refreshes_failure_evidence_before_reporting(self):
        ready, progress = ready_fixture(self.context, self.progress)
        ready["coverage"].update(status="INVALID", normalization="INVALID")
        ready["coverage"]["groups"][0]["normalization"] = "INVALID"
        fresh = copy.deepcopy(progress)
        fresh["acceptedPageSnapshot"]["groups"][0]["pages"][0]["normalizationStatus"] = "FAILED"
        _, source, post, fetch, _ = self.run_execution(progress=progress, ready=ready, fetched=[progress, fresh])
        source.assert_not_called()
        self.assertEqual(fetch.call_count, 2)
        self.assertEqual(post.call_args.kwargs["report"]["failedGroups"][0]["failureKind"], "NORMALIZATION_FAILED")

    def test_invalid_readiness_observes_terminal_or_superseded_before_post(self):
        ready, progress = ready_fixture(self.context, self.progress)
        ready["coverage"].update(status="INVALID", normalization="INVALID")
        ready["coverage"]["groups"][0]["normalization"] = "INVALID"
        for current, target, expected in ((True, "NEEDS_REVIEW", "NEEDS_REVIEW"), (False, "SUCCEEDED", "SUPERSEDED")):
            with self.subTest(current=current):
                ended = copy.deepcopy(progress)
                ended.update(isCurrentAttempt=current, targetStatus=target, currentValidity="INACTIVE")
                result, source, post, fetch, _ = self.run_execution(
                    progress=progress, ready=ready, fetched=[progress, ended]
                )
                self.assertEqual(result["status"], expected)
                self.assertFalse(result["collectionSucceeded"])
                self.assertEqual(fetch.call_count, 2)
                source.assert_not_called()
                post.assert_not_called()
