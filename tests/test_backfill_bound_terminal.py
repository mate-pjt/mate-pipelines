import copy
import unittest
from dataclasses import replace

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_contract import profile_operations
from mate_pipelines.backfill.bound_terminal import (
    build_report,
    progress_result,
    readiness_report,
    validate_terminal_response,
)

from tests.test_backfill_bound_bootstrap import bound_fixture


def ready_fixture(context, progress):
    progress = copy.deepcopy(progress)
    groups = []
    for item in progress["acceptedPageSnapshot"]["groups"]:
        item["pages"] = [{"pageNo": 1, "totalCount": 0, "itemCount": 0, "normalizationStatus": "PROCESSED"}]
        groups.append({**item["group"], "queryProof": "COMPLETE", "normalization": "COMPLETE", "reason": None,
                       "expectedPageCount": 1, "receivedPageCount": 1, "totalCount": 0})
    ready = {"collectionRunId": context.claim.run_id, "operation": "BID_NOTICE_LIST",
        "sourcePayloadCount": len(groups), "pendingPayloadCount": 0, "processedPayloadCount": len(groups),
        "partiallyProcessedPayloadCount": 0, "failedPayloadCount": 0, "itemCount": 0, "failedItemCount": 0,
        "targetSummary": None, "bidResultStage": None, "readyToComplete": True,
        "coverage": {"status": "VERIFIED", "queryProof": "COMPLETE", "normalization": "COMPLETE",
            "reason": None, "checkedAt": "2026-09-02T00:00:02Z", "verifiedAt": None, "groups": groups}}
    return ready, progress


def terminal_fixture(context, report):
    succeeded = report["outcome"] == "SUCCEEDED"
    return {
        "requestId": context.request_id,
        "targetId": context.target_id,
        "attemptId": context.attempt_id,
        "runId": context.claim.run_id,
        "generation": context.claim.generation,
        "outcome": report["outcome"],
        "terminalAt": "2026-09-02T00:00:03Z",
        "targetStatus": "SUCCEEDED" if succeeded else "NEEDS_REVIEW",
        "replay": False,
        "groups": [
            {
                "sourceOperation": g.source_operation,
                "queryType": g.query_type,
                "outcome": "VERIFIED" if succeeded else "UNCONFIRMED",
                "maxConsecutiveFailureCount": 0,
                "nextEligibleAt": None,
            }
            for g in context.plan.groups
        ],
    }


class BoundTerminalTests(unittest.TestCase):
    def test_detail_failure_preserves_verified_list_without_charging_source_failures(self):
        context, _, _ = bound_fixture()
        details = replace(context, collection_profile="LIST_WITH_DETAILS",
            expected_operations=profile_operations("LIST_WITH_DETAILS", context.plan))
        report = build_report(details)
        data = terminal_fixture(details, build_report(details, succeeded=True))
        data.update(outcome="FAILED", targetStatus="NEEDS_REVIEW")
        self.assertEqual(validate_terminal_response(data, details, report), data)
        with self.assertRaises(BackendCollectionRunError):
            validate_terminal_response(data, context, build_report(context))
        with self.assertRaises(BackendCollectionRunError):
            validate_terminal_response({**data, "targetStatus": "RETRY_WAIT"}, details, report)

    def test_success_requires_actual_complete_readiness(self):
        context, progress, _ = bound_fixture()
        ready, progress = ready_fixture(context, progress)
        report = readiness_report(ready, progress, context)
        self.assertEqual(report["outcome"], "SUCCEEDED")
        self.assertEqual(report["failedGroups"], [])
        self.assertEqual(
            validate_terminal_response(terminal_fixture(context, report), context, report)["targetStatus"], "SUCCEEDED"
        )

    def test_normalization_report_requires_all_three_facts(self):
        context, progress, _ = bound_fixture()
        ready, progress = ready_fixture(context, progress)
        ready["coverage"].update(status="INVALID", normalization="INVALID")
        ready["coverage"]["groups"][0]["normalization"] = "INVALID"
        report = readiness_report(ready, progress, context)
        self.assertEqual(report["failedGroups"], [])
        progress["acceptedPageSnapshot"]["groups"][0]["pages"][0]["normalizationStatus"] = "FAILED"
        report = readiness_report(ready, progress, context)
        self.assertEqual(report["failedGroups"][0]["failureKind"], "NORMALIZATION_FAILED")
        ready["coverage"]["groups"][0]["queryProof"] = "INVALID"
        self.assertEqual(readiness_report(ready, progress, context)["failedGroups"], [])

    def test_noncurrent_target_success_is_not_previous_attempt_success(self):
        context, progress, _ = bound_fixture()
        progress.update(isCurrentAttempt=False, targetStatus="SUCCEEDED", currentValidity="INACTIVE")
        result = progress_result(progress, context)
        self.assertEqual(result["status"], "SUPERSEDED")
        self.assertFalse(result["collectionSucceeded"])
        self.assertFalse(result["terminalAcknowledged"])

    def test_normalization_failure_waits_for_other_pending_group(self):
        context, progress, _ = bound_fixture()
        ready, progress = ready_fixture(context, progress)
        ready["coverage"].update(status="INVALID", normalization="INVALID")
        ready["coverage"]["groups"][0]["normalization"] = "INVALID"
        progress["acceptedPageSnapshot"]["groups"][0]["pages"][0]["normalizationStatus"] = "FAILED"
        ready["coverage"]["groups"][1]["normalization"] = "PENDING"
        self.assertIsNone(readiness_report(ready, progress, context))
        ready["coverage"]["groups"][1]["normalization"] = "COMPLETE"
        report = readiness_report(ready, progress, context)
        self.assertEqual(len(report["failedGroups"]), 1)
        self.assertEqual(report["failedGroups"][0]["failureKind"], "NORMALIZATION_FAILED")

    def test_source_failure_waits_for_other_groups_normalization(self):
        context, progress, _ = bound_fixture()
        ready, progress = ready_fixture(context, progress)
        source_group = ready["coverage"]["groups"][0]
        source = {
            "sourceOperation": source_group["sourceOperation"],
            "queryType": source_group["queryType"],
            "failureKind": "SOURCE_RETRIES_EXHAUSTED",
        }
        ready["coverage"].update(status="PENDING", queryProof="PENDING", normalization="PENDING")
        source_group.update(queryProof="PENDING", normalization="PENDING")
        waiting = ready["coverage"]["groups"][1]
        waiting["normalization"] = "PENDING"
        self.assertIsNone(readiness_report(ready, progress, context, [source]))
        waiting["normalization"] = "COMPLETE"
        self.assertEqual(readiness_report(ready, progress, context, [source])["failedGroups"], [source])

    def test_failed_terminal_must_match_typed_report_count_and_backoff(self):
        context, _, _ = bound_fixture()
        group = context.plan.groups[0]
        report = build_report(
            context,
            failures=[
                {
                    "sourceOperation": group.source_operation,
                    "queryType": group.query_type,
                    "failureKind": "SOURCE_RETRIES_EXHAUSTED",
                }
            ],
        )
        data = terminal_fixture(context, report)
        for row in data["groups"]:
            row["outcome"] = "VERIFIED"
        data["targetStatus"] = "RETRY_WAIT"
        data["groups"][0].update(
            outcome="SOURCE_FAILED", maxConsecutiveFailureCount=1, nextEligibleAt="2026-09-02T01:00:03Z"
        )
        self.assertEqual(validate_terminal_response(data, context, report), data)
        for changes in (
            {"maxConsecutiveFailureCount": 0},
            {"nextEligibleAt": None},
            {"outcome": "NORMALIZATION_FAILED"},
            {"maxConsecutiveFailureCount": 4},
        ):
            bad = copy.deepcopy(data)
            bad["groups"][0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(BackendCollectionRunError):
                validate_terminal_response(bad, context, report)

    def test_current_failed_receipt_is_not_success(self):
        context, progress, _ = bound_fixture()
        for status in ("RETRY_WAIT", "NEEDS_REVIEW"):
            progress.update(targetStatus=status, currentValidity="INACTIVE")
            result = progress_result(progress, context)
            self.assertTrue(result["terminalAcknowledged"])
            self.assertFalse(result["collectionSucceeded"])

    def test_mismatched_terminal_identity_group_or_outcome_rejected(self):
        context, _, _ = bound_fixture()
        report = build_report(context, succeeded=True)
        for key, value in (("attemptId", "4"), ("runId", True), ("outcome", "FAILED"), ("targetStatus", "RUNNING")):
            data = terminal_fixture(context, report)
            data[key] = value
            with self.subTest(key=key), self.assertRaises(BackendCollectionRunError):
                validate_terminal_response(data, context, report)
        data = terminal_fixture(context, report)
        data["groups"][1] = data["groups"][0]
        with self.assertRaises(BackendCollectionRunError):
            validate_terminal_response(data, context, report)
