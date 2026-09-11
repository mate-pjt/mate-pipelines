from copy import deepcopy
from datetime import datetime, timezone
import unittest
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError, create_collection_run
from mate_pipelines.backfill.coverage import (
    CoverageInvalidError,
    CoverageReadinessTimeout,
    CoverageUnsupportedError,
    build_coverage_request,
    coverage_is_verified,
    coverage_readiness,
    validate_coverage_run,
)
from mate_pipelines.backfill.coverage_client import (
    complete_coverage_operation,
    create_coverage_run,
    fetch_coverage_readiness,
)
from mate_pipelines.backfill.planning import KST, PlanningLimits, SUPPORTED_GROUPS, plan_date_range


class BackfillCoverageTests(unittest.TestCase):
    def setUp(self):
        self.plan = plan_date_range(
            "2026-09-01", "2026-09-02", request_id=85, attempt_id=1, page_size=100,
            limits=PlanningLimits(5, 1, 999, 10),
            eligible_end_exclusive=datetime(2026, 9, 3, tzinfo=KST), groups=SUPPORTED_GROUPS[:2],
        )
        self.window = self.plan.windows[0]
        self.context = {"plan": self.plan, "window": self.window}
        self.coverage = {
            "status": "VERIFIED", "queryProof": "COMPLETE", "normalization": "COMPLETE", "reason": None,
            "checkedAt": "2026-09-03T00:00:00Z", "verifiedAt": None,
            "groups": [
                {"sourceOperation": group.source_operation, "queryType": group.query_type,
                 "queryProof": "COMPLETE", "normalization": "COMPLETE", "reason": None,
                 "expectedPageCount": 1, "receivedPageCount": 1, "totalCount": 0}
                for group in self.plan.groups
            ],
        }
        self.created = {"collectionRunId": 101, "collectionRunKey": self.window.run_key,
                        "coveragePlan": build_coverage_request(**self.context)}
        self.readiness = {
            "collectionRunId": 101, "operation": "BID_NOTICE_LIST", "coverage": self.coverage,
            "readyToComplete": True, "sourcePayloadCount": 2, "processedPayloadCount": 2,
            "pendingPayloadCount": 0, "partiallyProcessedPayloadCount": 0,
            "failedPayloadCount": 0, "failedItemCount": 0, "itemCount": 0,
        }

    def pending(self):
        response = deepcopy(self.readiness)
        response.update(readyToComplete=False, sourcePayloadCount=0, processedPayloadCount=0)
        response["coverage"].update(status="PENDING", queryProof="PENDING", normalization="PENDING")
        for group in response["coverage"]["groups"]:
            group.update(queryProof="PENDING", normalization="PENDING", expectedPageCount=None,
                         receivedPageCount=0, totalCount=None, reason="MISSING_GROUP")
        return response

    def evaluate(self, response=None, **options):
        return coverage_readiness(
            self.readiness if response is None else response,
            **(self.context | {"collection_run_id": 101, "poll_number": 1, "max_polls": 3} | options),
        )

    def http_response(self, payload):
        return Mock(status_code=200, json=Mock(return_value={"success": True, "data": payload}))

    def test_exact_request_and_accepted_echo_bind_window_and_groups(self):
        self.assertEqual(build_coverage_request(**self.context), {
            "version": 1, "windowStart": "2026-09-01T00:00:00+09:00",
            "windowEndExclusive": "2026-09-02T00:00:00+09:00", "pageSize": 100,
            "expectedGroups": [{"sourceOperation": group.source_operation, "queryType": group.query_type}
                               for group in self.plan.groups],
        })
        echo = deepcopy(self.created)
        echo["coveragePlan"]["expectedGroups"].reverse()
        echo["coveragePlan"]["windowStart"] = self.window.start.astimezone(timezone.utc).isoformat()
        self.assertEqual(validate_coverage_run(echo, **self.context), echo)

    def test_create_plan_echo_mismatch_or_absence_rejected(self):
        for field, value in (("version", 2), ("version", True), ("pageSize", 99), ("pageSize", True),
                             ("windowStart", "2026-09-01T00:01:00+09:00"),
                             ("windowEndExclusive", "2026-09-02T00:01:00+09:00"),
                             ("expectedGroups", [])):
            echo = deepcopy(self.created)
            echo["coveragePlan"][field] = value
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                validate_coverage_run(echo, **self.context)
        with self.assertRaises(CoverageUnsupportedError):
            validate_coverage_run({"collectionRunId": 101}, **self.context)
        duplicate = deepcopy(self.created)
        duplicate["coveragePlan"]["expectedGroups"] = [duplicate["coveragePlan"]["expectedGroups"][0]] * 2
        with self.assertRaisesRegex(BackendCollectionRunError, "groups mismatch"):
            validate_coverage_run(duplicate, **self.context)
        for field, value in (("collectionRunId", 0), ("collectionRunId", True), ("collectionRunKey", "wrong")):
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                validate_coverage_run(self.created | {field: value}, **self.context)

    def test_zero_rows_requires_a_real_complete_page_for_each_expected_group(self):
        self.assertTrue(self.evaluate())
        for field, value in (("receivedPageCount", 0), ("expectedPageCount", 0), ("totalCount", None),
                             ("expectedPageCount", None), ("totalCount", True), ("totalCount", -1)):
            response = deepcopy(self.readiness)
            response["coverage"]["groups"][0][field] = value
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                self.evaluate(response)

    def test_complete_groups_require_exact_page_math_and_configured_limit(self):
        for field, value in (("totalCount", 101), ("receivedPageCount", 2), ("expectedPageCount", 2),
                             ("totalCount", 1001)):
            coverage = deepcopy(self.coverage)
            coverage["groups"][0][field] = value
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                coverage_is_verified(coverage, **self.context)

    def test_missing_legacy_or_unknown_capability_never_counts_as_success(self):
        for coverage in (None, {}, {"status": "LEGACY_UNVERIFIED"}, {"status": "UNKNOWN"}):
            with self.subTest(coverage=coverage), self.assertRaises(BackendCollectionRunError):
                coverage_is_verified(coverage, **self.context)

    def test_verified_requires_both_overall_and_every_group_check(self):
        for level in ("overall", "group"):
            for field in ("queryProof", "normalization"):
                coverage = deepcopy(self.coverage)
                (coverage if level == "overall" else coverage["groups"][0])[field] = "PENDING"
                with self.subTest(level=level, field=field), self.assertRaises(BackendCollectionRunError):
                    coverage_is_verified(coverage, **self.context)

    def test_group_missing_duplicate_or_unexpected_rejected(self):
        for groups in ([], self.coverage["groups"][:1], [self.coverage["groups"][0]] * 2,
                       [self.coverage["groups"][0], self.coverage["groups"][1] | {"queryType": "OPENING_AT"}]):
            with self.subTest(groups=groups), self.assertRaises(BackendCollectionRunError):
                coverage_is_verified(self.coverage | {"groups": groups}, **self.context)

    def test_pending_is_bounded_but_invalid_is_immediately_terminal(self):
        self.assertFalse(self.evaluate(self.pending()))
        self.assertFalse(self.evaluate(self.pending(), poll_number=2))
        with self.assertRaises(CoverageReadinessTimeout) as timeout:
            self.evaluate(self.pending(), poll_number=3)
        self.assertFalse(timeout.exception.retryable)
        response = self.pending()
        response["coverage"]["status"] = "INVALID"
        response["coverage"]["reason"] = "secret raw URL must not escape"
        with self.assertRaises(CoverageInvalidError) as invalid:
            self.evaluate(response)
        self.assertFalse(invalid.exception.retryable)
        self.assertNotIn("secret", str(invalid.exception))

    def test_unknown_empty_counts_stay_pending(self):
        self.assertFalse(self.evaluate(self.pending()))
        response = self.pending()
        response["readyToComplete"] = True
        self.assertFalse(self.evaluate(response))

    def test_storage_success_and_correct_run_are_required(self):
        for field, value in (("collectionRunId", 102), ("collectionRunId", 101.0),
                             ("collectionRunId", True), ("collectionRunId", "101"),
                             ("operation", "LICENSE_LIMIT"),
                             ("readyToComplete", False), ("pendingPayloadCount", 1),
                             ("failedPayloadCount", 1), ("partiallyProcessedPayloadCount", 1),
                             ("processedPayloadCount", 0), ("sourcePayloadCount", 0), ("failedItemCount", 1)):
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                self.evaluate(self.readiness | {field: value})

    def test_checked_timestamp_required_but_verified_timestamp_depends_on_phase(self):
        self.assertTrue(coverage_is_verified(self.coverage, **self.context))
        with self.assertRaises(BackendCollectionRunError):
            coverage_is_verified(self.coverage, **self.context, require_persisted=True)
        persisted = self.coverage | {"verifiedAt": "2026-09-03T00:00:00Z"}
        self.assertTrue(coverage_is_verified(persisted, **self.context, require_persisted=True))
        for value in (None, "invalid", "2026-09-03T00:00:00"):
            with self.subTest(value=value), self.assertRaises(BackendCollectionRunError):
                coverage_is_verified(self.coverage | {"checkedAt": value}, **self.context)

    @patch("mate_pipelines.backend.client.requests.post")
    def test_strict_create_sends_plan_and_legacy_create_omits_it(self, post):
        post.return_value = self.http_response(self.created)
        result = create_coverage_run("http://backend.test/runs", **self.context,
                                     operations=["BID_NOTICE_LIST"], timeout_seconds=7)
        self.assertEqual(result["collectionRunId"], 101)
        sent = post.call_args.kwargs
        self.assertEqual(sent["json"]["coverage"], build_coverage_request(**self.context))
        self.assertEqual(sent["json"]["windowEnd"], "2026-09-01T23:59:59+09:00")
        self.assertEqual(sent["timeout"], 7)
        create_collection_run("http://backend.test/runs", "legacy", "BACKFILL", "start", "end", [])
        self.assertNotIn("coverage", post.call_args.kwargs["json"])

    @patch("mate_pipelines.backend.client.requests.post")
    def test_strict_create_rejects_backend_that_ignores_new_field(self, post):
        post.return_value = self.http_response({"collectionRunId": 101, "collectionRunKey": self.window.run_key})
        with self.assertRaises(CoverageUnsupportedError):
            create_coverage_run("http://backend.test/runs", **self.context, operations=["BID_NOTICE_LIST"])

    @patch("mate_pipelines.backend.client.requests.get")
    def test_readiness_uses_existing_transport_with_bounded_strict_check(self, get):
        get.return_value = self.http_response(self.pending())
        self.assertFalse(fetch_coverage_readiness("http://backend.test/readiness", **self.context,
                                                  collection_run_id=101, poll_number=1, max_polls=2))
        with self.assertRaises(CoverageReadinessTimeout):
            fetch_coverage_readiness("http://backend.test/readiness", **self.context,
                                     collection_run_id=101, poll_number=2, max_polls=2)
        self.assertEqual(get.call_count, 2)
        with self.assertRaises(ValueError):
            fetch_coverage_readiness("http://backend.test/readiness", **self.context,
                                     collection_run_id=101, poll_number=3, max_polls=2)
        self.assertEqual(get.call_count, 2)

    @patch("mate_pipelines.backend.client.requests.post")
    def test_http_complete_success_needs_persisted_verified_evidence(self, post):
        response = {
            "collectionRunId": 101, "operation": "BID_NOTICE_LIST", "operationStatus": "COMPLETED",
            "runStatus": "COMPLETED", "duplicate": False, "totalNoticeCount": 0,
            "hasRowsCount": 0, "noRowsCount": 0, "failedCount": 0, "coverage": self.coverage,
        }
        post.return_value = self.http_response(response)
        with self.assertRaises(BackendCollectionRunError):
            complete_coverage_operation("http://backend.test/complete", **self.context, collection_run_id=101)
        response["coverage"]["verifiedAt"] = "2026-09-03T00:00:00Z"
        self.assertEqual(complete_coverage_operation("http://backend.test/complete", **self.context,
                                                    collection_run_id=101)["operationStatus"], "COMPLETED")
        response["failedCount"] = 1
        with self.assertRaises(BackendCollectionRunError):
            complete_coverage_operation("http://backend.test/complete", **self.context, collection_run_id=101)

    @patch("mate_pipelines.backend.client.requests.post")
    def test_complete_transport_rejects_wrong_run_or_operation_even_with_valid_coverage(self, post):
        complete = {
            "collectionRunId": 101, "operation": "BID_NOTICE_LIST", "operationStatus": "COMPLETED",
            "runStatus": "COMPLETED", "duplicate": False, "totalNoticeCount": 0,
            "hasRowsCount": 0, "noRowsCount": 0, "failedCount": 0,
            "coverage": self.coverage | {"verifiedAt": "2026-09-03T00:00:00Z"},
        }
        for field, value in (("collectionRunId", 102), ("collectionRunId", True),
                             ("collectionRunId", "101"), ("operation", "LICENSE_LIMIT")):
            post.return_value = self.http_response(complete | {field: value})
            with self.subTest(field=field, value=value), self.assertRaises(BackendCollectionRunError):
                complete_coverage_operation("http://backend.test/complete", **self.context, collection_run_id=101)


if __name__ == "__main__":
    unittest.main()
