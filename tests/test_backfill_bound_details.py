import copy
import unittest
from dataclasses import replace
from unittest.mock import patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_contract import profile_operations
from mate_pipelines.backfill.bound_detail_client import (
    complete_bound_operation,
    fail_bound_operation,
    fetch_bound_operation_readiness,
)
from mate_pipelines.nara.bid_notice_sources import BID_NOTICE_SOURCE_CONFIGS

from tests import test_backfill_bound_client as fixtures


class BoundDetailClientTests(unittest.TestCase):
    def test_empty_initial_summary_is_bound_base_only_not_legacy_or_null(self):
        from mate_pipelines.backend.client import _validate_collection_operation_readiness

        from tests.test_backfill_bound_terminal import ready_fixture
        ready, _ = ready_fixture(self.context, self.fixture.progress)
        ready.update(operation="BASE_AMOUNT", coverage=None, targetSummary={"selectedTargetCount": 0,
            "sourcePayloadReceivedTargetCount": 0, "externalCallFailedTargetCount": 0, "missingTargetCount": 0})
        with patch(
            "mate_pipelines.backfill.bound_detail_client.requests.get", return_value=self.fixture.response(ready)
        ):
            result = fetch_bound_operation_readiness(
                "https://fixture.invalid", context=self.context, operation="BASE_AMOUNT"
            )
        self.assertEqual(result["targetSummary"]["selectedTargetCount"], 0)
        with self.assertRaises(BackendCollectionRunError):
            _validate_collection_operation_readiness(ready, 42, "BASE_AMOUNT")
        with self.assertRaises(BackendCollectionRunError):
            _validate_collection_operation_readiness({**ready, "operation": "LICENSE_LIMIT"}, 42,
                "LICENSE_LIMIT", allow_empty_initial_summary=True)

    def test_existing_readiness_is_read_with_bound_identity_and_size_limit(self):
        from tests.test_backfill_bound_terminal import ready_fixture
        ready, _ = ready_fixture(self.context, self.fixture.progress)
        ready.update(operation="LICENSE_LIMIT", coverage=None)
        with patch(
            "mate_pipelines.backfill.bound_detail_client.requests.get", return_value=self.fixture.response(ready)
        ) as get:
            result = fetch_bound_operation_readiness(
                "https://fixture.invalid", context=self.context, operation="LICENSE_LIMIT"
            )
        self.assertEqual(result, ready)
        self.assertTrue(get.call_args.args[0].endswith("/collection-runs/42/operations/LICENSE_LIMIT/readiness"))
        self.assertEqual(get.call_args.kwargs["timeout"], 10)
        self.assertTrue(get.call_args.kwargs["stream"])

    def test_unapproved_error_text_never_reaches_http(self):
        with patch("mate_pipelines.backfill.bound_detail_client.requests.post") as post:
            with self.assertRaises(BackendCollectionRunError):
                fail_bound_operation("https://fixture.invalid", context=self.context, operation="LICENSE_LIMIT",
                    error_code="untrusted exception")
            post.assert_not_called()

    def setUp(self):
        self.fixture = fixtures.BoundClientTests()
        self.fixture.setUp()
        self.context = replace(self.fixture.bound, collection_profile="LIST_WITH_DETAILS",
            expected_operations=profile_operations("LIST_WITH_DETAILS", self.fixture.plan))
        self.result = {"collectionRunId": 42, "runStatus": "RUNNING", "operation": "LICENSE_LIMIT",
            "operationStatus": "PARTIALLY_FAILED", "totalNoticeCount": 2, "hasRowsCount": 1,
            "noRowsCount": 0, "failedCount": 3, "targetSummary": None, "bidResultSummary": None,
            "duplicate": False, "coverage": None}

    def test_fixed_profile_order_excludes_purchase_only_for_construction(self):
        sources = {s.source_operation for s in BID_NOTICE_SOURCE_CONFIGS if s.business_type.value == "CONSTRUCTION"}
        plan = replace(
            self.fixture.plan, groups=tuple(g for g in self.fixture.plan.groups if g.source_operation in sources)
        )
        self.assertEqual(profile_operations("LIST_WITH_DETAILS", plan),
            ("BID_NOTICE_LIST", "LICENSE_LIMIT", "PARTICIPATION_REGION", "BASE_AMOUNT", "BID_RESULT"))
        self.assertIn("PURCHASE_ITEM", self.context.expected_operations)

    def test_completion_has_exact_owner_and_preserves_partial_result(self):
        with patch(
            "mate_pipelines.backfill.bound_detail_client.requests.post", return_value=self.fixture.response(self.result)
        ) as post:
            result = complete_bound_operation("https://fixture.invalid", context=self.context,
                operation="LICENSE_LIMIT", auth_token="fixture")  # noqa: S106 - 테스트용 가짜 토큰
        self.assertEqual(result, self.result)
        self.assertEqual(result["operationStatus"], "PARTIALLY_FAILED")
        self.assertEqual(post.call_args.args[0],
            "https://fixture.invalid/internal/v1/nara/range-collection/attempts/3/operations/LICENSE_LIMIT/completions")
        self.assertEqual(post.call_args.kwargs["json"], {"requestId": "1", "targetId": "2", "runId": 42,
            "claimKey": self.context.claim_key(), "generation": "1"})
        self.assertEqual(post.call_args.kwargs["timeout"], 10)
        self.assertTrue(post.call_args.kwargs["stream"])

    def test_failure_uses_safe_fixed_reason_and_retains_terminal_response(self):
        data = {"collectionRunId": 42, "runStatus": "RUNNING", "operation": "LICENSE_LIMIT",
            "operationStatus": "FAILED", "skippedOperations": [], "abortedOperations": [], "duplicate": False}
        with patch(
            "mate_pipelines.backfill.bound_detail_client.requests.post", return_value=self.fixture.response(data)
        ) as post:
            self.assertEqual(
                fail_bound_operation("https://fixture.invalid", context=self.context, operation="LICENSE_LIMIT"), data
            )
        self.assertTrue(post.call_args.args[0].endswith("/LICENSE_LIMIT/failures"))
        self.assertEqual(post.call_args.kwargs["json"]["errorCode"], "BOUND_DETAIL_COLLECTION_FAILED")

    def test_unknown_operation_unclaimed_and_list_only_fail_before_http(self):
        with patch("mate_pipelines.backfill.bound_detail_client.requests.post") as post:
            for context, operation in ((self.fixture.bound, "LICENSE_LIMIT"),
                                       (replace(self.context, claim=None), "LICENSE_LIMIT"),
                                       (self.context, "UNKNOWN")):
                with self.assertRaises(BackendCollectionRunError):
                    complete_bound_operation("https://fixture.invalid", context=context, operation=operation)
            post.assert_not_called()

    def test_mismatched_result_identity_counts_and_schema_are_rejected(self):
        for field, value in (("collectionRunId", 9), ("operation", "BASE_AMOUNT"), ("failedCount", True),
                             ("operationStatus", "PENDING"), ("duplicate", 1), ("surprise", None)):
            data = copy.deepcopy(self.result)
            data[field] = value
            with self.subTest(field=field), patch("mate_pipelines.backfill.bound_detail_client.requests.post",
                    return_value=self.fixture.response(data)), self.assertRaises(BackendCollectionRunError):
                complete_bound_operation("https://fixture.invalid", context=self.context, operation="LICENSE_LIMIT")
