import copy
import json
import unittest
from dataclasses import replace
from datetime import datetime
from unittest.mock import Mock, patch

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_client import claim_attempt, fetch_attempt_progress, renew_attempt_lease
from mate_pipelines.backfill.bound_contract import (
    BoundContext,
    ClaimExpectation,
    instant_ns,
    long_string,
    profile_operations,
    validate_claim_response,
    validate_progress_response,
    validate_renewal_response,
)
from mate_pipelines.backfill.planning import KST, PlanningLimits, plan_date_range
from mate_pipelines.backfill.renewal_key import build_renewal_key
from mate_pipelines.backfill.window_execution import WindowExecutionLimits


class BoundClientTests(unittest.TestCase):
    def test_claim_profile_cannot_change_after_bootstrap(self):
        operations = profile_operations("LIST_WITH_DETAILS", self.context.plan)
        context = replace(self.context, collection_profile="LIST_WITH_DETAILS", expected_operations=operations)
        data = {**self.claim_data, "collectionProfile": "LIST_WITH_DETAILS", "expectedOperations": list(operations)}
        self.assertEqual(validate_claim_response(data, context), data)
        with self.assertRaises(BackendCollectionRunError):
            validate_claim_response(self.claim_data, context)
        with self.assertRaises(BackendCollectionRunError):
            validate_claim_response(data, self.context)

    def setUp(self):
        self.plan = plan_date_range("2026-09-01", "2026-09-01", request_id=1, attempt_id=3, page_size=10,
            limits=PlanningLimits(1, 1, 1000, 10000), eligible_end_exclusive=datetime(2026, 9, 3, tzinfo=KST))
        self.context = BoundContext(
            "1",
            "2",
            "3",
            1,
            "run",
            "owner",
            -1,
            "2026-09-02T00:00:00Z",
            "2026-09-02T00:10:00Z",
            self.plan,
            self.plan.windows[0],
            WindowExecutionLimits(60000, 100000),
        )
        self.claim = ClaimExpectation(42, "1", "2026-09-02T00:00:01Z", "2026-09-02T00:02:01Z", "2026-09-02T00:30:01Z")
        self.bound = replace(self.context, claim=self.claim)
        groups = [{"sourceOperation": g.source_operation, "queryType": g.query_type}
                  for g in sorted(self.plan.groups, key=lambda g: (g.source_operation, g.query_type))]
        self.coverage = {
            "version": 1,
            "windowStart": "2026-08-31T15:00:00Z",
            "windowEndExclusive": "2026-09-01T15:00:00Z",
            "pageSize": 10,
            "expectedGroups": groups,
        }
        self.claim_data = {
            "requestId": "1",
            "targetId": "2",
            "attemptId": "3",
            "attemptNumber": 1,
            "dagRunId": "run",
            "coveragePlan": self.coverage,
            "attemptStatus": "CLAIMED",
            "runId": 42,
            "preparedAt": self.context.prepared_at,
            "queueDeadlineAt": self.context.queue_deadline_at,
            "claim": {
                "claimKey": self.context.claim_key(),
                "generation": "1",
                "claimedAt": self.claim.claimed_at,
                "leaseExpiresAt": self.claim.lease_expires_at,
                "processingDeadlineAt": self.claim.processing_deadline_at,
            },
            "claimValidity": "VALID",
            "asOf": "2026-09-02T00:00:02Z",
            "currentLeaseExpiresAt": self.claim.lease_expires_at,
        }
        self.progress = {
            k: copy.deepcopy(v)
            for k, v in self.claim_data.items()
            if k not in {"claimValidity", "currentLeaseExpiresAt"}
        }
        self.progress.update(
            targetStatus="RUNNING",
            isCurrentAttempt=True,
            currentValidity="VALID",
            lease={
                "currentLeaseExpiresAt": self.claim.lease_expires_at,
                "lastRenewalSequence": "0",
                "lastRenewalKey": None,
                "lastRenewedAt": None,
                "nextRenewalSequence": "1",
            },
            acceptedPageSnapshot={
                "runId": 42,
                "coveragePlan": copy.deepcopy(self.coverage),
                "operationStatus": "PENDING",
                "groups": [{"group": g, "pages": []} for g in groups],
            },
        )
        self.renewal = {"attemptId": "3", "generation": "1", "renewalSequence": "1",
            "renewalKey": build_renewal_key(attempt_id=3, generation=1, renewal_sequence=1),
            "grantedAt": "2026-09-02T00:01:00Z", "grantedLeaseExpiresAt": "2026-09-02T00:03:00Z", "replay": False,
            "currentLeaseExpiresAt": "2026-09-02T00:03:00Z", "currentValidity": "VALID", "asOf": "2026-09-02T00:01:00Z"}

    def response(self, data, status=200):
        response = Mock(status_code=status)
        response.iter_content.return_value = iter([json.dumps({"isSuccess": True, "data": data}).encode()])
        return response

    def test_exact_claim_http(self):
        response = self.response(self.claim_data)
        with patch("mate_pipelines.backfill.bound_client.requests.post", return_value=response) as post:
            self.assertEqual(
                claim_attempt("https://fixture.invalid/", context=self.context, auth_token="fixture"), self.claim_data  # noqa: S106 - 테스트용 가짜 토큰
            )
        post.assert_called_once_with(
            "https://fixture.invalid/internal/v1/nara/range-collection/attempts/3/claim",
            timeout=10,
            stream=True,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "Authorization": "Bearer fixture",
            },
            json={"requestId": "1", "targetId": "2", "dagRunId": "run", "claimKey": self.context.claim_key()},
        )
        response.close.assert_called_once_with()

    def test_exact_progress_get_and_renewal_body(self):
        with patch(
            "mate_pipelines.backfill.bound_client.requests.get", return_value=self.response(self.progress)
        ) as get:
            self.assertEqual(fetch_attempt_progress("https://fixture.invalid", context=self.bound), self.progress)
        self.assertEqual(get.call_args.args[0], "https://fixture.invalid/internal/v1/nara/range-collection/attempts/3/progress")
        self.assertEqual(get.call_args.kwargs["params"], {"requestId": "1", "targetId": "2"})
        self.assertNotIn("json", get.call_args.kwargs)
        with patch(
            "mate_pipelines.backfill.bound_client.requests.post", return_value=self.response(self.renewal)
        ) as post:
            self.assertEqual(
                renew_attempt_lease("https://fixture.invalid", context=self.bound, renewal_sequence="1"), self.renewal
            )
        self.assertTrue(post.call_args.args[0].endswith("/3/lease-renewals"))
        self.assertEqual(
            post.call_args.kwargs["json"],
            {
                "requestId": "1",
                "targetId": "2",
                "dagRunId": "run",
                "claimKey": self.context.claim_key(),
                "generation": "1",
                "renewalSequence": "1",
                "renewalKey": self.renewal["renewalKey"],
            },
        )

    def test_all_calls_fix_transport_limits(self):
        for function, context, data, extra in ((claim_attempt, self.context, self.claim_data, {}),
            (fetch_attempt_progress, self.bound, self.progress, {}),
            (renew_attempt_lease, self.bound, self.renewal, {"renewal_sequence": "1"})):
            with patch(
                "mate_pipelines.backfill.bound_client._request_backend_json",
                return_value={"isSuccess": True, "data": data},
            ) as request:
                function("https://fixture.invalid", context=context, **extra)
            self.assertEqual(request.call_args.kwargs["expected_success_status"], 200)
            self.assertEqual(request.call_args.kwargs["max_response_bytes"], 8388608)

    def test_terminal_and_readiness_use_existing_bounded_transport(self):
        from mate_pipelines.backfill.bound_client import fetch_bound_readiness, post_attempt_terminal
        from mate_pipelines.backfill.bound_terminal import build_report

        from tests.test_backfill_bound_terminal import ready_fixture, terminal_fixture
        report = build_report(self.bound, succeeded=True)
        ready, _ = ready_fixture(self.bound, self.progress)
        for function, data, extra, suffix in (
            (post_attempt_terminal, terminal_fixture(self.bound, report), {"report": report}, "/attempts/3/terminal"),
            (fetch_bound_readiness, ready, {}, "/collection-runs/42/operations/BID_NOTICE_LIST/readiness")):
            with patch(
                "mate_pipelines.backfill.bound_client._request_backend_json",
                return_value={"isSuccess": True, "data": data},
            ) as request:
                self.assertEqual(function("https://fixture.invalid", context=self.bound, **extra), data)
                self.assertTrue(request.call_args.args[1].endswith(suffix))
                self.assertEqual(request.call_args.kwargs["max_response_bytes"], 8388608)
                self.assertEqual(request.call_args.kwargs["expected_success_status"], 200)

    def test_prepared_explicit_nulls_are_read_only(self):
        data = copy.deepcopy(self.progress)
        data.update(
            attemptStatus="PREPARED",
            targetStatus="QUEUED",
            isCurrentAttempt=False,
            currentValidity="NOT_CLAIMED",
            runId=None,
            claim=None,
            lease=None,
            acceptedPageSnapshot=None,
        )
        self.assertEqual(validate_progress_response(data, self.context), data)
        for key in ("runId", "claim", "lease", "acceptedPageSnapshot"):
            bad = copy.deepcopy(data)
            del bad[key]
            with self.subTest(key=key), self.assertRaises(BackendCollectionRunError):
                validate_progress_response(bad, self.context)
        self.assertEqual(validate_progress_response(self.progress, self.context), self.progress)

    def test_lost_claim_response_recovered_with_original_owner_context(self):
        for state, as_of in (("LEASE_EXPIRED", "2026-09-02T00:03:00Z"), ("INACTIVE", "2026-09-02T00:01:00Z")):
            data = copy.deepcopy(self.progress)
            data.update(currentValidity=state, asOf=as_of)
            self.assertEqual(validate_progress_response(data, self.context), data)
            data["claim"]["claimKey"] = "47ea78fd-b043-5b51-9bf8-250e1c3f1eff"
            with self.assertRaises(BackendCollectionRunError):
                validate_progress_response(data, self.context)

    def test_inactive_pointer_priority_and_hidden_inactivity(self):
        for changes in ({"isCurrentAttempt": False}, {"targetStatus": "QUEUED"}):
            for state in ("VALID", "LEASE_EXPIRED", "HARD_DEADLINE", "RESET"):
                data = copy.deepcopy(self.progress)
                data.update(changes, currentValidity=state)
                with self.subTest(changes=changes, state=state), self.assertRaises(BackendCollectionRunError):
                    validate_progress_response(data, self.context)
            data["currentValidity"] = "INACTIVE"
            self.assertEqual(validate_progress_response(data, self.context), data)
        data = copy.deepcopy(self.progress)
        data["currentValidity"] = "INACTIVE"
        self.assertEqual(validate_progress_response(data, self.context), data)

    def test_context_and_plan_mismatch(self):
        for field, value in (
            ("requestId", "9"),
            ("targetId", "9"),
            ("attemptId", "9"),
            ("attemptNumber", True),
            ("dagRunId", "other"),
            ("runId", True),
            ("runId", 43),
            ("preparedAt", "2026-09-02T00:00:00.000000001Z"),
        ):
            data = copy.deepcopy(self.claim_data)
            data[field] = value
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                validate_claim_response(data, self.bound)
        data = copy.deepcopy(self.progress)
        data["acceptedPageSnapshot"]["runId"] = 99
        with self.assertRaises(BackendCollectionRunError):
            validate_progress_response(data, self.bound)
        for field in ("coveragePlan",):
            data = copy.deepcopy(self.claim_data)
            data[field]["pageSize"] = 20
            with self.assertRaises(BackendCollectionRunError):
                validate_claim_response(data, self.bound)

    def test_long_string_and_timestamp_exactness(self):
        for value in (True, 1, "0", "01", "+1", " 1", "1 ", str(2**63), "١", ""):
            with self.subTest(value=value), self.assertRaises(BackendCollectionRunError):
                long_string(value)
        self.assertEqual(long_string(str(2**63 - 1)), 2**63 - 1)
        base = instant_ns("2026-09-02T00:00:00Z")
        self.assertEqual(instant_ns("2026-09-02T00:00:00.000000001Z"), base + 1)
        self.assertEqual(instant_ns("2026-09-02T00:00:00.123456789Z"), base + 123456789)
        for stamp in (
            "2026-09-02T00:00:00.1Z",
            "2026-09-02T00:00:00+00:00",
            "2026-09-02T00:00:00.0000000001Z",
            "2026-02-30T00:00:00Z",
        ):
            with self.subTest(stamp=stamp), self.assertRaises(BackendCollectionRunError):
                instant_ns(stamp)

    def test_namespace_and_first_binding_mismatch(self):
        for field, value in (
            ("claimKey", "47ea78fd-b043-5b51-9bf8-250e1c3f1eff"),
            ("generation", "2"),
            ("claimedAt", "2026-09-02T00:00:01.000000001Z"),
            ("leaseExpiresAt", "2026-09-02T00:02:00Z"),
            ("processingDeadlineAt", "2026-09-02T00:30:02Z"),
        ):
            data = copy.deepcopy(self.claim_data)
            data["claim"][field] = value
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                validate_claim_response(data, self.bound)
        data = copy.deepcopy(self.renewal)
        data["renewalKey"] = self.context.claim_key()
        with self.assertRaises(BackendCollectionRunError):
            validate_renewal_response(data, self.bound, "1")

    def test_separate_enums_and_exact_deadlines(self):
        for as_of, claim_state, progress_state in (("2026-09-02T00:02:00.999999999Z", "VALID", "VALID"),
            ("2026-09-02T00:02:01Z", "LEASE_EXPIRED", "LEASE_EXPIRED"),
            ("2026-09-02T00:30:01Z", "PROCESSING_DEADLINE_EXCEEDED", "HARD_DEADLINE")):
            claim = copy.deepcopy(self.claim_data)
            claim.update(asOf=as_of, claimValidity=claim_state)
            self.assertEqual(validate_claim_response(claim, self.bound), claim)
            progress = copy.deepcopy(self.progress)
            progress.update(asOf=as_of, currentValidity=progress_state)
            self.assertEqual(validate_progress_response(progress, self.bound), progress)
        for invalid in ("HARD_DEADLINE", "NOT_CLAIMED", "RESET", None, []):
            data = copy.deepcopy(self.claim_data)
            data["claimValidity"] = invalid
            with self.assertRaises(BackendCollectionRunError):
                validate_claim_response(data, self.bound)

    def test_renewal_last_only_and_original_deadline(self):
        for changes in ({"grantedLeaseExpiresAt": "2026-09-02T00:02:59Z"},
            {"currentLeaseExpiresAt": "2026-09-02T00:31:00Z", "grantedLeaseExpiresAt": "2026-09-02T00:31:00Z"},
            {"replay": "false"}, {"renewalSequence": "2"}, {"generation": "2"}, {"currentValidity": "NOT_CLAIMED"}):
            data = self.renewal | changes
            with self.subTest(changes=changes), self.assertRaises(BackendCollectionRunError):
                validate_renewal_response(data, self.bound, "1")
        for validity in ("RESET", "INACTIVE"):
            data = self.renewal | {"currentValidity": validity, "replay": True}
            self.assertEqual(validate_renewal_response(data, self.bound, "1"), data)

    def test_progress_sequence_null_contract_and_max(self):
        for changes in ({"lastRenewalKey": self.context.claim_key()}, {"lastRenewedAt": "2026-09-02T00:00:02Z"},
                        {"nextRenewalSequence": None}, {"lastRenewalSequence": 0}):
            data = copy.deepcopy(self.progress)
            data["lease"].update(changes)
            with self.assertRaises(BackendCollectionRunError):
                validate_progress_response(data, self.bound)
        data = copy.deepcopy(self.progress)
        maximum = 2**63 - 1
        data["lease"].update(
            lastRenewalSequence=str(maximum),
            nextRenewalSequence=None,
            lastRenewalKey=build_renewal_key(attempt_id=3, generation=1, renewal_sequence=maximum),
            lastRenewedAt="2026-09-02T00:00:02Z",
        )
        self.assertEqual(validate_progress_response(data, self.bound), data)

    def test_safe_envelope_and_http_errors(self):
        for envelope in (
            self.claim_data,
            {"isSuccess": False, "code": "secret", "message": "secret"},
            {"isSuccess": True},
            {"isSuccess": 1, "data": self.claim_data},
            {"isSuccess": True, "data": None},
        ):
            with patch("mate_pipelines.backfill.bound_client._request_backend_json", return_value=envelope):
                with self.assertRaises(BackendCollectionRunError) as error:
                    claim_attempt("https://fixture.invalid", context=self.context)
            self.assertNotIn("secret", str(error.exception))
        for status in (201, 204, 400, 404, 409, 500):
            response = self.response({"secret": "hidden"}, status=status)
            with patch("mate_pipelines.backfill.bound_client.requests.post", return_value=response) as post:
                with self.assertRaises(BackendCollectionRunError) as error:
                    claim_attempt("https://fixture.invalid", context=self.context)
            self.assertEqual(post.call_count, 1)
            self.assertEqual(error.exception.http_status, status)
            response.close.assert_called_once_with()
            response.iter_content.assert_not_called()
            self.assertNotIn("hidden", str(error.exception))

    def test_success_envelope_metadata_is_forward_compatible(self):
        envelope = {"isSuccess": True, "data": self.claim_data, "traceId": "fixture", "metadata": {"version": 1}}
        with patch("mate_pipelines.backfill.bound_client._request_backend_json", return_value=envelope):
            self.assertEqual(claim_attempt("https://fixture.invalid", context=self.context), self.claim_data)
        malformed = copy.deepcopy(envelope)
        malformed["data"]["unknownField"] = "value"
        with patch("mate_pipelines.backfill.bound_client._request_backend_json", return_value=malformed):
            with self.assertRaises(BackendCollectionRunError):
                claim_attempt("https://fixture.invalid", context=self.context)

    def test_invalid_consumer_context_fails_before_request(self):
        for context in (None, replace(self.context, request_id="01"), replace(self.context, attempt_number=True)):
            with patch("mate_pipelines.backfill.bound_client.requests.post") as post:
                with self.assertRaises(BackendCollectionRunError):
                    claim_attempt("https://fixture.invalid", context=context)
                post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
