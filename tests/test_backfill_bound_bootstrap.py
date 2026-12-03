import copy
import unittest
from dataclasses import replace

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_bootstrap import bootstrap_context, bound_identity
from mate_pipelines.backfill.bound_contract import profile_operations, validate_progress_response

from tests import test_backfill_bound_client as fixtures


def bound_fixture():
    fixture = fixtures.BoundClientTests()
    fixture.setUp()
    context = replace(fixture.bound, dag_run_id="mate_range_attempt_3", logical_task_id="execute_bound_attempt")
    progress = copy.deepcopy(fixture.progress)
    progress.update(dagRunId=context.dag_run_id)
    progress["claim"]["claimKey"] = context.claim_key()
    identity = {"requestId": "1", "targetId": "2", "attemptId": "3"}
    return context, progress, identity


class BoundBootstrapTests(unittest.TestCase):
    def test_profile_extensions_are_frozen_and_legacy_stays_list_only(self):
        context, progress, identity = bound_fixture()
        legacy = bootstrap_context(progress, identity=identity, dag_run_id=context.dag_run_id)
        self.assertEqual((legacy.collection_profile, legacy.expected_operations), ("LIST_ONLY", ("BID_NOTICE_LIST",)))
        operations = profile_operations("LIST_WITH_DETAILS", context.plan)
        progress.update(collectionProfile="LIST_WITH_DETAILS", expectedOperations=list(operations))
        progress["operationStates"] = [{"operation": operation, "status": "PENDING"} for operation in operations]
        restored = bootstrap_context(progress, identity=identity, dag_run_id=context.dag_run_id)
        self.assertEqual(restored.expected_operations, operations)
        self.assertEqual(restored.collection_profile, "LIST_WITH_DETAILS")
        for update in ({"collectionProfile": "UNKNOWN"}, {"expectedOperations": list(reversed(operations))},
                       {"expectedOperations": [*operations, "BID_RESULT"]}):
            bad = {**progress, **update}
            with self.subTest(update=update), self.assertRaises(BackendCollectionRunError):
                bootstrap_context(bad, identity=identity, dag_run_id=context.dag_run_id)
        for missing in ("collectionProfile", "expectedOperations"):
            bad = dict(progress)
            del bad[missing]
            with self.assertRaises(BackendCollectionRunError):
                bootstrap_context(bad, identity=identity, dag_run_id=context.dag_run_id)
        with self.assertRaises(BackendCollectionRunError):
            validate_progress_response(progress, context)

    def test_exact_conf_and_server_frozen_plan(self):
        context, progress, identity = bound_fixture()
        restored = bootstrap_context(progress, identity=identity, dag_run_id=context.dag_run_id)
        self.assertEqual(restored.plan, context.plan)
        self.assertEqual(restored.claim_key(), context.claim_key())
        self.assertEqual(restored.logical_task_id, "execute_bound_attempt")
        self.assertEqual(restored.map_index, -1)

    def test_legacy_only_without_reserved_identity(self):
        self.assertIsNone(bound_identity({"start_date": "2024-01-01"}, "manual__legacy"))
        for conf, run in [
            ({}, "mate_range_attempt_3"),
            ({"attemptId": "3"}, "manual"),
            ({"requestId": "1", "targetId": "2", "attemptId": "03"}, "mate_range_attempt_03"),
            ({"requestId": "1", "targetId": "2", "attemptId": "3", "window": "x"}, "mate_range_attempt_3"),
        ]:
            with self.subTest(conf=conf), self.assertRaises(BackendCollectionRunError):
                bound_identity(conf, run)

    def test_mismatched_response_identity_plan_and_owner_rejected(self):
        context, progress, identity = bound_fixture()
        for field, value in (("requestId", "9"), ("dagRunId", "other"), ("attemptNumber", True)):
            bad = copy.deepcopy(progress)
            bad[field] = value
            with self.subTest(field=field), self.assertRaises(BackendCollectionRunError):
                bootstrap_context(bad, identity=identity, dag_run_id=context.dag_run_id)
        bad = copy.deepcopy(progress)
        bad["coveragePlan"]["windowStart"] = "2026-08-31T15:00:00.000000001Z"
        with self.assertRaises(BackendCollectionRunError):
            bootstrap_context(bad, identity=identity, dag_run_id=context.dag_run_id)

    def test_new_terminal_target_states_are_inactive_facts(self):
        context, progress, _ = bound_fixture()
        for status in ("SUCCEEDED", "RETRY_WAIT", "NEEDS_REVIEW"):
            data = copy.deepcopy(progress)
            data.update(targetStatus=status, currentValidity="INACTIVE")
            self.assertEqual(validate_progress_response(data, context), data)
            data["currentValidity"] = "VALID"
            with self.assertRaises(BackendCollectionRunError):
                validate_progress_response(data, context)
