import copy
import unittest
from dataclasses import replace

from mate_pipelines.backend.client import BackendCollectionRunError
from mate_pipelines.backfill.bound_contract import profile_operations, validate_progress_response

from tests.test_backfill_bound_bootstrap import bound_fixture


class BoundOperationStateTests(unittest.TestCase):
    def setUp(self):
        context, self.progress, _ = bound_fixture()
        self.context = replace(context, collection_profile="LIST_WITH_DETAILS",
            expected_operations=profile_operations("LIST_WITH_DETAILS", context.plan))
        self.progress.update(
            collectionProfile="LIST_WITH_DETAILS",
            expectedOperations=list(self.context.expected_operations),
            operationStates=[
                {"operation": operation, "status": "PENDING"} for operation in self.context.expected_operations
            ],
        )

    def test_preserves_every_actual_terminal_and_nonterminal_status(self):
        for status in ("PENDING", "RUNNING", "COMPLETED", "PARTIALLY_FAILED", "FAILED", "SKIPPED", "ABORTED"):
            data = copy.deepcopy(self.progress)
            data["operationStates"][1]["status"] = status
            self.assertEqual(validate_progress_response(data, self.context)["operationStates"][1]["status"], status)

    def test_details_missing_null_duplicate_reordered_or_unknown_states_are_rejected(self):
        states = self.progress["operationStates"]
        variants = [None, [], list(reversed(states)), [states[0]] * len(states),
            [{**states[0], "status": "SUCCESS"}, *states[1:]]]
        for value in variants:
            with self.subTest(value=value), self.assertRaises(BackendCollectionRunError):
                validate_progress_response({**self.progress, "operationStates": value}, self.context)
        missing = dict(self.progress)
        del missing["operationStates"]
        with self.assertRaises(BackendCollectionRunError):
            validate_progress_response(missing, self.context)

    def test_prepared_has_no_operation_snapshot_and_legacy_list_only_remains_readable(self):
        context, progress, _ = bound_fixture()
        self.assertEqual(validate_progress_response(progress, context), progress)
        prepared = copy.deepcopy(self.progress)
        prepared.update(attemptStatus="PREPARED", targetStatus="QUEUED", currentValidity="NOT_CLAIMED",
            runId=None, claim=None, lease=None, acceptedPageSnapshot=None, operationStates=None)
        context = replace(self.context, claim=None)
        self.assertEqual(validate_progress_response(prepared, context), prepared)
        with self.assertRaises(BackendCollectionRunError):
            validate_progress_response({**prepared, "operationStates": []}, context)
