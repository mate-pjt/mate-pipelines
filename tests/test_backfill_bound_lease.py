import copy
import unittest
from dataclasses import replace
from threading import Event, Thread
from time import monotonic
from unittest.mock import Mock, patch

from mate_pipelines.backfill.bound_lease import BoundExecutionStopped, BoundLease

from tests.test_backfill_bound_bootstrap import bound_fixture


class BoundLeaseTests(unittest.TestCase):
    def test_rtt_is_charged_and_server_hard_never_extends_local_budget(self):
        context, progress, _ = bound_fixture()
        now = [5.0]
        lease = BoundLease(context=context, progress=progress, request_started=0, task_started=0,
            fetch_progress=Mock(), renew=Mock(), clock=lambda: now[0])
        self.assertEqual(lease._lease, 119)
        self.assertEqual(lease._hard, 1799)
        later = copy.deepcopy(progress)
        lease.update(later, 50)
        self.assertEqual(lease._hard, 1799)
        now[0] = 1799
        with self.assertRaises(BoundExecutionStopped):
            lease.check(final=True)
        long_context = replace(context, claim=replace(context.claim, processing_deadline_at="2026-09-03T00:00:01Z"))
        long_lease = BoundLease(context=long_context, progress=progress, request_started=0, task_started=0,
            fetch_progress=Mock(), renew=Mock(), clock=lambda: 0)
        self.assertEqual(long_lease._hard, 1800)

    def test_renewal_loss_recovers_server_next_sequence_without_increment_guess(self):
        context, progress, _ = bound_fixture()
        fetch = Mock(return_value=progress)
        renew = Mock(side_effect=RuntimeError("fixture"))
        lease = BoundLease(context=context, progress=progress, request_started=0, task_started=0,
            fetch_progress=fetch, renew=renew, clock=lambda: 0)
        lease.heartbeat_once()
        renew.assert_called_once_with("1")
        fetch.assert_called_once()
        lease.check()

    def test_uncertain_progress_blocks_new_calls_and_stops_after_three_reads(self):
        context, progress, _ = bound_fixture()
        fetch = Mock(side_effect=RuntimeError("fixture"))
        lease = BoundLease(context=context, progress=progress, request_started=0, task_started=0,
            fetch_progress=fetch, renew=Mock(side_effect=RuntimeError("fixture")), clock=lambda: 0)
        lease.heartbeat_once()
        self.assertEqual(fetch.call_count, 3)
        with self.assertRaises(BoundExecutionStopped):
            lease.check()

    def test_independent_heartbeat_runs_while_main_http_is_blocked(self):
        context, progress, _ = bound_fixture()
        renewed = Event()
        blocked_http, release_http = Event(), Event()
        initial = copy.deepcopy(progress)
        initial["asOf"] = "2026-09-02T00:02:00.880Z"
        started = monotonic()
        lease = BoundLease(context=context, progress=initial, request_started=started, task_started=started,
            fetch_progress=lambda: progress, renew=lambda sequence: renewed.set())
        def blocking_get(*args, **kwargs):
            blocked_http.set()
            release_http.wait(3)
            return Mock(status_code=200, json=lambda: {"response": {"header": {"resultCode": "00"}}})
        from mate_pipelines.nara.client import fetch_nara_json
        with patch("mate_pipelines.nara.client.requests.get", side_effect=blocking_get) as get, lease:
            source_thread = Thread(target=lambda: fetch_nara_json("https://source.fixture", {}, 10))
            source_thread.start()
            try:
                self.assertTrue(blocked_http.wait(2))
                self.assertTrue(renewed.wait(2), "heartbeat must run before the source HTTP returns")
                self.assertTrue(source_thread.is_alive())
                get.assert_called_once()
            finally:
                release_http.set()
                source_thread.join(2)
        self.assertFalse(lease._thread.is_alive())

    def test_read_reconciliation_survives_uncertainty_and_expired_write_lease(self):
        context, progress, _ = bound_fixture()
        now = [0]
        ended = copy.deepcopy(progress)
        ended.update(targetStatus="SUCCEEDED", currentValidity="INACTIVE")
        fetch = Mock(side_effect=[RuntimeError("fixture"), progress, ended])
        lease = BoundLease(context=context, progress=progress, request_started=0, task_started=0,
            fetch_progress=fetch, renew=Mock(), clock=lambda: now[0])
        with self.assertRaises(RuntimeError):
            lease.reconcile()
        with self.assertRaises(BoundExecutionStopped):
            lease.check()
        self.assertEqual(lease.reconcile(), progress)
        lease.check()
        now[0] = 150
        with self.assertRaises(BoundExecutionStopped):
            lease.check(final=True)
        self.assertEqual(lease.reconcile(), ended)
        self.assertEqual(fetch.call_count, 3)

    def test_cutoff_stops_collection_before_final_write_budget(self):
        context, progress, _ = bound_fixture()
        now = [0]
        lease = BoundLease(context=context, progress=progress, request_started=0, task_started=0,
            fetch_progress=Mock(), renew=Mock(), clock=lambda: now[0])
        lease._lease = 1800
        now[0] = 1770
        with self.assertRaises(BoundExecutionStopped):
            lease.check()
        lease.check(final=True)
