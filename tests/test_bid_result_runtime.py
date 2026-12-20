import unittest
from types import MappingProxyType
from unittest.mock import call, patch

import pendulum
from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.bid_result import runtime
from mate_pipelines.nara.bid_notice_sources import BidNoticeBusinessType
from mate_pipelines.nara.bid_result_client import BidResultFetchedPage
from mate_pipelines.remote_errors import RemoteCallError, RemoteErrorType
from mate_pipelines.task_execution import FinalRemoteCallFailure


def nara_payload(total_count=1):
    return {
        "response": {
            "header": {"resultCode": "00", "resultMsg": "NORMAL SERVICE."},
            "body": {"totalCount": total_count, "items": []},
        }
    }


def page(total_count=1, page_no=1, num_of_rows=999, operation="GET_SCSBID_LIST_STTUS_THNG"):
    return BidResultFetchedPage(
        source_operation=operation,
        business_type=BidNoticeBusinessType.GOODS,
        request_params=MappingProxyType({"pageNo": page_no, "numOfRows": num_of_rows}),
        payload_json=nara_payload(total_count),
    )


def target(**overrides):
    value = {
        "collectionRunId": 101,
        "targetId": 55,
        "targetBinding": "NOTICE",
        "sourceOperation": "GET_SCSBID_LIST_STTUS_THNG",
        "businessType": "GOODS",
        "bidNtceNo": "20260811001",
        "bidNtceOrd": "00",
        "bidResultId": None,
        "bidClsfcNo": None,
        "rbidNo": None,
        "directRequestKey": "BID_RESULT:award:20260811001:00",
    }
    value.update(overrides)
    return value


class BidResultRuntimePlanningTests(unittest.TestCase):
    def test_recheck_plan_uses_five_minute_kst_bucket_and_stable_key(self):
        anchor = pendulum.datetime(2026, 8, 11, 15, 7, 42, tz="Asia/Seoul")
        first = runtime.build_scheduled_recheck_plan(anchor, "100")
        second = runtime.build_scheduled_recheck_plan(anchor, 100)
        self.assertEqual(first, second)
        self.assertEqual(first["windowStart"], "2026-08-11T15:05:00+09:00")
        self.assertEqual(first["windowEnd"], "2026-08-11T15:09:59+09:00")
        self.assertTrue(first["collectionRunKey"].endswith("2026-08-11T06:07:42Z"))

    def test_recheck_limit_rejects_bool_float_blank_and_boundaries(self):
        anchor = pendulum.now("Asia/Seoul")
        for value in (True, False, 0, 101, 1.5, "", "1.5", "１００"):
            with self.subTest(value=value), self.assertRaises(AirflowFailException):
                runtime.build_scheduled_recheck_plan(anchor, value)

    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=100)
    def test_prepare_summary_targets_accepts_zero_without_inventing_work(self, max_map):
        self.assertEqual(
            runtime.prepare_summary_targets(
                {"collectionRunId": 101, "selectedTargetCount": 0, "targets": []}
            ),
            [],
        )

    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=1)
    def test_prepare_summary_targets_rejects_count_and_mapping_overflow(self, max_map):
        with self.assertRaises(AirflowFailException):
            runtime.prepare_summary_targets(
                {"collectionRunId": 101, "selectedTargetCount": 2, "targets": [{}, {}]}
            )
        with self.assertRaises(AirflowFailException):
            runtime.prepare_summary_targets(
                {"collectionRunId": 101, "selectedTargetCount": 1, "targets": []}
            )

    def test_total_count_accepts_official_no_data_and_rejects_malformed_values(self):
        self.assertEqual(
            runtime.bid_result_total_count({"response": {"header": {"resultCode": "03"}}}),
            0,
        )
        for value in (None, True, -1, "1", 1.5):
            with self.subTest(value=value), self.assertRaises(runtime.BidResultPayloadContractError):
                runtime.bid_result_total_count(nara_payload(value))
        for payload in ({}, {"response": []}, {"response": {"body": []}}):
            with self.subTest(payload=payload), self.assertRaises(runtime.BidResultPayloadContractError):
                runtime.bid_result_total_count(payload)


class BidResultDirectTargetTests(unittest.TestCase):
    @patch("mate_pipelines.bid_result.runtime._post_page")
    @patch("mate_pipelines.bid_result.runtime._fetch_direct_page")
    def test_zero_count_award_is_ingested_as_one_no_data_page(self, fetch, post):
        fetch.return_value = page(0)
        runtime.sync_direct_target(target())
        post.assert_called_once_with(target(), fetch.return_value, 1, 1)

    @patch("mate_pipelines.bid_result.runtime._post_page")
    @patch("mate_pipelines.bid_result.runtime._fetch_direct_page")
    def test_pagination_posts_all_pages_with_one_stable_page_count(self, fetch, post):
        first, second, third = page(1999, 1), page(1999, 2), page(1999, 3)
        fetch.side_effect = (first, second, third)
        value = target()
        runtime.sync_direct_target(value)
        self.assertEqual(fetch.call_args_list, [call(value, 1), call(value, 2), call(value, 3)])
        self.assertEqual(
            post.call_args_list,
            [call(value, first, 1, 3), call(value, second, 2, 3), call(value, third, 3, 3)],
        )

    @patch("mate_pipelines.bid_result.runtime._report_target_failure")
    @patch("mate_pipelines.bid_result.runtime._post_page")
    @patch("mate_pipelines.bid_result.runtime._fetch_direct_page")
    def test_malformed_first_page_is_never_ingested_or_given_fake_page_count(
        self, fetch, post, report
    ):
        malformed = page(1)
        object.__setattr__(malformed, "payload_json", {"response": {"body": {}}})
        fetch.return_value = malformed
        value = target()
        runtime.sync_direct_target(value)
        post.assert_not_called()
        report.assert_called_once_with(
            value, 1, error_type=RemoteErrorType.CONTRACT_ERROR, retryable=False
        )

    @patch("mate_pipelines.bid_result.runtime._report_target_failure")
    @patch("mate_pipelines.bid_result.runtime._post_page")
    @patch("mate_pipelines.bid_result.runtime._fetch_direct_page")
    def test_total_count_drift_stops_before_inconsistent_page_is_ingested(
        self, fetch, post, report
    ):
        value = target()
        fetch.side_effect = (page(1000, 1), page(999, 2))
        runtime.sync_direct_target(value)
        post.assert_called_once()
        report.assert_called_once_with(
            value, 2, error_type=RemoteErrorType.CONTRACT_ERROR, retryable=False
        )

    @patch("mate_pipelines.bid_result.runtime._report_target_failure")
    @patch("mate_pipelines.bid_result.runtime._post_page")
    @patch("mate_pipelines.bid_result.runtime._fetch_direct_page")
    def test_final_retryable_middle_page_failure_is_reported_and_stops(
        self, fetch, post, report
    ):
        value = target()
        failure = FinalRemoteCallFailure(
            remote_system="NARA", error_type=RemoteErrorType.TIMEOUT
        )
        fetch.side_effect = (page(1000, 1), failure)
        runtime.sync_direct_target(value)
        post.assert_called_once()
        report.assert_called_once_with(
            value, 2, error_type=RemoteErrorType.TIMEOUT, retryable=True
        )
        self.assertEqual(fetch.call_count, 2)

    @patch("mate_pipelines.bid_result.runtime._report_target_failure")
    @patch("mate_pipelines.bid_result.runtime._post_page")
    @patch("mate_pipelines.bid_result.runtime._fetch_direct_page")
    def test_permanent_first_call_failure_reports_without_ingest(self, fetch, post, report):
        value = target()
        fetch.return_value = FinalRemoteCallFailure(
            remote_system="NARA", error_type=RemoteErrorType.INVALID_REQUEST
        )
        runtime.sync_direct_target(value)
        post.assert_not_called()
        report.assert_called_once_with(
            value, 1, error_type=RemoteErrorType.INVALID_REQUEST, retryable=False
        )

    def test_page_request_keys_are_stable_and_distinguish_pages_and_executions(self):
        first = runtime._page_request_key(target(), 1)
        self.assertEqual(first, runtime._page_request_key(target(), 1))
        self.assertNotEqual(first, runtime._page_request_key(target(), 2))
        other = target(directRequestKey="BID_RESULT:award:20260811001:00:cls=46:rbid=07")
        self.assertNotEqual(first, runtime._page_request_key(other, 1))


class BidResultUnresolvedPaginationTests(unittest.TestCase):
    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=10)
    @patch("mate_pipelines.bid_result.runtime.execute_remote_call")
    def test_keyset_pages_are_combined_and_receive_collection_context(self, execute, max_map):
        execute.side_effect = (
            {"targets": [{"targetId": 1}], "hasNext": True, "nextAfterTargetId": 1},
            {"targets": [{"targetId": 2}], "hasNext": False, "nextAfterTargetId": None},
        )
        self.assertEqual(
            runtime.load_unresolved_targets(101),
            [{"targetId": 1, "collectionRunId": 101}, {"targetId": 2, "collectionRunId": 101}],
        )

    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=10)
    @patch("mate_pipelines.bid_result.runtime.execute_remote_call")
    def test_non_advancing_cursor_is_rejected(self, execute, max_map):
        execute.side_effect = (
            {"targets": [{"targetId": 1}], "hasNext": True, "nextAfterTargetId": 1},
            {"targets": [{"targetId": 2}], "hasNext": True, "nextAfterTargetId": 1},
        )
        with self.assertRaises(AirflowFailException):
            runtime.load_unresolved_targets(101)



class BidResultDetailBatchTests(unittest.TestCase):
    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=1024)
    def test_targets_over_map_length_are_grouped_into_batches_in_order(self, max_map):
        targets = [{"targetId": index} for index in range(1, 1425)]

        batches = runtime.batch_detail_targets(targets)

        self.assertEqual(len(batches), 143)
        self.assertTrue(all(len(batch) <= runtime.DETAIL_TARGET_BATCH_SIZE for batch in batches))
        self.assertEqual([target for batch in batches for target in batch], targets)

    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=1024)
    def test_zero_targets_create_no_batches(self, max_map):
        self.assertEqual(runtime.batch_detail_targets([]), [])

    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=2)
    def test_batch_count_over_map_length_is_rejected(self, max_map):
        targets = [{"targetId": index} for index in range(runtime.DETAIL_TARGET_BATCH_SIZE * 2 + 1)]
        with self.assertRaisesRegex(AirflowFailException, "max_map_length"):
            runtime.batch_detail_targets(targets)

    @patch("mate_pipelines.bid_result.runtime.load_unresolved_targets")
    @patch("mate_pipelines.bid_result.runtime.sync_direct_target")
    def test_first_attempt_syncs_each_target_in_order(self, sync_direct_target, load_unresolved):
        targets = [{"targetId": 1, "collectionRunId": 101}, {"targetId": 2, "collectionRunId": 101}]

        runtime.sync_direct_targets(targets, retry_attempt=False)

        self.assertEqual([call.args[0] for call in sync_direct_target.call_args_list], targets)
        load_unresolved.assert_not_called()

    @patch("mate_pipelines.bid_result.runtime.sync_direct_target")
    def test_retryable_error_does_not_take_attempt_from_later_targets(self, sync_direct_target):
        targets = [{"targetId": 1, "collectionRunId": 101}, {"targetId": 2, "collectionRunId": 101}]
        error = RemoteCallError(
            "timeout",
            remote_system="NARA",
            error_type=RemoteErrorType.TIMEOUT,
            retryable=True,
        )
        sync_direct_target.side_effect = (error, None)

        with self.assertRaises(RemoteCallError) as raised:
            runtime.sync_direct_targets(targets, retry_attempt=False)

        self.assertIs(raised.exception, error)
        self.assertEqual([call.args[0] for call in sync_direct_target.call_args_list], targets)

    @patch("mate_pipelines.bid_result.runtime.load_unresolved_targets")
    @patch("mate_pipelines.bid_result.runtime.sync_direct_target")
    def test_retry_skips_targets_already_resolved_by_backend(self, sync_direct_target, load_unresolved):
        targets = [{"targetId": 1, "collectionRunId": 101}, {"targetId": 2, "collectionRunId": 101}]
        load_unresolved.return_value = [{"targetId": 2, "collectionRunId": 101}]

        runtime.sync_direct_targets(targets, retry_attempt=True)

        load_unresolved.assert_called_once_with(101)
        self.assertEqual([call.args[0] for call in sync_direct_target.call_args_list], [targets[1]])

    @patch("mate_pipelines.bid_result.runtime._max_map_length", return_value=1)
    @patch("mate_pipelines.bid_result.runtime.execute_remote_call")
    def test_unresolved_targets_over_map_length_but_within_batches_are_loaded(self, execute, max_map):
        execute.side_effect = (
            {
                "targets": [{"targetId": index} for index in range(1, runtime.DETAIL_TARGET_BATCH_SIZE + 1)],
                "hasNext": False,
                "nextAfterTargetId": None,
            },
        )

        self.assertEqual(len(runtime.load_unresolved_targets(101)), runtime.DETAIL_TARGET_BATCH_SIZE)

if __name__ == "__main__":
    unittest.main()
