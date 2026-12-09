import logging
import unittest
from unittest.mock import Mock, patch

from airflow.sdk.exceptions import AirflowFailException
from mate_pipelines.nara.purchase_item_payloads import PurchaseItemPayloadError
from mate_pipelines.purchase_item_automatic import (
    batch_unresolved_purchase_item_targets,
    keep_still_unresolved_targets,
    sync_purchase_item_window_page,
    sync_unresolved_purchase_item_target,
    sync_unresolved_purchase_item_target_batch,
)
from mate_pipelines.remote_errors import RemoteErrorType
from mate_pipelines.task_execution import FinalRemoteCallFailure

TOKEN = "11111111-2222-3333-4444-555555555555"
TARGET = {
    "targetId": 9,
    "bidNoticeId": 55,
    "bidNtceNo": "20260807001",
    "bidNtceOrd": "00",
    "businessType": "GOODS",
    "directRequestKey": "backend-seed",
}
CONTEXT = {
    "collectionRunId": 101,
    "collectionMode": "INCREMENTAL",
    "purchaseItemNumOfRows": 2,
}


def nara_payload(total_count):
    return {"response": {"body": {"totalCount": total_count, "items": {"item": []}}}}


class PurchaseItemAutomaticTests(unittest.TestCase):
    def setUp(self):
        self.logger = Mock(spec=logging.Logger)

    def test_window_posts_raw_payload_before_total_count_validation(self):
        source = {"payloadJson": nara_payload("broken"), "requestKey": "window-key"}
        events = []
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            collect_purchase_item_window_source_payload=Mock(return_value=source),
            execute_remote_call=Mock(side_effect=lambda **kwargs: kwargs["action"]()),
            _post_source_payload=Mock(side_effect=lambda *args, **kwargs: events.append("posted")),
            get_purchase_item_total_count=Mock(
                side_effect=lambda payload: (
                    events.append("validated"),
                    (_ for _ in ()).throw(PurchaseItemPayloadError("broken")),
                )[1]
            ),
            get_required_env=Mock(return_value="secret"),
        ):
            with self.assertRaisesRegex(AirflowFailException, "contract is invalid"):
                sync_purchase_item_window_page(
                    {
                        "queryWindow": {
                            "collectionMode": "INCREMENTAL",
                            "inqryBgnDt": "202608070000",
                            "inqryEndDt": "202608070029",
                        },
                        "businessType": "GOODS",
                        "pageNo": 1,
                        "numOfRows": 999,
                        "collectionRunId": 101,
                    },
                    logger=self.logger,
                )
        self.assertEqual(events, ["posted", "validated"])

    def test_non_object_raw_payload_is_never_sent_to_backend(self):
        post = Mock()
        source = {"payloadJson": "raw-array", "requestKey": "window-key"}
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            collect_purchase_item_window_source_payload=Mock(return_value=source),
            execute_remote_call=Mock(side_effect=lambda **kwargs: kwargs["action"]()),
            _post_source_payload=post,
            get_required_env=Mock(return_value="secret"),
        ):
            with self.assertRaisesRegex(AirflowFailException, "payloadJson object"):
                sync_purchase_item_window_page(
                    {
                        "queryWindow": {"collectionMode": "INCREMENTAL"},
                        "businessType": "GOODS",
                        "pageNo": 1,
                        "numOfRows": 999,
                        "collectionRunId": 101,
                    },
                    logger=self.logger,
                )
        post.assert_not_called()

    def test_direct_multi_page_uses_seeded_keys_and_never_returns_raw_payload(self):
        pages = {1: nara_payload(3), 2: nara_payload(3)}
        posted = []

        def execute_final(**kwargs):
            page_no = kwargs["context"].page_no
            return pages[page_no]

        def build_payload(**kwargs):
            return {
                "requestKey": f"backend-seed:page={kwargs['page_no']}",
                "targetPageCount": kwargs["target_page_count"],
                "payloadJson": kwargs["payload_json"],
            }

        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            execute_remote_call_with_final_failure_outcome=Mock(side_effect=execute_final),
            build_purchase_item_direct_source_payload=Mock(side_effect=build_payload),
            _post_source_payload=Mock(side_effect=lambda payload, **kwargs: posted.append(payload)),
            get_required_env=Mock(return_value="secret"),
        ):
            result = sync_unresolved_purchase_item_target(
                TARGET, CONTEXT, logger=self.logger
            )

        self.assertIsNone(result)
        self.assertEqual([item["requestKey"] for item in posted], [
            "backend-seed:page=1",
            "backend-seed:page=2",
        ])
        self.assertEqual([item["targetPageCount"] for item in posted], [2, 2])

    def test_nara_final_failure_is_reported_but_backend_delivery_failure_is_not(self):
        final_failure = FinalRemoteCallFailure(
            remote_system="NARA",
            error_type=RemoteErrorType.TIMEOUT,
        )
        report = Mock()
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            execute_remote_call_with_final_failure_outcome=Mock(return_value=final_failure),
            _report_direct_failure=report,
            get_required_env=Mock(return_value="secret"),
        ):
            sync_unresolved_purchase_item_target(TARGET, CONTEXT, logger=self.logger)
        report.assert_called_once()

        report.reset_mock()
        backend_error = AirflowFailException("backend rejected payload")
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            execute_remote_call_with_final_failure_outcome=Mock(return_value=nara_payload(1)),
            _post_source_payload=Mock(side_effect=backend_error),
            _report_direct_failure=report,
            get_required_env=Mock(return_value="secret"),
        ):
            with self.assertRaises(AirflowFailException) as raised:
                sync_unresolved_purchase_item_target(TARGET, CONTEXT, logger=self.logger)
        self.assertIs(raised.exception, backend_error)
        report.assert_not_called()

    def test_manual_token_reaches_every_direct_page_and_final_nara_failure(self):
        captured = []
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            execute_remote_call_with_final_failure_outcome=Mock(return_value=nara_payload(1)),
            build_purchase_item_direct_source_payload=Mock(
                side_effect=lambda **kwargs: captured.append(kwargs) or {
                    "requestKey": "backend-seed:page=1",
                    "payloadJson": kwargs["payload_json"],
                }
            ),
            _post_source_payload=Mock(),
            get_required_env=Mock(return_value="secret"),
        ):
            sync_unresolved_purchase_item_target(
                TARGET,
                {**CONTEXT, "collectionMode": "MANUAL_REPAIR"},
                logger=self.logger,
                manual_collection_request_id=7,
                manual_processing_token=TOKEN,
            )
        self.assertEqual(captured[0]["manual_collection_request_id"], 7)
        self.assertEqual(captured[0]["manual_processing_token"], TOKEN)

        final_failure = FinalRemoteCallFailure(
            remote_system="NARA",
            error_type=RemoteErrorType.RATE_LIMITED,
        )
        report = Mock()
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            execute_remote_call_with_final_failure_outcome=Mock(return_value=final_failure),
            _report_direct_failure=report,
            get_required_env=Mock(return_value="secret"),
        ):
            sync_unresolved_purchase_item_target(
                TARGET,
                {**CONTEXT, "collectionMode": "MANUAL_REPAIR"},
                logger=self.logger,
                manual_collection_request_id=7,
                manual_processing_token=TOKEN,
            )
        self.assertEqual(report.call_args.kwargs["manual_processing_token"], TOKEN)

class PurchaseItemUnresolvedBatchTests(unittest.TestCase):
    def setUp(self):
        self.logger = Mock(spec=logging.Logger)

    def test_batches_keep_order_and_cover_every_target_once(self):
        targets = [{**TARGET, "targetId": target_id} for target_id in range(1, 54)]

        batches = batch_unresolved_purchase_item_targets(targets)

        self.assertEqual([len(batch) for batch in batches], [25, 25, 3])
        self.assertEqual(
            [target["targetId"] for batch in batches for target in batch],
            list(range(1, 54)),
        )
        self.assertEqual(batch_unresolved_purchase_item_targets([]), [])
        with self.assertRaises(ValueError):
            batch_unresolved_purchase_item_targets(targets, 0)

    def test_retry_keeps_only_targets_backend_still_reports_unresolved(self):
        targets = [{**TARGET, "targetId": target_id} for target_id in (1, 2, 3)]
        unresolved = [{**TARGET, "targetId": 3}, {**TARGET, "targetId": 99}]

        kept = keep_still_unresolved_targets(targets, unresolved)

        self.assertEqual([target["targetId"] for target in kept], [3])
        self.assertEqual(keep_still_unresolved_targets(targets, []), [])

    def test_batch_syncs_each_target_in_order_with_same_context(self):
        targets = [{**TARGET, "targetId": target_id} for target_id in (7, 8, 9)]
        sync = Mock()
        with patch(
            "mate_pipelines.purchase_item_automatic.sync_unresolved_purchase_item_target",
            sync,
        ):
            sync_unresolved_purchase_item_target_batch(targets, CONTEXT, logger=self.logger)

        self.assertEqual(
            [call.args[0]["targetId"] for call in sync.call_args_list], [7, 8, 9]
        )
        for call in sync.call_args_list:
            self.assertIs(call.args[1], CONTEXT)
            self.assertIs(call.kwargs["logger"], self.logger)

    def test_batch_continues_after_reported_final_failure_and_stops_on_retryable_error(self):
        targets = [{**TARGET, "targetId": target_id} for target_id in (1, 2, 3)]
        final_failure = FinalRemoteCallFailure(
            remote_system="NARA",
            error_type=RemoteErrorType.TIMEOUT,
        )
        report = Mock()
        post = Mock()
        fetch = Mock(side_effect=[final_failure, nara_payload(0), nara_payload(0)])
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            execute_remote_call_with_final_failure_outcome=fetch,
            _report_direct_failure=report,
            _post_source_payload=post,
            get_required_env=Mock(return_value="secret"),
        ):
            sync_unresolved_purchase_item_target_batch(targets, CONTEXT, logger=self.logger)
        self.assertEqual(report.call_args.args[0]["targetId"], 1)
        self.assertEqual(post.call_count, 2)

        retryable = RuntimeError("retry later")
        post.reset_mock()
        with patch.multiple(
            "mate_pipelines.purchase_item_automatic",
            execute_remote_call_with_final_failure_outcome=Mock(
                side_effect=[nara_payload(0), retryable]
            ),
            _report_direct_failure=Mock(),
            _post_source_payload=post,
            get_required_env=Mock(return_value="secret"),
        ):
            with self.assertRaises(RuntimeError) as raised:
                sync_unresolved_purchase_item_target_batch(
                    targets, CONTEXT, logger=self.logger
                )
        self.assertIs(raised.exception, retryable)
        self.assertEqual(post.call_count, 1)


if __name__ == "__main__":
    unittest.main()
