"""실패한 공고 목록 증분 수집 구간(30분 window)을 골라 다시 수집하도록 요청하는 로직."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

import pendulum
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import get_current_context, task

from mate_pipelines.nara.window import build_incremental_window
from mate_pipelines.pipeline_logging import get_pipeline_logger

KST = "Asia/Seoul"
SYNC_DAG_ID = "nara_bid_notice_enrichment_sync"
# 증분 DAG 기본 params와 같아야 실패한 정기 실행이 맡았던 구간을 그대로 다시 고른다.
INCREMENTAL_WINDOW_MINUTES = 30
INCREMENTAL_OVERLAP_MINUTES = 0
# 일주일보다 오래된 구간은 사람이 판단해 복구하도록 자동 대상에서 뺀다.
DEFAULT_LOOKBACK_DAYS = 7
# 복구 실행은 공고 목록을 작은 페이지로 다시 받아 오래 걸리므로 시간당 요청 수를 묶는다.
DEFAULT_MAX_TRIGGERS_PER_RUN = 2
# BACKFILL로 실행해야 Backend 수집 run key가 실패한 INCREMENTAL run과 달라져 새로 수집된다.
RECOVERY_COLLECTION_MODE = "BACKFILL"
# 운영 수동 복구와 같은 페이지 크기다. 증분 실행의 페이지 크기(기본 999)와 다르면 원문 requestKey도 달라진다.
RECOVERY_BID_NOTICE_NUM_OF_ROWS = "100"
# 상세 단계(면허제한·참가지역·구매품목) 원문의 requestKey에는 수집 방식이 없고 구간만 들어간다.
# 실패한 실행이 상세까지 저장했다면 같은 구간의 재수집을 Backend가 다른 실행의 중복으로 보고 거절하므로,
# 시작을 1분 당겨 requestKey를 다르게 한다. 겹치는 1분의 공고는 다시 저장돼도 결과가 같다.
RECOVERY_WINDOW_START_SHIFT = timedelta(minutes=1)
RECOVERY_RUN_ID_PREFIX = "recover__"
# 운영자가 같은 구간을 손으로 복구할 때 쓰는 run_id다. 재시도는 window 시작을 1분 당긴 `_m1`을 붙인다.
MANUAL_GAP_RUN_ID_PREFIX = "gap_"
MANUAL_GAP_RETRY_SUFFIX = "_m1"
SCHEDULED_RUN_TYPE = "scheduled"
FAILED_STATE = "failed"
LOGGER = get_pipeline_logger(__name__)


@dataclass(frozen=True)
class RecoveryWindow:
    """실패한 정기 실행 하나를 다시 수집할 구간과, 원래 구간의 시작을 가리키는 run_id 표기."""

    window_start: str
    window_end: str
    stamp: str

    @classmethod
    def from_logical_date(cls, logical_date: datetime) -> "RecoveryWindow":
        """증분 DAG 방식(`build_incremental_window`)으로 원래 구간을 구한 뒤 수집 시작만 1분 당긴다.

        run_id에 쓰는 `stamp`는 당기기 전 원래 시작 시각이다.
        """
        query_window = build_incremental_window(
            logical_date=pendulum.instance(logical_date),
            window_minutes=INCREMENTAL_WINDOW_MINUTES,
            overlap_minutes=INCREMENTAL_OVERLAP_MINUTES,
        )
        start = pendulum.parse(query_window["windowStart"]).in_timezone(KST)
        return cls(
            window_start=(start - RECOVERY_WINDOW_START_SHIFT).isoformat(),
            window_end=query_window["windowEnd"],
            stamp=start.strftime("%Y%m%dT%H%M"),
        )

    @property
    def recovery_run_id(self) -> str:
        return f"{RECOVERY_RUN_ID_PREFIX}{self.stamp}"

    @property
    def claimed_run_ids(self) -> list[str]:
        """이 구간을 이미 맡은 실행(자동 복구 또는 수동 복구)의 run_id 후보."""
        manual = f"{MANUAL_GAP_RUN_ID_PREFIX}{self.stamp}"
        return [self.recovery_run_id, manual, f"{manual}{MANUAL_GAP_RETRY_SUFFIX}"]

    def trigger_kwargs(self) -> dict[str, object]:
        """증분 DAG 한 번을 이 구간만 BACKFILL로 수집하게 하는 run_id와 conf."""
        return {
            "trigger_run_id": self.recovery_run_id,
            "conf": {
                "window_start": self.window_start,
                "window_end": self.window_end,
                "collection_mode": RECOVERY_COLLECTION_MODE,
                "bid_notice_num_of_rows": RECOVERY_BID_NOTICE_NUM_OF_ROWS,
            },
        }


def find_recovery_targets(
    *,
    anchor: datetime,
    previous_failed_run: Callable[[datetime], Any],
    count_runs: Callable[[list[str]], int],
    lookback_days: int = DEFAULT_LOOKBACK_DAYS,
    limit: int = DEFAULT_MAX_TRIGGERS_PER_RUN,
) -> list[dict[str, object]]:
    """최근 실패한 정기 실행의 구간 중 아직 아무도 맡지 않은 것을 골라 재수집 요청 목록을 만든다.

    입력: `anchor`(이번 복구 실행 시각)부터 `lookback_days`일 전까지를 본다.
    `previous_failed_run(before)`는 `before`보다 앞선 가장 최근 실패 실행을 하나 돌려준다.
    `count_runs(run_ids)`는 증분 DAG에 그 run_id 중 존재하는 실행 수를 돌려준다.

    판단: 정기 실행(`scheduled`)만 대상으로 하고, 같은 구간의 `recover__`·`gap_` 실행이
    하나라도 있으면 이미 시도했거나 사람이 맡은 것으로 보고 건너뛴다. 그래서 한 구간은
    자동으로 한 번만 다시 시도되고, 그 시도도 실패하면 사람이 볼 때까지 그대로 남는다.

    결과: 오래된 구간부터 최대 `limit`개를 `TriggerDagRunOperator` 인자로 돌려준다.
    오래된 것부터 고르는 이유는 확인 기간 끝에 걸린 구간이 밀려서 빠지지 않게 하기 위해서다.
    """
    cutoff = anchor - timedelta(days=lookback_days)
    failed_windows: list[RecoveryWindow] = []
    cursor = anchor
    while (run := previous_failed_run(cursor)) is not None and run.logical_date >= cutoff:
        cursor = run.logical_date
        if run.run_type == SCHEDULED_RUN_TYPE:
            failed_windows.append(RecoveryWindow.from_logical_date(run.logical_date))

    targets: list[dict[str, object]] = []
    for window in reversed(failed_windows):
        if len(targets) >= limit:
            break
        if count_runs(window.claimed_run_ids) == 0:
            targets.append(window.trigger_kwargs())

    LOGGER.info(
        "Selected bid-notice window recovery targets "
        "failedWindowCount=%s selectedCount=%s runIds=%s lookbackDays=%s",
        len(failed_windows),
        len(targets),
        [target["trigger_run_id"] for target in targets],
        lookback_days,
    )
    return targets


def _previous_failed_sync_run(before: datetime) -> Any:
    """증분 DAG에서 `before`보다 앞선 가장 최근 실패 실행을 Airflow 실행 API로 읽는다.

    공개 메서드 `ti.get_previous_dagrun`은 자기 DAG만 조회하므로, 같은 요청 메시지
    (`GetPreviousDagRun`)에 증분 DAG의 dag_id를 넣어 task supervisor에 보낸다.
    메타 DB에 직접 접속하지 않는다. 수동 실행은 logical_date가 없어 결과에 나오지 않는다.
    """
    from airflow.sdk.execution_time import task_runner
    from airflow.sdk.execution_time.comms import GetPreviousDagRun

    response = task_runner.SUPERVISOR_COMMS.send(
        GetPreviousDagRun(dag_id=SYNC_DAG_ID, logical_date=before, state=FAILED_STATE)
    )
    return response.dag_run


def build_recovery_flow() -> None:
    """실패 구간을 고르는 task와, 고른 구간마다 증분 DAG를 한 번씩 실행시키는 task를 잇는다."""

    @task(task_id="select_failed_windows")
    def select_failed_windows() -> list[dict[str, object]]:
        """이번 실행 시각 기준으로 다시 수집할 실패 구간을 고른다. 조회만 하므로 재시도해도 안전하다."""
        context = get_current_context()
        task_instance = context["task_instance"]
        return find_recovery_targets(
            anchor=context["dag_run"].run_after,
            previous_failed_run=_previous_failed_sync_run,
            count_runs=lambda run_ids: task_instance.get_dr_count(dag_id=SYNC_DAG_ID, run_ids=run_ids),
        )

    # 구간마다 하나씩 실행을 만든다(동적 매핑). 같은 run_id가 이미 있으면 새로 만들지 않고 건너뛴다.
    # logical_date=None은 운영 수동 복구처럼 정기 실행 시각을 차지하지 않게 한다.
    TriggerDagRunOperator.partial(
        task_id="trigger_window_recovery",
        trigger_dag_id=SYNC_DAG_ID,
        logical_date=None,
        skip_when_already_exists=True,
        openlineage_inject_parent_info=False,
    ).expand_kwargs(select_failed_windows())
