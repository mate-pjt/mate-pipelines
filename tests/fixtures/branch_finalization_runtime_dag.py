"""외부 I/O 없이 실제 branch/task runner/XCom/observer/최종 판정 경계를 실행한다.

수집과 Backend 응답은 합성 task다. 실패 통지 HTTP 계약이나 LocalExecutor
프로세스 격리는 이 fixture의 검증 범위가 아니다. 분기 XCom/상태는 주입하지 않는다.
"""

from datetime import timedelta

import pendulum
from airflow.sdk import DAG, get_current_context, task
from mate_pipelines.bid_notice_enrichment.collection_run_flow import assert_operation_result
from mate_pipelines.bid_notice_enrichment.operation_finalization import (
    CollectionBranch,
    MappedTask,
    OperationTasks,
    observe_operation,
)

DAG_ID = "mat222_branch_finalization_runtime"
OBSERVER = "observe_bid_notice_list_operation"
DEFINITION = OperationTasks(
    "BID_NOTICE_LIST", ("choose", "plans", "pages", "skip", "complete"), "complete",
    mapped=(MappedTask("pages", "plans"),),
    branches=(CollectionBranch("choose", "plans", "skip", ("plans", "pages")),),
)


def _scenario():
    return get_current_context()["dag_run"].conf.get("scenario", "collect")


with DAG(DAG_ID, schedule=None, start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
         catchup=False, default_args={"retries": 0}) as runtime_dag:

    @task.branch(task_id="choose", retries=1, retry_delay=timedelta(seconds=0))
    def choose():
        scenario = _scenario()
        ti = get_current_context()["task_instance"]
        if scenario == "retry" and ti.try_number == 1:
            raise RuntimeError("synthetic first branch attempt failure")
        if scenario == "empty" or (scenario == "switch_after_clear" and ti.try_number > 1):
            return "skip"
        return "plans"

    @task(task_id="plans")
    def plans():
        return [0, 1]

    @task(task_id="pages")
    def pages(page):
        if _scenario() == "failed_page" and page == 1:
            raise RuntimeError("synthetic mapped page failure")
        return {"page": page, "accepted": True}

    @task(task_id="skip")
    def skip():
        return {"empty": True}

    @task(task_id="complete", trigger_rule="none_failed_min_one_success")
    def complete():
        # 실제 Backend 호출 대신 공개된 완료 응답 계약만 생성한다.
        return {"operationStatus": "RUNNING" if _scenario() == "pending_backend" else "COMPLETED"}

    @task(task_id=OBSERVER, trigger_rule="all_done")
    def observe():
        return observe_operation(get_current_context()["task_instance"], DEFINITION)

    @task(task_id="notification", trigger_rule="all_done")
    def notification():
        # HTTP 통지는 기존 MAT-203 client tests가 담당한다. 최종 판정은 실제 함수를 사용한다.
        return {"notificationStatus": "NOT_REQUIRED"}

    @task(task_id="assert_result", trigger_rule="all_done", do_xcom_push=False)
    def assertion():
        assert_operation_result("BID_NOTICE_LIST", "notification")

    chosen = choose()
    planned = plans()
    skipped = skip()
    mapped = pages.expand(page=planned)
    completed = complete()
    chosen >> [planned, skipped]
    [mapped, skipped] >> completed
    observed = observe()
    for required in DEFINITION.task_ids:
        runtime_dag.task_dict[required] >> observed
    observed >> notification() >> assertion()
