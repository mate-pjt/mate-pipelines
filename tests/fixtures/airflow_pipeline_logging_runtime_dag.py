"""저장 로그 검증용 DAG: 업무 함수는 실제 코드, Backend transport만 합성한다."""

from datetime import timedelta

import pendulum
from airflow.sdk import DAG, PokeReturnValue, task


@task.sensor(mode="reschedule", poke_interval=1, timeout=2, retries=1,
             retry_delay=timedelta(seconds=0), execution_timeout=timedelta(seconds=90))
def completion(scenario, sync_run_id):
    from tests.fixtures.airflow_pipeline_logging_runtime_support import complete_scenario

    result = complete_scenario(scenario, sync_run_id)
    return PokeReturnValue(is_done=result is not None, xcom_value=result)


@task(execution_timeout=timedelta(seconds=90))
def safe_fields():
    from tests.fixtures.airflow_pipeline_logging_runtime_support import emit_safe_fields

    return emit_safe_fields()


with DAG("mat275_logging_success", schedule=None,
         start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False) as success:
    completion.override(task_id="partial")("partial", 12)
    completion.override(task_id="full")("full", 13)
    safe_fields()

for scenario, run_id in (("pending", 21), ("blocked", 22), ("permanent", 23),
                         ("lost", 24), ("exhausted", 25), ("malformed", 26)):
    with DAG(f"mat275_logging_{scenario}", schedule=None,
             start_date=pendulum.datetime(2026, 1, 1, tz="UTC"), catchup=False) as generated:
        completion.override(task_id="complete")(scenario, run_id)
