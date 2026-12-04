from airflow.sdk import PokeReturnValue, get_current_context, task, task_group
from airflow.sdk.exceptions import AirflowFailException

from mate_pipelines.base_amount.manual_runtime import (
    NARA_FAILURE_REPORTED,
    NOT_CLAIMED,
    SOURCE_ACCEPTED,
    assert_manual_final_outcome,
    claim_manual_request,
    collect_and_post_manual_source,
    complete_manual_operation,
    is_manual_ready,
    report_manual_nara_failure,
    resolve_manual_request_ids_runtime,
)
from mate_pipelines.nara.airflow_config import build_nara_http_task_kwargs

MANUAL_PRIORITY_WEIGHT = 100
READINESS_POKE_INTERVAL_SECONDS = 60
READINESS_TIMEOUT_SECONDS = 30 * 60


def build_manual_flow() -> None:
    @task(task_id="resolve_manual_request_ids")
    def resolve_manual_request_ids() -> list[int]:
        dag_run = get_current_context().get("dag_run")
        conf = getattr(dag_run, "conf", None)
        manual_request_id = (
            conf.get("manualRequestId")
            if isinstance(conf, dict)
            else None
        )
        return resolve_manual_request_ids_runtime(manual_request_id)

    @task_group(group_id="process_manual_request")
    def process_manual_request(request_id: int) -> None:
        @task(task_id="claim")
        def claim(request_id: int) -> dict[str, object]:
            return claim_manual_request(request_id)

        @task(
            task_id="collect_and_post_source",
            **build_nara_http_task_kwargs(priority_weight=MANUAL_PRIORITY_WEIGHT),
        )
        def collect_and_post_source(
            claim_context: dict[str, object],
        ) -> dict[str, object]:
            return collect_and_post_manual_source(claim_context)

        @task(task_id="report_nara_failure_if_needed")
        def report_nara_failure_if_needed(
            claim_context: dict[str, object],
            source_outcome: dict[str, object],
        ) -> dict[str, object]:
            return report_manual_nara_failure(claim_context, source_outcome)

        @task.sensor(
            task_id="wait_for_readiness",
            mode="reschedule",
            poke_interval=READINESS_POKE_INTERVAL_SECONDS,
            timeout=READINESS_TIMEOUT_SECONDS,
            soft_fail=False,
        )
        def wait_for_readiness(
            claim_context: dict[str, object],
            final_source_outcome: dict[str, object],
        ) -> PokeReturnValue:
            if final_source_outcome["status"] in {
                NOT_CLAIMED,
                NARA_FAILURE_REPORTED,
            }:
                return PokeReturnValue(is_done=True)
            if final_source_outcome["status"] != SOURCE_ACCEPTED:
                raise AirflowFailException(
                    "Manual source outcome is invalid before readiness"
                )

            return PokeReturnValue(is_done=is_manual_ready(claim_context))

        @task(task_id="complete_operation", do_xcom_push=False)
        def complete_operation(
            claim_context: dict[str, object],
            final_source_outcome: dict[str, object],
        ) -> None:
            if final_source_outcome["status"] in {
                NOT_CLAIMED,
                NARA_FAILURE_REPORTED,
            }:
                return

            complete_manual_operation(claim_context)

        @task(task_id="assert_final_outcome", retries=0, do_xcom_push=False)
        def assert_final_outcome(final_source_outcome: dict[str, object]) -> None:
            assert_manual_final_outcome(final_source_outcome)

        claim_context = claim(request_id)
        source_outcome = collect_and_post_source(claim_context)
        final_source_outcome = report_nara_failure_if_needed(
            claim_context,
            source_outcome,
        )
        readiness = wait_for_readiness(claim_context, final_source_outcome)
        completed = complete_operation(claim_context, final_source_outcome)
        readiness >> completed
        final_assertion = assert_final_outcome(final_source_outcome)
        completed >> final_assertion

    manual_request_ids = resolve_manual_request_ids()
    process_manual_request.expand(request_id=manual_request_ids)
