from mate_pipelines.nara.base_amount_payloads import (
    BASE_AMOUNT_COLLECTION_OPERATION,
)
from mate_pipelines.pipeline_logging import PipelineLogContext
from mate_pipelines.runtime_config import get_required_env, join_url


def collection_run_operation_url(
    collection_run_id: int,
    suffix: str,
) -> str:
    return join_url(
        get_required_env("MATE_BACKEND_BASE_URL"),
        (
            f"/internal/v1/nara/collection-runs/{collection_run_id}"
            f"/operations/{BASE_AMOUNT_COLLECTION_OPERATION}/{suffix}"
        ),
    )


def backend_status_context(
    response_payload: dict[str, object],
) -> PipelineLogContext:
    status = response_payload.get(
        "status",
        response_payload.get("operationStatus", response_payload.get("runStatus")),
    )
    return PipelineLogContext(status=status if isinstance(status, str) else None)
