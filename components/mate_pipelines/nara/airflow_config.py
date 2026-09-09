"""Shared Airflow settings for tasks that call Nara OpenAPI."""

from datetime import timedelta


NARA_API_POOL = "nara_api"
NARA_HTTP_RETRIES = 2
NARA_HTTP_RETRY_DELAY = timedelta(minutes=1)
NARA_HTTP_MAX_RETRY_DELAY = timedelta(minutes=2)
NARA_HTTP_WEIGHT_RULE = "absolute"


def build_nara_http_task_kwargs(
    *,
    priority_weight: int = 1,
    execution_timeout: timedelta | None = None,
    retries: int = NARA_HTTP_RETRIES,
    max_retry_delay: timedelta = NARA_HTTP_MAX_RETRY_DELAY,
) -> dict[str, object]:
    """Return the common Airflow policy for a task that calls Nara OpenAPI."""

    task_kwargs: dict[str, object] = {
        "pool": NARA_API_POOL,
        "priority_weight": priority_weight,
        "weight_rule": NARA_HTTP_WEIGHT_RULE,
        "retries": retries,
        "retry_delay": NARA_HTTP_RETRY_DELAY,
        "retry_exponential_backoff": True,
        "max_retry_delay": max_retry_delay,
    }
    if execution_timeout is not None:
        task_kwargs["execution_timeout"] = execution_timeout
    return task_kwargs
