"""로컬 Airflow process의 제한된 startup policy를 적용한다."""

import multiprocessing as _multiprocessing
import os as _os


__all__: tuple[str, ...] = ()

_START_METHOD_ENV = "MATE_AIRFLOW_LOCAL_EXECUTOR_START_METHOD"
_SPAWN = "spawn"


def _configure_local_executor_start_method() -> None:
    """명시적으로 opt-in한 scheduler와 그 child만 spawn worker를 사용하게 한다."""
    requested = _os.environ.get(_START_METHOD_ENV)
    if requested is None:
        return
    if requested != _SPAWN:
        raise RuntimeError(
            f"{_START_METHOD_ENV} must be {_SPAWN!r}, got {requested!r}"
        )

    current = _multiprocessing.get_start_method(allow_none=True)
    if current is None:
        _multiprocessing.set_start_method(_SPAWN)
        return
    if current != _SPAWN:
        raise RuntimeError(
            f"multiprocessing start method is already {current!r}; "
            f"cannot apply {_START_METHOD_ENV}={_SPAWN}"
        )


_configure_local_executor_start_method()
