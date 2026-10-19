from copy import deepcopy

from airflow.config_templates.airflow_local_settings import DEFAULT_LOGGING_CONFIG


# Airflow가 공유하는 기본 객체를 변경하지 않고 이 프로세스 전용 사본만 수정한다.
LOGGING_CONFIG = deepcopy(DEFAULT_LOGGING_CONFIG)

loggers = LOGGING_CONFIG.get("loggers")
if not isinstance(loggers, dict):
    raise RuntimeError("Airflow default logging config does not contain loggers")

airflow_task_logger = loggers.get("airflow.task")
if not isinstance(airflow_task_logger, dict):
    raise RuntimeError("Airflow default logging config does not contain task logger")

# SDK task 프로세스에서는 Airflow가 root logger에 실제 저장 경로를 연결한다.
# 컨텍스트 없는 별도 파일 handler를 붙이지 않고 그 경로로 한 번만 전달한다.
mate_pipeline_logger = deepcopy(airflow_task_logger)
mate_pipeline_logger["handlers"] = []
mate_pipeline_logger["propagate"] = True
loggers["mate.pipeline"] = mate_pipeline_logger
