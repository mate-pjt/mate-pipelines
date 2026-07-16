from copy import deepcopy

from airflow.config_templates.airflow_local_settings import DEFAULT_LOGGING_CONFIG


# Airflow가 공유하는 기본 객체를 변경하지 않고 이 프로세스 전용 사본만 수정한다.
LOGGING_CONFIG = deepcopy(DEFAULT_LOGGING_CONFIG)

formatters = LOGGING_CONFIG.get("formatters")
if not isinstance(formatters, dict):
    raise RuntimeError("Airflow default logging config does not contain formatters")

airflow_formatter = formatters.get("airflow")
if not isinstance(airflow_formatter, dict):
    raise RuntimeError("Airflow default logging config does not contain airflow formatter")

handlers = LOGGING_CONFIG.get("handlers")
if not isinstance(handlers, dict):
    raise RuntimeError("Airflow default logging config does not contain handlers")

loggers = LOGGING_CONFIG.get("loggers")
if not isinstance(loggers, dict):
    raise RuntimeError("Airflow default logging config does not contain loggers")

task_handler = handlers.get("task")
if not isinstance(task_handler, dict):
    raise RuntimeError("Airflow default logging config does not contain task handler")

airflow_task_logger = loggers.get("airflow.task")
if not isinstance(airflow_task_logger, dict):
    raise RuntimeError("Airflow default logging config does not contain task logger")

# Airflow 3.2는 초기화 중 handler의 formatter 키를 제거한다. 전용 task handler가
# 기존 formatter 옵션을 받아 내부 FileTaskHandler에 Mate formatter를 직접 장착한다.
task_handler.pop("formatter", None)
task_handler["class"] = "mate_pipelines.pipeline_logging.MateFileTaskHandler"
task_handler["mate_formatter_config"] = deepcopy(airflow_formatter)

# Airflow가 task handler에 실행 컨텍스트를 설정하면 같은 handler를 공유하는
# Mate logger도 해당 task log 파일과 formatter를 사용한다.
mate_pipeline_logger = deepcopy(airflow_task_logger)
mate_pipeline_logger["propagate"] = False
loggers["mate.pipeline"] = mate_pipeline_logger
