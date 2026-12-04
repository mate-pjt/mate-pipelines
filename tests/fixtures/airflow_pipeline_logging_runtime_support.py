"""실제 LocalExecutor/SDK를 보존하고 합성 HTTP 및 격리 Execution API를 제공한다.

모듈 import는 실행 부작용이 없다. runner는 __main__에서만 시작한다.
Execution API는 Airflow의 실제 routes/DB를 쓰되 InProcessExecutionAPI의
인증·접근 검사 override를 사용한다. 운영 인증과 Backend E2E 검사가 아니다.
"""

import json
import os
import time
from pathlib import Path

PRIVATE_MARKERS = ("mat275-private-raw", "mat275-private-free-text",
                   "mat275-private-auth", "mat275-private-exception")
FINAL_FIELDS = ("finalUnresolvedItemCount", "finalDeferredRelationItemCount",
                "resolvedNameCount", "addedRelationCount", "updatedRelationCount",
                "deactivatedRelationCount")


def _task_evidence(kind, value):
    """API로부터 받은 task identity별 안전한 fixture 관찰값만 남긴다."""
    from airflow.sdk import get_current_context

    ti = get_current_context()["ti"]
    path = Path(os.environ["MAT275_RUNTIME_EVIDENCE"]) / "calls" / ti.run_id / ti.task_id
    path.mkdir(parents=True, exist_ok=True)
    with (path / f"{ti.try_number}.jsonl").open("a") as stream:
        stream.write(json.dumps({"kind": kind, **value}) + "\n")


def _identity():
    """실제 task child의 process와 logging 설정을 보조 증거로 남긴다."""
    import logging
    import multiprocessing

    from airflow.configuration import conf
    from airflow.sdk import get_current_context

    ti = get_current_context()["ti"]
    _task_evidence("process", {
        "pid": os.getpid(), "ppid": os.getppid(), "time": time.monotonic(),
        "start_method": multiprocessing.get_start_method(),
        "dag_id": ti.dag_id, "run_id": ti.run_id, "task_id": ti.task_id,
        "attempt": ti.try_number,
        "config": conf.get("logging", "logging_config_class"),
        "mate_handlers": [type(h).__name__ for h in logging.getLogger("mate.pipeline").handlers],
        "mate_propagate": logging.getLogger("mate.pipeline").propagate,
    })


def complete_scenario(scenario, sync_run_id):
    """requests.post만 교체하고 production client/완료/공통 오류 처리를 실행한다."""
    from unittest.mock import patch

    import requests
    from airflow.sdk import get_current_context
    from mate_pipelines.industry_master.sync_runtime import complete_industry_sync_run

    _identity()
    context = get_current_context()
    ti = context["ti"]
    sync_run_id += context["dag_run"].conf.get("sync_id_offset", 0)
    producer = f"synthetic:{ti.run_id}:{sync_run_id}"
    partial = scenario in {"partial", "lost", "malformed"}
    data = {
        "syncRunId": sync_run_id, "producerRunKey": producer, "runRevision": 7,
        "runStatus": "PARTIALLY_APPLIED" if partial else "APPLIED",
        "relationPublicationStatus": "PARTIALLY_COMMITTED" if partial else "COMMITTED",
        "totalCount": 20, "expectedPageCount": 1, "sourcePayloadCount": 1,
        "missingPageCount": 0, "pendingPayloadCount": 0, "processedPayloadCount": 1,
        "partiallyProcessedPayloadCount": 0, "failedPayloadCount": 0,
        **dict.fromkeys(FINAL_FIELDS, 0), "acceptedRelationPairCount": 2,
        "payloadJson": {"raw": PRIVATE_MARKERS[0]}, "message": PRIVATE_MARKERS[1],
        "authorization": PRIVATE_MARKERS[2],
    }
    if partial:
        data["finalDeferredRelationItemCount"] = 18
    if scenario == "malformed":
        data["deactivatedRelationCount"] = 1
    if scenario == "pending":
        data.update(runStatus="INCOMPLETE", relationPublicationStatus="WAITING_FOR_RUN",
                    pendingPayloadCount=1, processedPayloadCount=0, acceptedRelationPairCount=None)
        data.update(dict.fromkeys(FINAL_FIELDS))
    if scenario == "blocked":
        data.update(runStatus="BLOCKED", relationPublicationStatus="BLOCKED",
                    acceptedRelationPairCount=0, finalDeferredRelationItemCount=20)
        data.update(dict.fromkeys(("addedRelationCount", "updatedRelationCount", "deactivatedRelationCount")))

    def post(url, **kwargs):
        expected = f"http://backend.test/internal/v1/nara/industry-master/sync-runs/{sync_run_id}/completion"
        if url != expected or kwargs["json"] != {"expectedRunRevision": 7}:
            raise AssertionError("Unexpected synthetic completion request")
        if kwargs["timeout"] != 10:
            raise AssertionError("Production HTTP timeout changed")
        _task_evidence("request", {"body": kwargs["json"], "sync_run_id": sync_run_id})
        if scenario == "lost" and ti.try_number == 1:
            # 응답 유실 뒤 재전달을 합성한다. Backend commit을 증명하지는 않는다.
            raise requests.Timeout(PRIVATE_MARKERS[3])
        response = requests.Response()
        response.status_code = 401 if scenario == "permanent" else 429 if scenario == "exhausted" else 200
        response._content = json.dumps({"isSuccess": True, "data": data}).encode()
        response._content_consumed = True
        return response

    with patch.object(requests, "post", side_effect=post):
        result = complete_industry_sync_run(
            {"syncRunId": sync_run_id, "producerRunKey": producer},
            {"syncRunId": sync_run_id, "totalCount": 20, "expectedPageCount": 1},
            {"syncRunId": sync_run_id, "expectedRunRevision": 7},
        )
    _task_evidence("returned", {"pending": result is None, "time": time.monotonic()})
    return result


def emit_safe_fields():
    """실제 event 함수를 호출해 저장 단계의 escape·0·False·extra 제외를 검사한다."""
    import logging

    from airflow.sdk import get_current_context
    from mate_pipelines.pipeline_logging import (
        PipelineEventCode,
        PipelineLogContext,
        get_pipeline_logger,
        log_pipeline_event,
    )

    _identity()
    ti = get_current_context()["ti"]
    logger = get_pipeline_logger("stored_safe_fields")
    # LoggerAdapter의 임의 extra는 허용 업무 필드 직렬화와 별개다.
    adapter = logging.LoggerAdapter(logger, {"payloadJson": PRIVATE_MARKERS[0],
        "authorization": PRIVATE_MARKERS[2], "freeText": PRIVATE_MARKERS[1]}, merge_extra=True)
    key = f"safe:{ti.run_id}:{ti.task_id}"
    log_pipeline_event(adapter, PipelineEventCode.SOURCE_PAGE_COLLECTED,
        "safe\r\nFORGED_EVENT", context=PipelineLogContext(
            request_key=key, status="safe\r\nFORGED_STATUS", item_count=0,
            retryable=False, will_retry=False, attempt=0, max_attempts=0))
    return {"requestKey": key}


def run_oracle(output):
    """실제 LocalExecutor와 localhost Execution API로 fixture DAG를 실행한다."""
    import multiprocessing
    import socket
    import sys
    import threading
    from concurrent.futures import ThreadPoolExecutor
    from unittest.mock import patch

    import airflow
    import uvicorn
    from airflow import settings
    from airflow.api_fastapi.execution_api.app import InProcessExecutionAPI
    from airflow.dag_processing.dagbag import DagBag
    from airflow.executors.base_executor import ExecutorLoader
    from airflow.executors.local_executor import LocalExecutor
    from airflow.models.taskinstance import TaskInstance
    from airflow.models.xcom import XComModel
    from sqlalchemy import select

    assert airflow.__version__ == "3.2.1", airflow.__version__
    assert sys.version_info[:2] == (3, 13), sys.version
    assert multiprocessing.get_start_method() == "spawn"
    assert not LocalExecutor.is_mp_using_fork
    root = Path(output)
    root.mkdir(parents=True, exist_ok=True)
    os.environ["MAT275_RUNTIME_EVIDENCE"] = str(root)
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    os.environ["AIRFLOW__CORE__EXECUTION_API_SERVER_URL"] = f"http://127.0.0.1:{sock.getsockname()[1]}/"
    api = InProcessExecutionAPI()
    server = uvicorn.Server(uvicorn.Config(api.app, log_config=None, access_log=False))
    thread = threading.Thread(target=server.run, kwargs={"sockets": [sock]}, daemon=True)
    thread.start()
    executors = []
    local = threading.local()
    original_selector = ExecutorLoader.get_default_executor
    results = []

    def select_executor():
        # DAG.test는 호출마다 새 객체를 만든다. 선택 경계에서 실제 객체를 보관하고
        # worker/queue/supervise/task_runner 구현은 전혀 교체하지 않는다.
        executor = original_selector()
        assert type(executor) is LocalExecutor
        local.executor = executor
        executors.append(executor)
        return executor

    def run_one(scenario, sync_id_offset=0):
        started = time.monotonic()
        run = bag.dags[f"mat275_logging_{scenario}"].test(
            use_executor=True, run_conf={"sync_id_offset": sync_id_offset})
        executor = local.executor
        # dag.test가 executor.end에서 workers를 join한 뒤에만 파일을 읽는다.
        worker_pids = list(executor.workers)
        with settings.Session() as session:
            tis = session.scalars(select(TaskInstance).where(
                TaskInstance.dag_id == run.dag_id, TaskInstance.run_id == run.run_id)).all()
            states = {ti.task_id: {"state": ti.state, "try_number": ti.try_number} for ti in tis}
            intervals = {ti.task_id: [ti.start_date.timestamp(), ti.end_date.timestamp()]
                         for ti in tis if ti.start_date and ti.end_date}
            xcoms = {row.task_id: json.loads(row.value) if isinstance(row.value, str) else row.value
                for row in session.scalars(select(XComModel).where(
                    XComModel.dag_id == run.dag_id, XComModel.run_id == run.run_id,
                    XComModel.key == "return_value"))}
        log_root = Path(os.environ["AIRFLOW_HOME"]) / "logs" / f"dag_id={run.dag_id}" / f"run_id={run.run_id}"
        files = {str(path.relative_to(log_root)): path.read_text() for path in log_root.rglob("*.log")}
        result = {"scenario": scenario, "dag_id": run.dag_id, "run_id": run.run_id,
            "sync_id_offset": sync_id_offset,
            "state": str(run.state), "tasks": states, "xcoms": xcoms, "files": files,
            "worker_pids": worker_pids, "intervals": intervals,
            "seconds": round(time.monotonic() - started, 2)}
        print("MAT275_RUN " + json.dumps({key: value for key, value in result.items()
            if key not in {"files", "xcoms"}}), flush=True)
        return result

    def save(result):
        results.append(result)
        (root / "results.json").write_text(json.dumps(results, indent=2))

    try:
        deadline = time.monotonic() + 30
        while not server.started:
            if not thread.is_alive() or time.monotonic() > deadline:
                raise RuntimeError("Synthetic execution API did not start")
            time.sleep(0.05)
        dag_path = Path(os.environ["AIRFLOW__CORE__DAGS_FOLDER"]) / "airflow_pipeline_logging_runtime_dag.py"
        bag = DagBag(dag_folder=str(dag_path), include_examples=False)
        assert not bag.import_errors, bag.import_errors
        assert len(bag.dags) == 7, sorted(bag.dags)
        scenarios = os.environ.get(
            "MAT275_RUNTIME_SCENARIOS", "success,pending,blocked,permanent,lost,exhausted,malformed"
        ).split(",")
        with patch.object(ExecutorLoader, "get_default_executor", side_effect=select_executor):
            # 첫 run이 bundle/version을 등록한다. 이어 같은 DAG의 두 run을 겹쳐 실행한다.
            save(run_one(scenarios[0]))
            if len(scenarios) > 1:
                with ThreadPoolExecutor(max_workers=2) as pool:
                    futures = [pool.submit(run_one, "success", offset) for offset in (100, 200)]
                    for future in futures:
                        save(future.result())
            for scenario in scenarios[1:]:
                save(run_one(scenario))
    finally:
        # 테스트가 만든 정확한 worker만 종료한다. 정상 경로는 dag.test가 이미 회수한다.
        for executor in executors:
            for proc in getattr(executor, "workers", {}).values():
                try:
                    if proc.is_alive():
                        proc.terminate()
                        proc.join(timeout=5)
                    if proc.is_alive():
                        proc.kill()
                        proc.join(timeout=5)
                except ValueError:  # 정상 종료 뒤 close된 Process
                    pass
        server.should_exit = True
        thread.join(timeout=10)
        sock.close()
        if thread.is_alive():
            raise RuntimeError("Synthetic execution API did not stop")


if __name__ == "__main__":
    import sys

    run_oracle(sys.argv[1])
