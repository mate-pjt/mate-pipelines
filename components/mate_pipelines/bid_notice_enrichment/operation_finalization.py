"""통합 수집의 실제 task 상태를 판정하며 Backend 종료 요청과는 분리한다."""

from dataclasses import dataclass
import re
from typing import Mapping


OPERATIONS = frozenset({
    "BID_NOTICE_LIST", "LICENSE_LIMIT", "PARTICIPATION_REGION", "PURCHASE_ITEM"
})
TERMINAL_STATES = frozenset({"success", "failed", "upstream_failed", "skipped", "removed"})


@dataclass(frozen=True)
class MappedTask:
    """페이지/대상 계획을 만든 task와 그 계획을 실행하는 mapped task의 관계다."""

    task_id: str
    producer_id: str


@dataclass(frozen=True)
class CollectionBranch:
    """선택 결과가 증명된 경우에만 반대쪽 수집 task의 skip을 허용한다."""

    chooser_id: str
    collect_id: str
    skip_id: str
    collection_task_ids: tuple[str, ...]


@dataclass(frozen=True)
class OperationTasks:
    """통합 DAG에 명시한 필수 task와 허용된 empty 경로만 판정에 제공한다."""

    operation: str
    task_ids: tuple[str, ...]
    complete_task_id: str
    mapped: tuple[MappedTask, ...] = ()
    branches: tuple[CollectionBranch, ...] = ()

    def __post_init__(self) -> None:
        """정의 오류로 필수 task가 판정에서 빠지지 않도록 선언 시 확인한다."""
        known = set(self.task_ids)
        if self.operation not in OPERATIONS or len(known) != len(self.task_ids):
            raise ValueError("Invalid collection operation task definition")
        if self.complete_task_id not in known:
            raise ValueError("Completion task is not required")
        mapped_ids = [item.task_id for item in self.mapped]
        if len(set(mapped_ids)) != len(mapped_ids):
            raise ValueError("Duplicate mapped task definition")
        for item in self.mapped:
            if {item.task_id, item.producer_id} - known:
                raise ValueError("Mapped task or producer is not required")
        for branch in self.branches:
            if {branch.chooser_id, branch.collect_id, branch.skip_id,
                    *branch.collection_task_ids} - known:
                raise ValueError("Branch task is not required")


def _outcome(operation: str, status: str, reason: str,
             task_ids: tuple[str, ...] = ()) -> dict[str, object]:
    """원문이나 예외 내용 없이 상태와 안전한 task 식별자만 반환한다."""
    return {"operation": operation, "status": status, "reason": reason,
            "taskIds": list(task_ids)}


def _normalize_states(definition: OperationTasks, states: object
                      ) -> dict[str, dict[int, str]] | None:
    """Airflow 3.2.1의 task_id 또는 task_id_index 키를 손실 없이 분리한다.

    Execution API는 음수 map index를 bare task ID로 반환한다. 알려진 mapped
    task의 정확한 접두어와 숫자 suffix만 허용하며 누락/모호한 응답은 거부한다.
    """
    if not isinstance(states, dict):
        return None
    known = set(definition.task_ids)
    mapped_ids = {item.task_id for item in definition.mapped}
    normalized: dict[str, dict[int, str]] = {task_id: {} for task_id in known}
    for key, state in states.items():
        if not isinstance(key, str) or not isinstance(state, str):
            return None
        if key in known:
            task_id, index = key, -1
        else:
            matches = [(task_id, re.fullmatch(re.escape(task_id) + r"_(0|[1-9][0-9]*)", key))
                       for task_id in mapped_ids]
            matches = [(task_id, match) for task_id, match in matches if match]
            if len(matches) != 1:
                return None
            task_id, match = matches[0]
            index = int(match.group(1))
        if index in normalized[task_id]:
            return None
        normalized[task_id][index] = state
    if any(not instances for instances in normalized.values()):
        return None
    return normalized


def classify_operation(
    definition: OperationTasks,
    run_task_states: object,
    xcom_values: Mapping[str, object],
    *,
    predecessor: Mapping[str, object] | None = None,
    predecessor_backend_status: str | None = None,
) -> dict[str, object]:
    """최종 상태와 계획 개수로 성공·직접 실패·선행 실패·미확인을 구별한다.

    실패 통지 여부는 이 결과를 받는 별도 task가 결정한다. 수집 재시도 중,
    상태 누락, 선택/계획 XCom 부재는 성공이나 Backend 실패로 추측하지 않는다.
    선행 실패 결과는 Backend의 후속 종료가 확인됐다는 의미를 갖지 않는다.
    """
    operation = definition.operation
    predecessor_transport_failure = False
    if operation != "BID_NOTICE_LIST":
        if not isinstance(predecessor, Mapping) or predecessor.get("operation") != "BID_NOTICE_LIST":
            return _outcome(operation, "UNCONFIRMED", "PREDECESSOR_UNCONFIRMED")
        if predecessor.get("status") in {"FAILED", "UPSTREAM_FAILED"}:
            if predecessor_backend_status in {"COMPLETED", "PARTIALLY_FAILED"}:
                predecessor_transport_failure = True
            else:
                return _outcome(operation, "UPSTREAM_FAILED", "PREDECESSOR_COLLECTION_FAILED")
        elif predecessor.get("status") != "SUCCESS":
            return _outcome(operation, "UNCONFIRMED", "PREDECESSOR_UNCONFIRMED")

    normalized = _normalize_states(definition, run_task_states)
    if normalized is None:
        return _outcome(operation, "UNCONFIRMED", "TASK_STATES_INCOMPLETE")
    if any(state not in TERMINAL_STATES for instances in normalized.values()
           for state in instances.values()):
        return _outcome(operation, "UNCONFIRMED", "TASKS_NOT_TERMINAL")
    # 성공한 계획의 전체 index가 관찰되어야 일부 실패도 최종 실패로 확정한다.
    for item in definition.mapped:
        if normalized[item.producer_id] != {-1: "success"}:
            continue
        plans = xcom_values.get(item.producer_id)
        if not isinstance(plans, list):
            return _outcome(operation, "UNCONFIRMED", "MAPPING_PLAN_MISSING")
        expected = set(range(len(plans))) if plans else {-1}
        if set(normalized[item.task_id]) != expected:
            return _outcome(operation, "UNCONFIRMED", "MAPPING_CARDINALITY_MISMATCH")
    failed = tuple(sorted(task_id for task_id, instances in normalized.items()
                          if "failed" in instances.values()))
    if failed:
        return _outcome(operation, "FAILED", "REQUIRED_TASK_FAILED", failed)
    if predecessor_transport_failure and any("upstream_failed" in instances.values()
                                             for instances in normalized.values()):
        # 공고 완료 응답만 유실되면 Backend는 자식을 종료하지 않는다. 실제 미실행이
        # 확인된 자식은 선행 완료 증거를 바탕으로 각각 자신의 실패를 통지해야 한다.
        return _outcome(operation, "FAILED", "PREDECESSOR_TRANSPORT_PREVENTED_COLLECTION")
    if any(state in {"upstream_failed", "removed"} for instances in normalized.values()
           for state in instances.values()):
        return _outcome(operation, "UNCONFIRMED", "UNEXPLAINED_TERMINAL_STATE")

    allowed_skips: set[str] = set()
    for branch in definition.branches:
        selected = xcom_values.get(branch.chooser_id)
        if normalized[branch.chooser_id] != {-1: "success"}:
            return _outcome(operation, "UNCONFIRMED", "BRANCH_UNCONFIRMED")
        if selected == branch.skip_id:
            if normalized[branch.skip_id] != {-1: "success"}:
                return _outcome(operation, "UNCONFIRMED", "EMPTY_BRANCH_UNCONFIRMED")
            allowed_skips.update(branch.collection_task_ids)
        elif selected == branch.collect_id:
            allowed_skips.add(branch.skip_id)
        else:
            return _outcome(operation, "UNCONFIRMED", "BRANCH_SELECTION_MISSING")

    mapped_ids = {item.task_id for item in definition.mapped}
    for item in definition.mapped:
        instances = normalized[item.task_id]
        if item.task_id in allowed_skips:
            if instances != {-1: "skipped"}:
                return _outcome(operation, "UNCONFIRMED", "INACTIVE_MAPPING_INCONSISTENT")
            continue
        plans = xcom_values.get(item.producer_id)
        if normalized[item.producer_id] != {-1: "success"} or not isinstance(plans, list):
            return _outcome(operation, "UNCONFIRMED", "MAPPING_PLAN_MISSING")
        expected_state = "success" if plans else "skipped"
        if any(state != expected_state for state in instances.values()):
            return _outcome(operation, "UNCONFIRMED", "MAPPING_STATE_INCONSISTENT")

    for task_id, instances in normalized.items():
        if task_id in mapped_ids:
            continue
        expected_state = "skipped" if task_id in allowed_skips else "success"
        if instances != {-1: expected_state}:
            return _outcome(operation, "UNCONFIRMED", "REQUIRED_TASK_NOT_SUCCESSFUL", (task_id,))
    complete_result = xcom_values.get(definition.complete_task_id)
    if not isinstance(complete_result, dict):
        return _outcome(operation, "UNCONFIRMED", "COMPLETION_RESULT_MISSING")
    if complete_result.get("operationStatus") == "FAILED":
        return _outcome(operation, "FAILED", "BACKEND_OPERATION_FAILED")
    if complete_result.get("operationStatus") not in {"COMPLETED", "PARTIALLY_FAILED"}:
        return _outcome(operation, "UNCONFIRMED", "COMPLETION_STATUS_UNEXPECTED")
    return _outcome(operation, "SUCCESS", "REQUIRED_TASKS_SUCCEEDED")


def observe_operation(task_instance: object, definition: OperationTasks,
                      *, predecessor: Mapping[str, object] | None = None,
                      predecessor_backend_status: str | None = None,
                      ) -> dict[str, object]:
    """같은 DagRun의 SDK 상태/필요 XCom만 읽고 조회 장애를 미확인으로 남긴다."""
    try:
        states_by_run = task_instance.get_task_states(
            dag_id=task_instance.dag_id, task_ids=list(definition.task_ids),
            run_ids=[task_instance.run_id],
        )
        states = states_by_run.get(task_instance.run_id) if isinstance(states_by_run, dict) else None
        xcom_ids = {item.producer_id for item in definition.mapped}
        xcom_ids.update(branch.chooser_id for branch in definition.branches)
        xcom_ids.add(definition.complete_task_id)
        xcom_values = {task_id: task_instance.xcom_pull(task_ids=task_id)
                       for task_id in sorted(xcom_ids)}
    except Exception:
        # SDK/백엔드 예외 문자열에 환경값이 포함될 수 있으므로 출력하지 않는다.
        return _outcome(definition.operation, "UNCONFIRMED", "STATE_OBSERVATION_FAILED")
    return classify_operation(definition, states, xcom_values, predecessor=predecessor,
                              predecessor_backend_status=predecessor_backend_status)
