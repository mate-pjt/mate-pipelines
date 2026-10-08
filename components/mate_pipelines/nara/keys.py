import hashlib
import json

SOURCE = "NARA"


def build_request_key(
    operation: str,
    inqry_div: str,
    inqry_bgn_dt: str,
    inqry_end_dt: str,
    page_no: int,
    num_of_rows: int,
) -> str:
    return (
        f"{SOURCE}:{operation}:"
        f"div={inqry_div}:"
        f"from={inqry_bgn_dt}:"
        f"to={inqry_end_dt}:"
        f"page={page_no}:"
        f"rows={num_of_rows}"
    )


def build_industry_master_request_key(
    operation: str,
    snapshot_date: str,
    page_no: int,
    num_of_rows: int,
) -> str:
    compact_snapshot_date = snapshot_date.replace("-", "")
    return (
        f"{SOURCE}:{operation}:"
        f"snapshot={compact_snapshot_date}:"
        f"page={page_no}:"
        f"rows={num_of_rows}"
    )


def build_license_limit_request_key(
    operation: str,
    bid_ntce_no: str,
    bid_ntce_ord: str,
    page_no: int,
    num_of_rows: int,
) -> str:
    return (
        f"{SOURCE}:{operation}:"
        f"bidNtceNo={bid_ntce_no}:"
        f"bidNtceOrd={bid_ntce_ord}:"
        f"page={page_no}:"
        f"rows={num_of_rows}"
    )


def build_license_limit_window_request_key(
    operation: str,
    inqry_bgn_dt: str,
    inqry_end_dt: str,
    page_no: int,
    num_of_rows: int,
) -> str:
    return (
        f"{SOURCE}:{operation}:"
        "scope=WINDOW:"
        f"from={inqry_bgn_dt}:"
        f"to={inqry_end_dt}:"
        f"page={page_no}:"
        f"rows={num_of_rows}"
    )


def build_industry_producer_run_key(dag_id: str, run_id: str) -> str:
    """실제 DAG 실행 식별자만 해시하여 같은 실행의 재시도 키를 고정한다."""
    if any(not isinstance(value, str) or not value.strip() for value in (dag_id, run_id)):
        raise ValueError("Industry sync requires actual DAG and run identity")
    identity = json.dumps([dag_id, run_id], ensure_ascii=False, separators=(",", ":"))
    return "airflow:industry-master:v1:" + hashlib.sha256(identity.encode("utf-8")).hexdigest()


def build_industry_sync_page_key(sync_run_id: int, page_no: int) -> str:
    """회차와 페이지에 원문 하나만 귀속되도록 날짜와 무관한 키를 만든다."""
    if any(type(value) is not int or value < 1 for value in (sync_run_id, page_no)):
        raise ValueError("Industry sync page identity must contain positive integers")
    key = f"NARA:getIndstrytyBaseLawrgltInfoList:syncRunId={sync_run_id}:page={page_no}"
    if len(key) > 200:
        raise ValueError("Industry sync page key exceeds limit")
    return key
