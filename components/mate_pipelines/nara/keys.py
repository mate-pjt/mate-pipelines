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
