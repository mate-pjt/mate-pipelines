SOURCE = "NARA"


def build_request_key(
    operation: str,
    inqry_bgn_dt: str,
    inqry_end_dt: str,
    page_no: int,
    num_of_rows: int,
) -> str:
    return (
        f"{SOURCE}:{operation}:"
        f"from={inqry_bgn_dt}:"
        f"to={inqry_end_dt}:"
        f"page={page_no}:"
        f"rows={num_of_rows}"
    )
