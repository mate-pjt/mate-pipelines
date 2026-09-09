"""나라장터 낙찰정보서비스의 공식 operation과 Mate source 계약."""

from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Final
from urllib.parse import urlsplit

from mate_pipelines.nara.bid_notice_sources import BidNoticeBusinessType
from mate_pipelines.runtime_config import get_env, get_env_int


DEFAULT_BID_RESULT_SERVICE_BASE_URL: Final = (
    "https://apis.data.go.kr/1230000/as/ScsbidInfoService"
)
DEFAULT_BID_RESULT_NUM_OF_ROWS: Final = 999
DEFAULT_BID_RESULT_HTTP_TIMEOUT_SECONDS: Final = 10
MAX_BID_RESULT_NUM_OF_ROWS: Final = 999


class BidResultSourcePurpose(StrEnum):
    OPENING_SUMMARY = "OPENING_SUMMARY"
    PARTICIPANT = "PARTICIPANT"
    FINAL_AWARD = "FINAL_AWARD"
    FAILING = "FAILING"
    REBID = "REBID"
    RESERVE_PRICE = "RESERVE_PRICE"


class BidResultRequestKind(StrEnum):
    WINDOW = "WINDOW"
    BID_NOTICE = "BID_NOTICE"
    RESULT_EXECUTION = "RESULT_EXECUTION"


@dataclass(frozen=True, slots=True)
class BidResultSourceConfig:
    purpose: BidResultSourcePurpose
    business_type: BidNoticeBusinessType | None
    operation_path: str
    source_operation: str
    request_kinds: frozenset[BidResultRequestKind]


@dataclass(frozen=True, slots=True)
class BidResultClientSettings:
    service_base_url: str
    num_of_rows: int
    timeout_seconds: int


def _business_source(
    purpose: BidResultSourcePurpose,
    business_type: BidNoticeBusinessType,
    operation_path: str,
    source_operation: str,
    *request_kinds: BidResultRequestKind,
) -> BidResultSourceConfig:
    return BidResultSourceConfig(
        purpose=purpose,
        business_type=business_type,
        operation_path=operation_path,
        source_operation=source_operation,
        request_kinds=frozenset(request_kinds),
    )


def _common_source(
    purpose: BidResultSourcePurpose,
    operation_path: str,
    source_operation: str,
) -> BidResultSourceConfig:
    return BidResultSourceConfig(
        purpose=purpose,
        business_type=None,
        operation_path=operation_path,
        source_operation=source_operation,
        request_kinds=frozenset({BidResultRequestKind.RESULT_EXECUTION}),
    )


BID_RESULT_SOURCE_CONFIGS: Final = (
    _business_source(
        BidResultSourcePurpose.OPENING_SUMMARY,
        BidNoticeBusinessType.GOODS,
        "getOpengResultListInfoThng",
        "GET_OPENG_RESULT_LIST_INFO_THNG",
        BidResultRequestKind.WINDOW,
        BidResultRequestKind.BID_NOTICE,
    ),
    _business_source(
        BidResultSourcePurpose.OPENING_SUMMARY,
        BidNoticeBusinessType.CONSTRUCTION,
        "getOpengResultListInfoCnstwk",
        "GET_OPENG_RESULT_LIST_INFO_CNSTWK",
        BidResultRequestKind.WINDOW,
        BidResultRequestKind.BID_NOTICE,
    ),
    _business_source(
        BidResultSourcePurpose.OPENING_SUMMARY,
        BidNoticeBusinessType.SERVICE,
        "getOpengResultListInfoServc",
        "GET_OPENG_RESULT_LIST_INFO_SERVC",
        BidResultRequestKind.WINDOW,
        BidResultRequestKind.BID_NOTICE,
    ),
    _common_source(
        BidResultSourcePurpose.PARTICIPANT,
        "getOpengResultListInfoOpengCompt",
        "GET_OPENG_RESULT_LIST_INFO_OPENG_COMPT",
    ),
    _business_source(
        BidResultSourcePurpose.FINAL_AWARD,
        BidNoticeBusinessType.GOODS,
        "getScsbidListSttusThng",
        "GET_SCSBID_LIST_STTUS_THNG",
        BidResultRequestKind.BID_NOTICE,
    ),
    _business_source(
        BidResultSourcePurpose.FINAL_AWARD,
        BidNoticeBusinessType.CONSTRUCTION,
        "getScsbidListSttusCnstwk",
        "GET_SCSBID_LIST_STTUS_CNSTWK",
        BidResultRequestKind.BID_NOTICE,
    ),
    _business_source(
        BidResultSourcePurpose.FINAL_AWARD,
        BidNoticeBusinessType.SERVICE,
        "getScsbidListSttusServc",
        "GET_SCSBID_LIST_STTUS_SERVC",
        BidResultRequestKind.BID_NOTICE,
    ),
    _common_source(
        BidResultSourcePurpose.FAILING,
        "getOpengResultListInfoFailing",
        "GET_OPENG_RESULT_LIST_INFO_FAILING",
    ),
    _common_source(
        BidResultSourcePurpose.REBID,
        "getOpengResultListInfoRebid",
        "GET_OPENG_RESULT_LIST_INFO_REBID",
    ),
    _business_source(
        BidResultSourcePurpose.RESERVE_PRICE,
        BidNoticeBusinessType.GOODS,
        "getOpengResultListInfoThngPreparPcDetail",
        "GET_OPENG_RESULT_LIST_INFO_THNG_PREPAR_PC_DETAIL",
        BidResultRequestKind.BID_NOTICE,
    ),
    _business_source(
        BidResultSourcePurpose.RESERVE_PRICE,
        BidNoticeBusinessType.CONSTRUCTION,
        "getOpengResultListInfoCnstwkPreparPcDetail",
        "GET_OPENG_RESULT_LIST_INFO_CNSTWK_PREPAR_PC_DETAIL",
        BidResultRequestKind.BID_NOTICE,
    ),
    _business_source(
        BidResultSourcePurpose.RESERVE_PRICE,
        BidNoticeBusinessType.SERVICE,
        "getOpengResultListInfoServcPreparPcDetail",
        "GET_OPENG_RESULT_LIST_INFO_SERVC_PREPAR_PC_DETAIL",
        BidResultRequestKind.BID_NOTICE,
    ),
)


def _validate_source_configs(
    configs: tuple[BidResultSourceConfig, ...],
) -> None:
    if len(configs) != 12:
        raise RuntimeError("BID_RESULT_SOURCE_CONFIGS must contain 12 operations")

    operation_paths = [config.operation_path for config in configs]
    if len(set(operation_paths)) != len(operation_paths):
        raise RuntimeError("Bid result operation_path values must be unique")

    source_operations = [config.source_operation for config in configs]
    if len(set(source_operations)) != len(source_operations):
        raise RuntimeError("Bid result source_operation values must be unique")

    if any(not config.request_kinds for config in configs):
        raise RuntimeError("Every bid result source must support a request kind")

    business_keys = [
        (config.purpose, config.business_type)
        for config in configs
        if config.business_type is not None
    ]
    if len(set(business_keys)) != len(business_keys):
        raise RuntimeError("Bid result business source keys must be unique")

    common_purposes = [
        config.purpose for config in configs if config.business_type is None
    ]
    if len(set(common_purposes)) != len(common_purposes):
        raise RuntimeError("Bid result common source purposes must be unique")


_validate_source_configs(BID_RESULT_SOURCE_CONFIGS)

_BUSINESS_SOURCE_CONFIGS: Final = MappingProxyType(
    {
        (config.purpose, config.business_type): config
        for config in BID_RESULT_SOURCE_CONFIGS
        if config.business_type is not None
    }
)
_COMMON_SOURCE_CONFIGS: Final = MappingProxyType(
    {
        config.purpose: config
        for config in BID_RESULT_SOURCE_CONFIGS
        if config.business_type is None
    }
)
_SOURCE_CONFIGS_BY_OPERATION: Final = MappingProxyType(
    {config.source_operation: config for config in BID_RESULT_SOURCE_CONFIGS}
)


def get_bid_result_source_config(
    purpose: BidResultSourcePurpose | str,
    business_type: BidNoticeBusinessType | str,
) -> BidResultSourceConfig:
    normalized_purpose = BidResultSourcePurpose(purpose)
    normalized_business_type = BidNoticeBusinessType(business_type)
    common = _COMMON_SOURCE_CONFIGS.get(normalized_purpose)
    if common is not None:
        return common
    return _BUSINESS_SOURCE_CONFIGS[(normalized_purpose, normalized_business_type)]


def get_bid_result_source_config_by_operation(
    source_operation: str,
) -> BidResultSourceConfig:
    """Backend enum name으로 승인된 나라장터 source 설정을 찾는다."""

    try:
        return _SOURCE_CONFIGS_BY_OPERATION[source_operation]
    except KeyError:
        raise ValueError("Unsupported BID_RESULT source operation") from None


def load_bid_result_client_settings() -> BidResultClientSettings:
    """환경변수를 읽되 DAG import 시점에는 실행되지 않는 runtime 설정 경계다."""

    service_base_url = get_env(
        "NARA_BID_RESULT_SERVICE_BASE_URL",
        DEFAULT_BID_RESULT_SERVICE_BASE_URL,
    ).strip()
    validate_bid_result_service_base_url(service_base_url)

    try:
        num_of_rows = get_env_int(
            "NARA_BID_RESULT_NUM_OF_ROWS",
            DEFAULT_BID_RESULT_NUM_OF_ROWS,
        )
        timeout_seconds = get_env_int(
            "NARA_BID_RESULT_HTTP_TIMEOUT_SECONDS",
            DEFAULT_BID_RESULT_HTTP_TIMEOUT_SECONDS,
        )
    except ValueError:
        raise ValueError("Bid result numeric settings must be integers") from None

    if not 1 <= num_of_rows <= MAX_BID_RESULT_NUM_OF_ROWS:
        raise ValueError("NARA_BID_RESULT_NUM_OF_ROWS must be between 1 and 999")
    if timeout_seconds < 1:
        raise ValueError("NARA_BID_RESULT_HTTP_TIMEOUT_SECONDS must be positive")

    return BidResultClientSettings(
        service_base_url=service_base_url,
        num_of_rows=num_of_rows,
        timeout_seconds=timeout_seconds,
    )


def validate_bid_result_service_base_url(value: str) -> None:
    """낙찰정보서비스 호출이 승인된 공식 HTTPS base URL만 사용하게 한다."""

    parsed = urlsplit(value)
    if (
        parsed.scheme != "https"
        or parsed.hostname != "apis.data.go.kr"
        or parsed.port is not None
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or parsed.path.rstrip("/") != "/1230000/as/ScsbidInfoService"
    ):
        raise ValueError("NARA_BID_RESULT_SERVICE_BASE_URL is invalid")
