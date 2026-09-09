"""Static source settings for bid-notice business types."""

from dataclasses import dataclass
from enum import StrEnum
from types import MappingProxyType
from typing import Final


class BidNoticeBusinessType(StrEnum):
    CONSTRUCTION = "CONSTRUCTION"
    GOODS = "GOODS"
    SERVICE = "SERVICE"


@dataclass(frozen=True, slots=True)
class BidNoticeSourceConfig:
    business_type: BidNoticeBusinessType
    source_operation: str
    url_env_name: str
    default_url: str
    task_group_id: str


CONSTRUCTION_BID_NOTICE_SOURCE: Final = BidNoticeSourceConfig(
    business_type=BidNoticeBusinessType.CONSTRUCTION,
    source_operation="GET_BID_PBLANC_LIST_INFO_CNSTWK",
    url_env_name="NARA_BID_NOTICE_CONSTRUCTION_LIST_URL",
    default_url=(
        "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
        "getBidPblancListInfoCnstwk"
    ),
    task_group_id="collect_construction_bid_notices",
)
GOODS_BID_NOTICE_SOURCE: Final = BidNoticeSourceConfig(
    business_type=BidNoticeBusinessType.GOODS,
    source_operation="GET_BID_PBLANC_LIST_INFO_THNG",
    url_env_name="NARA_BID_NOTICE_GOODS_LIST_URL",
    default_url=(
        "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
        "getBidPblancListInfoThng"
    ),
    task_group_id="collect_goods_bid_notices",
)
SERVICE_BID_NOTICE_SOURCE: Final = BidNoticeSourceConfig(
    business_type=BidNoticeBusinessType.SERVICE,
    source_operation="GET_BID_PBLANC_LIST_INFO_SERVC",
    url_env_name="NARA_BID_NOTICE_SERVICE_LIST_URL",
    default_url=(
        "https://apis.data.go.kr/1230000/ad/BidPublicInfoService/"
        "getBidPblancListInfoServc"
    ),
    task_group_id="collect_service_bid_notices",
)

BID_NOTICE_SOURCE_CONFIGS: Final = (
    CONSTRUCTION_BID_NOTICE_SOURCE,
    GOODS_BID_NOTICE_SOURCE,
    SERVICE_BID_NOTICE_SOURCE,
)
_BID_NOTICE_SOURCE_BY_BUSINESS_TYPE: Final = MappingProxyType(
    {config.business_type: config for config in BID_NOTICE_SOURCE_CONFIGS}
)


def get_bid_notice_source_config(
    business_type: BidNoticeBusinessType | str,
) -> BidNoticeSourceConfig:
    normalized_business_type = BidNoticeBusinessType(business_type)
    return _BID_NOTICE_SOURCE_BY_BUSINESS_TYPE[normalized_business_type]
