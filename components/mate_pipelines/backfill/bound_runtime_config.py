"""범위 task 실행 시에만 기존 원천 registry의 연결 설정을 읽는다."""

from mate_pipelines.backfill.page_runtime import BackfillRuntime
from mate_pipelines.nara.base_amount_payloads import BASE_AMOUNT_SOURCE_CONFIGS, DEFAULT_BID_PRICE_CALCULATION_A_URL
from mate_pipelines.nara.bid_notice_sources import BID_NOTICE_SOURCE_CONFIGS
from mate_pipelines.nara.bid_result_sources import DEFAULT_BID_RESULT_SERVICE_BASE_URL
from mate_pipelines.nara.license_limit_payloads import DEFAULT_LICENSE_LIMIT_URL
from mate_pipelines.nara.participation_region_payloads import DEFAULT_PARTICIPATION_REGION_URL
from mate_pipelines.nara.purchase_item_payloads import PURCHASE_ITEM_SOURCE_CONFIGS
from mate_pipelines.runtime_config import get_env, get_optional_env, get_required_env


def load_bound_runtime():
    """기존 환경 이름과 공식 기본값만 사용하며 conf·대상·원문에서 URL이나 비밀값을 받지 않는다."""
    urls = {source.source_operation: get_env(source.url_env_name, source.default_url)
        for source in BID_NOTICE_SOURCE_CONFIGS}
    urls.update({"BASE_AMOUNT:" + source.business_type: get_env(source.url_env_name, source.default_url)
        for source in BASE_AMOUNT_SOURCE_CONFIGS})
    urls.update({"PURCHASE_ITEM:" + source.business_type: get_env(source.url_env_name, source.default_url)
        for source in PURCHASE_ITEM_SOURCE_CONFIGS})
    for key, env, default in (
        ("LICENSE_LIMIT", "NARA_LICENSE_LIMIT_URL", DEFAULT_LICENSE_LIMIT_URL),
        ("PARTICIPATION_REGION", "NARA_PARTICIPATION_REGION_URL", DEFAULT_PARTICIPATION_REGION_URL),
        ("A_VALUE", "NARA_BID_PRICE_CALCULATION_A_URL", DEFAULT_BID_PRICE_CALCULATION_A_URL),
        ("BID_RESULT", "NARA_BID_RESULT_SERVICE_BASE_URL", DEFAULT_BID_RESULT_SERVICE_BASE_URL),
    ):
        urls[key] = get_env(env, default)
    return BackfillRuntime(get_required_env("MATE_BACKEND_BASE_URL"), urls,
        get_required_env("NARA_SERVICE_KEY"), get_optional_env("MATE_BACKEND_INGESTION_TOKEN"), 10, 10)
