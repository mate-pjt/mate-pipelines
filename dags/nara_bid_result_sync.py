import pendulum
from airflow.sdk import DAG
from mate_pipelines.bid_result.recheck_flow import build_bid_result_recheck_flow

KST = "Asia/Seoul"
# 개찰 결과가 1건인 공고는 개찰 요약에서 상세 대상이 최대 5개(개찰완료·유찰·재입찰·최종낙찰·복수예가) 생긴다.
# 개찰완료·유찰·재입찰은 개찰 결과 건마다 생기므로, 재입찰·분류번호 등으로 결과가 여러 건이면 더 늘어날 수 있다.
# 상세 대상은 10건씩 묶어 수집하므로 한 Run에 10,240건(Airflow max_map_length 1024 × 10)까지 담는다.
# Backend 상한도 이에 맞춘다. 한 Run이 너무 길어지지 않게 요약 대상은 20건으로 제한한다.
DEFAULT_LIMIT = 20


with DAG(
    dag_id="mate-bid-result-sync",
    description="Recheck due bid notices and collect opening and award results.",
    start_date=pendulum.datetime(2026, 1, 1, tz=KST),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "mate-pipelines", "retries": 0},
    params={"limit": DEFAULT_LIMIT},
    tags=["mate", "nara", "bid-notice", "bid-result", "recheck"],
) as dag:
    build_bid_result_recheck_flow()
