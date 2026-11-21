
import asyncio
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator

# 다른 DAG를 실행하기 위한 Operator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

# Upbit REST API 캔들 수집 함수
from src.collector.upbit_rest import collect_rest_candles


def run_rest_candles():
    """
    Airflow PythonOperator는 동기식 함수를 실행하므로
    비동기 함수인 collect_rest_candles()를 asyncio.run()으로 실행한다.
    """
    asyncio.run(collect_rest_candles())


# DAG 정의: REST 캔들 수집 및 후속 ETL 실행
with DAG(
    dag_id="crypto_rest_candle_pipeline",

    # Airflow UI에 표시되는 DAG 설명
    description="Collect Upbit REST 1m and 5m candles",

    # Task 실행 기본 설정
    default_args={
        "owner": "data-engineering",       # DAG 담당자
        "retries": 2,                      # 실패 시 최대 2회 재시도
        "retry_delay": timedelta(minutes=1),  # 재시도 간격 1분
    },

    # DAG의 시작 기준 날짜 및 시간대
    start_date=pendulum.datetime(
        2026, 11, 20, tz="Asia/Seoul"
    ),

    # 10분마다 자동 실행
    schedule="*/10 * * * *",

    # 과거 실행분을 자동으로 따라잡지 않음
    catchup=False,

    # 이 DAG의 동시 실행은 최대 1개
    max_active_runs=1,

    # Airflow UI에서 DAG를 분류하는 태그
    tags=["crypto", "rest", "candle"],
) as dag:

    # Task 1: Upbit REST API에서 1분봉 및 5분봉 수집
    # 수집한 데이터는 raw_upbit_candle 테이블에 저장
    collect_candles = PythonOperator(
        task_id="collect_rest_candles",
        python_callable=run_rest_candles,
    )

    # Task 2: REST 수집이 성공하면 메인 ETL DAG 실행 요청
    trigger_main_etl = TriggerDagRunOperator(
        task_id="trigger_main_etl",

        # 실행할 대상 DAG ID
        trigger_dag_id="crypto_pipeline_test",

        # 메인 ETL의 완료를 기다리지 않고
        # 트리거 요청 Task를 종료
        wait_for_completion=False,
    )

    # 실행 순서 정의
    # REST 수집 성공 → 메인 ETL DAG 실행
    collect_candles >> trigger_main_etl
