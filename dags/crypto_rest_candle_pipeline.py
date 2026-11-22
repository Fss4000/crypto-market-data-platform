
import asyncio
import os
from datetime import timedelta

import pendulum
import psycopg2

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

from src.collector.upbit_rest import collect_rest_candles


def run_rest_candles():
    """
    비동기 REST 수집 함수를 동기식 PythonOperator에서 실행한다.
    """
    asyncio.run(collect_rest_candles())


def correct_mart_from_rest():
    """
    REST 캔들 데이터를 기준으로 MART를 보정하고
    보정 이력을 기록한다.
    """

    sql_path = "/opt/airflow/sql/11_correct_mart_from_rest.sql"

    with open(sql_path, "r", encoding="utf-8") as file:
        sql = file.read()

    connection = psycopg2.connect(
        host=os.getenv("CRYPTO_DB_HOST", "postgres"),
        port=5432,
        dbname=os.getenv("CRYPTO_DB_NAME"),
        user=os.getenv("CRYPTO_DB_USER"),
        password=os.getenv("CRYPTO_DB_PASSWORD"),
    )

    try:
        # SQL 파일 내부의 BEGIN / COMMIT으로 트랜잭션 관리
        connection.autocommit = True

        with connection.cursor() as cursor:
            cursor.execute(sql)

        print("REST-based MART correction completed.")

    finally:
        connection.close()


with DAG(
    dag_id="crypto_rest_candle_pipeline",
    description="Collect Upbit REST candles and reconcile MART",

    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },

    start_date=pendulum.datetime(
        2026, 11, 20, tz="Asia/Seoul"
    ),

    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,

    tags=["crypto", "rest", "candle"],
) as dag:

    # Task 1: REST 캔들 수집
    collect_candles = PythonOperator(
        task_id="collect_rest_candles",
        python_callable=run_rest_candles,
    )

    # Task 2: 메인 ETL 실행 후 완료까지 대기
    trigger_main_etl = TriggerDagRunOperator(
        task_id="trigger_main_etl",
        trigger_dag_id="crypto_pipeline_test",

        wait_for_completion=True,
        poke_interval=30,

        allowed_states=["success"],
        failed_states=["failed"],
    )

    # Task 3: REST 기준 MART 보정
    correct_mart = PythonOperator(
        task_id="correct_mart_from_rest",
        python_callable=correct_mart_from_rest,
    )

    # 전체 실행 순서
    collect_candles >> trigger_main_etl >> correct_mart
