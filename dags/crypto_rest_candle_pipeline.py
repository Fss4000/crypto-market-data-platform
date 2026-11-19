
import asyncio
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator

from src.collector.upbit_rest import collect_rest_candles


def run_rest_candles():
    """Airflow 동기식 Task에서 비동기 수집기를 실행한다."""
    asyncio.run(collect_rest_candles())


with DAG(
    dag_id="crypto_rest_candle_pipeline",
    description="Collect Upbit REST 1m and 5m candles",
    default_args={
        "owner": "data-engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    start_date=pendulum.datetime(2026, 11, 20, tz="Asia/Seoul"),
    schedule="*/10 * * * *",
    catchup=False,
    tags=["crypto", "rest", "candle"],
) as dag:

    collect_candles = PythonOperator(
        task_id="collect_rest_candles",
        python_callable=run_rest_candles,
    )
