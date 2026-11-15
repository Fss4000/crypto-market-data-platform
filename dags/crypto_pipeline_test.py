
from datetime import datetime


import os
import pendulum
import psycopg2

from airflow import DAG
from airflow.operators.python import PythonOperator


DB_CONFIG = {
    "host": "postgres",
    "port": 5432,
    "dbname": os.getenv("CRYPTO_DB_NAME"),
    "user": os.getenv("CRYPTO_DB_USER"),
    "password": os.getenv("CRYPTO_DB_PASSWORD"),
}


def check_raw_data():
    """RAW 테이블의 데이터 건수를 확인한다."""
    conn = psycopg2.connect(**DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*) FROM raw_crypto_trade"
            )
            count = cursor.fetchone()[0]

        print(f"RAW trade count: {count}")

        if count == 0:
            raise ValueError("RAW table is empty")

    finally:
        conn.close()


def load_staging():
    """RAW 데이터를 STAGING 테이블에 적재한다."""
    conn = psycopg2.connect(**DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                INSERT INTO stg_crypto_trade (
                    market_code, sequential_id, trade_timestamp,
                    trade_datetime, trade_price, trade_volume,
                    ask_bid, collected_at, transformed_at
                )
                SELECT
                    market_code, sequential_id, trade_timestamp,
                    TO_TIMESTAMP(trade_timestamp / 1000.0),
                    trade_price, trade_volume, ask_bid,
                    collected_at, NOW()
                FROM raw_crypto_trade
                ON CONFLICT (market_code, sequential_id)
                DO NOTHING
            """)

            inserted_count = cursor.rowcount

        conn.commit()
        print(f"STAGING inserted rows: {inserted_count}")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def validate_staging():
    """STAGING 데이터의 기본 품질을 검증한다."""
    conn = psycopg2.connect(**DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            cursor.execute("""
                SELECT COUNT(*)
                FROM stg_crypto_trade
                WHERE market_code IS NULL
                   OR trade_price IS NULL
                   OR trade_price <= 0
                   OR trade_volume IS NULL
                   OR trade_volume <= 0
                   OR ask_bid NOT IN ('BID', 'ASK')
            """)

            invalid_count = cursor.fetchone()[0]

        print(f"Invalid rows: {invalid_count}")

        if invalid_count > 0:
            raise ValueError(
                f"Data quality check failed: {invalid_count} invalid rows"
            )

    finally:
        conn.close()


with DAG(
    dag_id="crypto_pipeline_test",
    description="RAW to STAGING data pipeline",
    start_date=pendulum.datetime(
        2026, 11, 15, tz="Asia/Seoul"
    ),
    schedule=None,
    catchup=False,
    tags=["crypto", "pipeline"],
) as dag:

    raw_check = PythonOperator(
        task_id="check_raw_data",
        python_callable=check_raw_data,
    )

    staging_load = PythonOperator(
        task_id="load_staging",
        python_callable=load_staging,
    )

    staging_validate = PythonOperator(
        task_id="validate_staging",
        python_callable=validate_staging,
    )

    raw_check >> staging_load >> staging_validate
