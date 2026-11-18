import os
from datetime import timedelta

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

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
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
    """마켓별 워터마크를 이용해 RAW 데이터를 증분 적재한다."""
    conn = psycopg2.connect(**DB_CONFIG)

    try:
        with conn.cursor() as cursor:

            # 처리 대상 마켓 조회
            cursor.execute("""
                SELECT DISTINCT market_code
                FROM raw_crypto_trade
                ORDER BY market_code
            """)
            markets = [row[0] for row in cursor.fetchall()]

            total_inserted = 0

            for market_code in markets:

                # 워터마크 초기화
                cursor.execute("""
                    INSERT INTO etl_watermark (
                        pipeline_name,
                        market_code
                    )
                    VALUES ('raw_to_staging', %s)
                    ON CONFLICT (pipeline_name, market_code)
                    DO NOTHING
                """, (market_code,))

                # 현재 워터마크 조회 및 행 잠금
                cursor.execute("""
                    SELECT last_collected_at
                    FROM etl_watermark
                    WHERE pipeline_name = 'raw_to_staging'
                      AND market_code = %s
                    FOR UPDATE
                """, (market_code,))

                last_collected_at = cursor.fetchone()[0]

                # 워터마크가 있으면 5분 전부터 재조회
                cursor.execute("""
                    INSERT INTO stg_crypto_trade (
                        market_code,
                        sequential_id,
                        trade_timestamp,
                        trade_datetime,
                        trade_price,
                        trade_volume,
                        ask_bid,
                        collected_at,
                        transformed_at
                    )
                    SELECT
                        market_code,
                        sequential_id,
                        trade_timestamp,
                        TO_TIMESTAMP(trade_timestamp / 1000.0),
                        trade_price,
                        trade_volume,
                        ask_bid,
                        collected_at,
                        NOW()
                    FROM raw_crypto_trade
                    WHERE market_code = %s
                      AND (
                          %s::TIMESTAMPTZ IS NULL
                          OR collected_at >= %s::TIMESTAMPTZ - INTERVAL '5 minutes'
                      )
                    ON CONFLICT (market_code, sequential_id)
                    DO NOTHING
                """, (
                    market_code,
                    last_collected_at,
                    last_collected_at
                ))

                inserted_count = cursor.rowcount
                total_inserted += inserted_count

                # 해당 마켓의 마지막 수집 시각 조회
                cursor.execute("""
                    SELECT MAX(collected_at)
                    FROM raw_crypto_trade
                    WHERE market_code = %s
                """, (market_code,))

                max_collected_at = cursor.fetchone()[0]

                # 워터마크 갱신
                cursor.execute("""
                    UPDATE etl_watermark
                    SET last_collected_at = %s,
                        updated_at = NOW()
                    WHERE pipeline_name = 'raw_to_staging'
                      AND market_code = %s
                """, (max_collected_at, market_code))

                print(
                    f"[{market_code}] "
                    f"Inserted rows: {inserted_count}, "
                    f"Previous watermark: {last_collected_at}, "
                    f"New watermark: {max_collected_at}"
                )

        # 적재와 워터마크 갱신을 함께 커밋
        conn.commit()

        print(f"Total STAGING inserted rows: {total_inserted}")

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


def load_mart_1m():
    """STAGING 데이터를 1분봉 OHLCV로 집계한다."""
    conn = psycopg2.connect(**DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            with open("/opt/airflow/sql/06_load_mart_1m.sql", "r", encoding="utf-8") as file:
                sql = file.read()

            cursor.execute(sql)
            affected_rows = cursor.rowcount

        conn.commit()
        print(f"1-minute candles inserted or updated: {affected_rows}")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def load_mart_5m():
    """1분봉 데이터를 5분봉 OHLCV로 집계한다."""
    conn = psycopg2.connect(**DB_CONFIG)

    try:
        with conn.cursor() as cursor:
            with open("/opt/airflow/sql/08_load_mart_5m.sql", "r", encoding="utf-8") as file:
                sql = file.read()

            cursor.execute(sql)
            affected_rows = cursor.rowcount

        conn.commit()
        print(f"5-minute candles inserted or updated: {affected_rows}")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


with DAG(
    dag_id="crypto_pipeline_test",
    description="Incremental RAW to STAGING pipeline",
    default_args=DEFAULT_ARGS,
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

    mart_1m = PythonOperator(
        task_id="load_mart_1m",
        python_callable=load_mart_1m,
    )

    mart_5m = PythonOperator(
        task_id="load_mart_5m",
        python_callable=load_mart_5m,
    )

    raw_check >> staging_load >> staging_validate >> mart_1m >> mart_5m