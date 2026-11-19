
from sqlalchemy import text

from src.db.connection import engine


def save_candles(candles):
    """
    Upbit REST 캔들 데이터를 PostgreSQL RAW 테이블에 저장한다.
    동일한 캔들이 존재하면 최신 데이터로 갱신한다.
    """

    if not candles:
        return 0

    query = text("""
        INSERT INTO raw_upbit_candle (
            market_code,
            candle_unit,
            candle_time,
            opening_price,
            high_price,
            low_price,
            trade_price,
            candle_acc_trade_volume,
            candle_acc_trade_price,
            candle_timestamp,
            raw_payload,
            collected_at
        )
        VALUES (
            :market_code,
            :candle_unit,
            :candle_time,
            :opening_price,
            :high_price,
            :low_price,
            :trade_price,
            :candle_acc_trade_volume,
            :candle_acc_trade_price,
            :candle_timestamp,
            CAST(:raw_payload AS JSONB),
            :collected_at
        )
        ON CONFLICT (market_code, candle_unit, candle_time)
        DO UPDATE SET
            opening_price = EXCLUDED.opening_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            trade_price = EXCLUDED.trade_price,
            candle_acc_trade_volume = EXCLUDED.candle_acc_trade_volume,
            candle_acc_trade_price = EXCLUDED.candle_acc_trade_price,
            candle_timestamp = EXCLUDED.candle_timestamp,
            raw_payload = EXCLUDED.raw_payload,
            collected_at = EXCLUDED.collected_at
    """)

    with engine.begin() as connection:
        result = connection.execute(query, candles)

    return result.rowcount
