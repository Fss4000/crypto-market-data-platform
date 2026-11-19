
import asyncio
import json
import logging
from datetime import datetime, timezone
from decimal import Decimal

import aiohttp

from src.db.candle_repository import save_candles


BASE_URL = "https://api.upbit.com/v1/candles/minutes"

MARKETS = [
    "KRW-BTC",
    "KRW-ETH",
    "KRW-XRP",
]

CANDLE_UNITS = [1, 5]
CANDLE_COUNT = 30

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

logger = logging.getLogger(__name__)


def map_candle_data(candle, candle_unit):
    """Upbit API 응답을 DB 저장 형식으로 변환한다."""

    raw_candle_time = datetime.fromisoformat(
        candle["candle_date_time_utc"]
    ).replace(tzinfo=timezone.utc)

    return {
        "market_code": candle["market"],
        "candle_unit": candle_unit,
        "candle_time": raw_candle_time,
        "opening_price": Decimal(str(candle["opening_price"])),
        "high_price": Decimal(str(candle["high_price"])),
        "low_price": Decimal(str(candle["low_price"])),
        "trade_price": Decimal(str(candle["trade_price"])),
        "candle_acc_trade_volume": Decimal(
            str(candle["candle_acc_trade_volume"])
        ),
        "candle_acc_trade_price": Decimal(
            str(candle["candle_acc_trade_price"])
        ),
        "candle_timestamp": int(candle["timestamp"]),
        "raw_payload": json.dumps(candle, ensure_ascii=False),
        "collected_at": datetime.now(timezone.utc),
    }


async def fetch_candles(session, market, candle_unit):
    """Upbit REST API에서 특정 마켓의 캔들을 조회한다."""

    url = f"{BASE_URL}/{candle_unit}"

    params = {
        "market": market,
        "count": CANDLE_COUNT,
    }

    async with session.get(url, params=params) as response:
        response.raise_for_status()
        data = await response.json()

    if not isinstance(data, list):
        raise ValueError(f"Unexpected API response: {data}")

    return [
        map_candle_data(candle, candle_unit)
        for candle in data
    ]



async def collect_rest_candles():
    timeout = aiohttp.ClientTimeout(total=15)
    failures = []

    async with aiohttp.ClientSession(timeout=timeout) as session:
        for market in MARKETS:
            for candle_unit in CANDLE_UNITS:
                try:
                    candles = await fetch_candles(
                        session, market, candle_unit
                    )
                    saved_count = save_candles(candles)

                    logger.info(
                        "Market=%s Unit=%s Received=%s Saved=%s",
                        market,
                        candle_unit,
                        len(candles),
                        saved_count,
                    )

                except Exception:
                    logger.exception(
                        "Failed to collect candles: market=%s unit=%s",
                        market,
                        candle_unit,
                    )
                    failures.append(
                        f"{market} (unit={candle_unit})"
                    )

                await asyncio.sleep(0.15)

    if failures:
        raise RuntimeError(
            f"REST candle collection failed: {', '.join(failures)}"
        )



if __name__ == "__main__":
    asyncio.run(collect_rest_candles())
