import json
from decimal import Decimal


def map_trade_data(data):
    """
    Upbit 거래 메시지를 PostgreSQL 저장 형식으로 변환
    """

    # collected_at을 제외한 Upbit 원본 데이터 보존
    raw_data = {
        key: value
        for key, value in data.items()
        if key != "collected_at"
    }

    return {
        "market_code": data["code"],
        "sequential_id": int(data["sequential_id"]),
        "trade_timestamp": int(data["trade_timestamp"]),
        "trade_date": data["trade_date"],
        "trade_time": data["trade_time"],
        "trade_price": Decimal(str(data["trade_price"])),
        "trade_volume": Decimal(str(data["trade_volume"])),
        "ask_bid": data["ask_bid"],
        "raw_payload": json.dumps(raw_data, ensure_ascii=False),
        "collected_at": data["collected_at"],
    }