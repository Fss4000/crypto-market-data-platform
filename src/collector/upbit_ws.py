
import asyncio
import json
from datetime import datetime, timezone
from src.db.mapper import map_trade_data
from src.db.repository import save_trade

import websockets


# ============================================================
# 1. Upbit WebSocket 설정
# ============================================================

# Upbit 실시간 시세 데이터를 제공하는 WebSocket 서버 주소
# wss:// 는 암호화된 WebSocket 통신을 의미함
WS_URL = "wss://api.upbit.com/websocket/v1"

# 실시간 체결 데이터를 수신할 거래 마켓 목록
# KRW-BTC : 비트코인 / 원화 마켓
# KRW-ETH : 이더리움 / 원화 마켓
# KRW-XRP : 리플 / 원화 마켓
MARKETS = [
    "KRW-BTC",
    "KRW-ETH",
    "KRW-XRP",
]


# ============================================================
# 2. 체결 데이터 파싱 함수
# ============================================================


def parse_trade_message(message):
    """
    Upbit WebSocket 메시지를 Python 딕셔너리로 변환
    """

    try:
        # bytes 데이터를 UTF-8 문자열로 변환
        if isinstance(message, bytes):
            message = message.decode("utf-8")

        # JSON 문자열을 Python 객체로 변환
        data = json.loads(message)

        # JSON 결과가 딕셔너리인지 확인
        if not isinstance(data, dict):
            raise ValueError("JSON message is not a dictionary")

        # 업비트 서버 오류 응답 확인
        if "error" in data:
            raise ValueError(f"Upbit API error: {data['error']}")

        return data

    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as e:
        print(f"[ERROR] Message parsing failed: {e}")
        return None




# ============================================================
# 2. 비동기 WebSocket 통신 함수
# ============================================================

# async def:
# 비동기 함수 선언
# WebSocket처럼 네트워크 응답을 기다리는 작업에 적합함

async def main():

    # 연결이 끊어져도 계속 재연결 시도
    while True:

        try:
            print("[INFO] Connecting to Upbit WebSocket...")

            async with websockets.connect(
                WS_URL,
                ping_interval=30,
                ping_timeout=10,
                close_timeout=10,
            ) as websocket:

                print("[INFO] WebSocket connected")

                # 구독 메시지 생성
                subscribe_message = [
                    {"ticket": "crypto-market-data-test"},
                    {
                        "type": "trade",
                        "codes": MARKETS,
                        "is_only_realtime": True,
                    },
                    {"format": "DEFAULT"},
                ]

                await websocket.send(json.dumps(subscribe_message))

                print(f"[INFO] Subscribed markets: {MARKETS}")
                print("[INFO] Waiting for trade messages...\n")

                # 연결이 유지되는 동안 계속 데이터 수신
                while True:

                    message = await asyncio.wait_for(
                        websocket.recv(),
                        timeout=30,
                    )

                    collected_at = datetime.now(timezone.utc)

                    data = parse_trade_message(message)

                    if data is None:
                        continue

                    data["collected_at"] = collected_at.isoformat()
                    
                    # Upbit 데이터를 PostgreSQL 저장 형식으로 변환
                    trade_data = map_trade_data(data)

                    # PostgreSQL RAW 테이블에 저장
                    # DB 장애가 발생하면 저장 성공까지 재시도
                    inserted = await save_trade_with_retry(trade_data)



                    print(
                        f"Market: {data['code']} | "
                        f"Price: {data['trade_price']:,} KRW | "
                        f"Volume: {data['trade_volume']} | "
                        f"Side: {data['ask_bid']} | "
                        f"Sequential ID: {data['sequential_id']}"
                    )

                    print(f"Collected At: {data['collected_at']}")

        except asyncio.CancelledError:
            # 프로그램 종료 요청은 재연결하지 않고 전달
            raise

        except Exception as e:
            print(f"[ERROR] {type(e).__name__}: {e}")

        # 연결 종료 또는 오류 발생 시 3초 대기
        print("[INFO] Reconnecting in 3 seconds...\n")
        await asyncio.sleep(3)


# ============================================================
# 3. PostgreSQL 저장 재시도 함수
# ============================================================

async def save_trade_with_retry(trade_data):
    """
    PostgreSQL 저장 실패 시 재시도
    DB 저장이 성공할 때까지 대기
    """

    retry_delay = 1
    max_retry_delay = 30

    while True:
        try:
            inserted = save_trade(trade_data)

            if inserted == 1:
                print("[DB] Trade data saved successfully")
            else:
                print("[DB] Duplicate trade skipped")

            return inserted

        except Exception as e:
            print(f"[DB ERROR] {type(e).__name__}: {e}")
            print(f"[DB] Retrying in {retry_delay} seconds...")

            await asyncio.sleep(retry_delay)

            retry_delay = min(retry_delay * 2, max_retry_delay)

# ============================================================
# 6. 프로그램 실행 진입점
# ============================================================

# 이 파일을 직접 실행했을 때만 main() 함수 실행
# 다른 Python 파일에서 import할 경우 자동 실행되지 않음
if __name__ == "__main__":

    try:
        # 비동기 이벤트 루프를 생성하고 main() 실행
        asyncio.run(main())

    except asyncio.TimeoutError:
        # 30초 동안 새로운 체결 데이터가 수신되지 않은 경우
        print("[ERROR] No trade data received within 30 seconds")

    except Exception as e:
        # 그 외 연결 오류, JSON 파싱 오류 등의 예외 처리
        print(f"[ERROR] {type(e).__name__}: {e}")
