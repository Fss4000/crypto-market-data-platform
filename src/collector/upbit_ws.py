
import asyncio
import json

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
# 2. 비동기 WebSocket 통신 함수
# ============================================================

# async def:
# 비동기 함수 선언
# WebSocket처럼 네트워크 응답을 기다리는 작업에 적합함
async def main():

    print("[INFO] Connecting to Upbit WebSocket...")

    # Upbit WebSocket 서버에 연결
    # ping_interval: 30초마다 연결 상태 확인용 Ping 전송
    # ping_timeout: Ping 전송 후 10초 내 응답이 없으면 연결 오류 처리
    # close_timeout: 연결 종료 대기 시간
    async with websockets.connect(
        WS_URL,
        ping_interval=30,
        ping_timeout=10,
        close_timeout=10,
    ) as websocket:

        print("[INFO] WebSocket connected")

        # ----------------------------------------------------
        # 3. WebSocket 구독 메시지 생성
        # ----------------------------------------------------

        # Upbit WebSocket 구독 요청 형식
        # ① ticket: 연결 요청 식별용 문자열
        # ② type: 수신할 데이터 종류 (trade = 체결 데이터)
        # ③ codes: 구독할 거래 마켓
        # ④ is_only_realtime: 실시간 데이터만 수신
        # ⑤ format: 수신 데이터 형식
        subscribe_message = [
            {"ticket": "crypto-market-data-test"},
            {
                "type": "trade",
                "codes": MARKETS,
                "is_only_realtime": True,
            },
            {"format": "DEFAULT"},
        ]

        # Python 리스트/딕셔너리를 JSON 문자열로 변환하여 서버에 전송
        await websocket.send(json.dumps(subscribe_message))

        print(f"[INFO] Subscribed markets: {MARKETS}")
        print("[INFO] Waiting for 10 trade messages...\n")

        # ----------------------------------------------------
        # 4. 실시간 체결 데이터 수신
        # ----------------------------------------------------

        # 최대 10건의 체결 데이터를 수신
        for i in range(10):

            # websocket.recv():
            # 서버에서 다음 메시지가 도착할 때까지 대기
            #
            # asyncio.wait_for():
            # 메시지를 최대 30초 동안 기다림
            # 30초 내 수신되지 않으면 TimeoutError 발생
            message = await asyncio.wait_for(
                websocket.recv(),
                timeout=30,
            )

            # Upbit WebSocket은 바이너리 데이터를 전달할 수 있으므로
            # bytes 형태라면 UTF-8 문자열로 디코딩
            if isinstance(message, bytes):
                message = message.decode("utf-8")

            # JSON 문자열을 Python 딕셔너리로 변환
            data = json.loads(message)

            # 첫 번째 메시지의 전체 JSON 구조 확인용
            # 실제 수신 필드와 데이터 타입을 분석할 때 사용
            if i == 0:
                print("\n[DEBUG] Full JSON Payload:")
                print(json.dumps(data, ensure_ascii=False, indent=2))

            # 서버에서 오류 응답을 반환했는지 확인
            if "error" in data:
                print("[ERROR]", data["error"])
                break

            # ------------------------------------------------
            # 5. 체결 데이터 주요 필드 출력
            # ------------------------------------------------

            # code: 거래 마켓
            # trade_price: 체결 가격
            # trade_volume: 체결 수량
            # ask_bid: 매수(BID) / 매도(ASK) 구분
            # sequential_id: 체결 데이터 고유 식별 번호
            print(
                f"[{i + 1}/10] "
                f"Market: {data['code']} | "
                f"Price: {data['trade_price']:,} KRW | "
                f"Volume: {data['trade_volume']} | "
                f"Side: {data['ask_bid']} | "
                f"Sequential ID: {data['sequential_id']}"
            )

    # async with 블록을 벗어나면 WebSocket 연결이 자동 종료됨
    print("\n[INFO] WebSocket connection closed")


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
