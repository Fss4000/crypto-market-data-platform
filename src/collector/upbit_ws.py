
import asyncio
import json
import signal
import traceback
from datetime import datetime, timezone

import websockets

from src.db.mapper import map_trade_data
from src.db.repository import save_trade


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
# 3. WebSocket 데이터 수신 함수 (Producer)
# ============================================================

async def websocket_collector(queue, shutdown_event):
    """
    WebSocket Producer

    역할:
    1. Upbit WebSocket 연결
    2. 실시간 체결 데이터 수신
    3. 데이터를 파싱하고 매핑
    4. DB Worker가 처리할 수 있도록 Queue에 전달

    주의:
    DB 저장은 여기서 직접 하지 않습니다.
    DB 저장은 별도의 db_worker()가 담당합니다.
    """

    while not shutdown_event.is_set():

        try:
            # ------------------------------------------------
            # 1. Upbit WebSocket 서버 연결
            # ------------------------------------------------
            # async with를 사용하면 블록을 벗어날 때
            # WebSocket 연결이 자동으로 정리됩니다.
            #
            # close_timeout=10:
            # 연결 종료를 최대 10초까지 기다립니다.
            async with websockets.connect(
                WS_URL,
                ping_interval=30,
                ping_timeout=10,
                close_timeout=10
            ) as websocket:

                print("[INFO] WebSocket connected")

                # ------------------------------------------------
                # 2. Upbit 데이터 구독 요청
                # ------------------------------------------------
                subscribe_data = [
                    {"ticket": "crypto-market-data"},
                    {
                        "type": "trade",
                        "codes": MARKETS
                    },
                    {"format": "DEFAULT"}
                ]

                await websocket.send(json.dumps(subscribe_data))

                print("[INFO] WebSocket subscription completed")

                # ------------------------------------------------
                # 3. 실시간 데이터 수신
                # ------------------------------------------------
                while True:

                    # WebSocket 데이터 수신 작업 생성
                    recv_task = asyncio.create_task(
                        websocket.recv()
                    )

                    # 종료 이벤트 대기 작업 생성
                    shutdown_task = asyncio.create_task(
                        shutdown_event.wait()
                    )

                    done, _ = await asyncio.wait(
                        [recv_task, shutdown_task],
                        timeout=30,
                        return_when=asyncio.FIRST_COMPLETED
                    )

                    # ------------------------------------------------
                    # 3-1. WebSocket 수신 완료 확인
                    # ------------------------------------------------
                    # 종료 이벤트와 데이터 수신이 동시에 완료된 경우에도
                    # 이미 수신된 데이터는 Queue에 전달합니다.
                    if recv_task in done:

                        # 종료 이벤트 대기 작업 정리
                        shutdown_task.cancel()

                        await asyncio.gather(
                            shutdown_task,
                            return_exceptions=True
                        )

                        message = recv_task.result()

                    # ------------------------------------------------
                    # 3-2. 종료 요청 확인
                    # ------------------------------------------------
                    # 데이터 수신이 완료되지 않은 상태에서
                    # 종료 이벤트가 발생한 경우입니다.
                    elif shutdown_task in done:

                        recv_task.cancel()

                        await asyncio.gather(
                            recv_task,
                            return_exceptions=True
                        )

                        print("[INFO] Shutdown event detected")
                        break

                    # ------------------------------------------------
                    # 3-3. 수신 타임아웃 확인
                    # ------------------------------------------------
                    # 30초 동안 아무 이벤트도 발생하지 않은 경우
                    else:

                        recv_task.cancel()
                        shutdown_task.cancel()

                        await asyncio.gather(
                            recv_task,
                            shutdown_task,
                            return_exceptions=True
                        )

                        raise asyncio.TimeoutError

                    # ------------------------------------------------
                    # 4. 데이터 파싱
                    # ------------------------------------------------
                    # WebSocket 메시지를 Python 딕셔너리로 변환합니다.
                    data = parse_trade_message(message)

                    # 파싱에 실패한 메시지는 건너뜁니다.
                    if data is None:
                        if shutdown_event.is_set():
                            print("[INFO] Shutdown event detected")
                            break

                        continue

                    # ------------------------------------------------
                    # 5. 원천 데이터 매핑
                    # ------------------------------------------------
                    # 수집 시각을 원천 데이터에 추가합니다.
                    data["collected_at"] = datetime.now(timezone.utc)

                    # Upbit 원천 데이터를 DB 저장에 필요한 형태로 변환합니다.
                    trade_data = map_trade_data(data)

                    # ------------------------------------------------
                    # 6. Queue에 데이터 전달
                    # ------------------------------------------------
                    # DB 저장을 기다리지 않고 Queue에 적재합니다.
                    #
                    # Queue가 가득 차면 공간이 생길 때까지
                    # 대기합니다. maxsize는 main()에서 설정합니다.
                    await queue.put(trade_data)

                    print(
                        f"[QUEUE] Market: {trade_data['market_code']} "
                        f"| Queue size: {queue.qsize()}"
                    )

                    # 데이터 전달이 끝난 후 종료 요청을 확인합니다.
                    # 종료 요청 직전에 수신한 데이터까지 Queue에 전달합니다.
                    if shutdown_event.is_set():
                        print("[INFO] Shutdown event detected")
                        break

        except asyncio.CancelledError:
            # 취소 예외는 일반 오류와 다르게 처리합니다.
            # 여기서 재연결하면 종료되지 않으므로 다시 전달합니다.
            raise

        except Exception as e:

            # ------------------------------------------------
            # 7. 일반적인 연결 오류 처리
            # ------------------------------------------------
            # 네트워크 오류, 수신 타임아웃 등은
            # 3초 대기 후 WebSocket 재연결을 시도합니다.
            print(
                f"[ERROR] WebSocket error: "
                f"{type(e).__name__}: {e}"
            )

            # 실제 오류가 발생한 파일과 코드 위치 출력
            traceback.print_exc()

            # 종료 요청이 이미 발생했다면 재연결하지 않습니다.
            if shutdown_event.is_set():
                break

            print("[INFO] Reconnecting in 3 seconds...")

            # 재연결 대기 중에도 종료 요청을 확인합니다.
            try:
                await asyncio.wait_for(
                    shutdown_event.wait(),
                    timeout=3
                )
            except asyncio.TimeoutError:
                pass


# ============================================================
# 4. PostgreSQL 저장 함수 (Consumer / Worker)
# ============================================================

async def save_trade_with_retry(trade_data):
    """
    PostgreSQL 저장 실패 시 저장 성공까지 재시도
    """

    retry_delay = 1
    max_retry_delay = 30

    while True:

        try:
            # 동기 DB 작업을 별도 스레드에서 실행
            inserted = await asyncio.to_thread(
                save_trade,
                trade_data,
            )

            if inserted == 1:
                print("[DB] Trade data saved successfully")
            else:
                print("[DB] Duplicate trade skipped")

            return inserted

        except asyncio.CancelledError:
            raise

        except Exception as e:

            print(f"[DB ERROR] {type(e).__name__}: {e}")
            print(f"[DB] Retrying in {retry_delay} seconds...")

            await asyncio.sleep(retry_delay)

            retry_delay = min(
                retry_delay * 2,
                max_retry_delay,
            )


# ============================================================
# 5. DB Worker 함수 (Consumer)
# ============================================================

async def db_worker(queue):
    """
    DB Consumer

    역할:
    1. Queue에서 체결 데이터 가져오기
    2. DB 저장 및 재시도
    3. 작업 완료 처리
    4. 종료 신호(None)를 받으면 정상 종료
    """

    while True:

        # Queue에 데이터가 들어올 때까지 비동기로 대기합니다.
        trade_data = await queue.get()

        try:
            # ------------------------------------------------
            # 종료 신호 확인
            # ------------------------------------------------
            # None은 일반 체결 데이터가 아니라
            # Worker에게 종료를 알리는 Sentinel입니다.
            if trade_data is None:
                print("[INFO] DB Worker received shutdown signal")
                return

            # ------------------------------------------------
            # DB 저장
            # ------------------------------------------------
            # DB 저장은 별도 함수에서 수행합니다.
            # DB 장애가 발생하면 복구될 때까지 재시도합니다.
            await save_trade_with_retry(trade_data)

            # 현재 Queue에 남아 있는 작업 개수를 출력합니다.
            print(f"[QUEUE] Remaining: {queue.qsize()}")

        finally:

            # ------------------------------------------------
            # Queue 작업 완료 처리
            # ------------------------------------------------
            # 성공, 실패, 종료 신호 여부와 관계없이
            # get()으로 가져온 항목은 task_done()을 호출해야 합니다.
            #
            # queue.join()은 모든 항목에 대해 task_done()이
            # 호출될 때까지 대기합니다.
            queue.task_done()


# ============================================================
# 6. 프로그램 메인 함수
# ============================================================

async def main():
    """
    Collector 전체 실행 및 정상 종료 관리

    실행 순서:
    1. Queue 생성
    2. 종료 이벤트 생성
    3. Ctrl+C 핸들러 설정
    4. DB Worker 실행
    5. WebSocket Producer 실행

    종료 순서:
    1. 종료 이벤트 전달
    2. WebSocket Producer 종료
    3. Queue에 남은 데이터 모두 DB 저장
    4. DB Worker 종료
    """

    # --------------------------------------------------------
    # 1. Queue 생성
    # --------------------------------------------------------
    # maxsize=10000:
    # Queue에 최대 10,000개까지 데이터를 보관합니다.
    #
    # DB 장애가 발생하면 Worker의 재시도 동안
    # Producer가 수신한 데이터가 Queue에 쌓입니다.
    queue = asyncio.Queue(maxsize=10000)

    # --------------------------------------------------------
    # 2. 종료 이벤트 생성
    # --------------------------------------------------------
    # asyncio.Event:
    # Producer에게 프로그램 종료 요청을 전달하는 객체입니다.
    #
    # 종료 요청이 발생하면 Event를 설정하고
    # Producer가 데이터 수신을 중단하도록 합니다.
    shutdown_event = asyncio.Event()

    # --------------------------------------------------------
    # 3. Ctrl+C 종료 핸들러 설정
    # --------------------------------------------------------
    # Windows에서는 loop.add_signal_handler()를 지원하지 않으므로
    # signal.signal()을 사용합니다.
    #
    # 기존 SIGINT 핸들러를 저장하여 프로그램 종료 후 복원합니다.
    loop = asyncio.get_running_loop()
    original_sigint_handler = signal.getsignal(signal.SIGINT)

    # Ctrl+C 발생 시 이벤트 루프에 종료 이벤트 설정을 예약합니다.
    def handle_shutdown(signum, frame):
        loop.call_soon_threadsafe(shutdown_event.set)

    signal.signal(signal.SIGINT, handle_shutdown)

    try:

        # --------------------------------------------------------
        # 4. DB Worker 실행
        # --------------------------------------------------------
        # Producer와 별도 Task로 실행합니다.
        # 따라서 DB 저장이 지연되어도 WebSocket 수신은 계속됩니다.
        worker_task = asyncio.create_task(db_worker(queue))

        print("[INFO] DB Worker started")

        # --------------------------------------------------------
        # 5. WebSocket Producer 실행
        # --------------------------------------------------------
        # 별도 Task로 실행하여 종료 이벤트를 관리합니다.
        #
        # shutdown_event를 전달하면 Producer가
        # 종료 요청을 감지하고 WebSocket 수신을 중단합니다.
        producer_task = asyncio.create_task(
            websocket_collector(queue, shutdown_event)
        )

        try:

            # ----------------------------------------------------
            # 5-1. WebSocket Producer 종료 대기
            # ----------------------------------------------------
            # Producer가 종료될 때까지 대기합니다.
            await producer_task

        finally:

            # ----------------------------------------------------
            # 6. WebSocket Producer 종료
            # ----------------------------------------------------
            # 종료 이벤트를 설정하여 Producer의 수신을 중단합니다.
            shutdown_event.set()

            # Producer가 WebSocket 연결을 정리하고
            # 정상적으로 종료될 때까지 기다립니다.
            #
            # return_exceptions=True:
            # Producer 종료 과정에서 발생한 예외가
            # 다른 종료 작업을 방해하지 않도록 합니다.
            await asyncio.gather(
                producer_task,
                return_exceptions=True
            )

            # ----------------------------------------------------
            # 7. Queue Drain
            # ----------------------------------------------------
            # WebSocket 연결이 종료된 이후 실행됩니다.
            #
            # Queue에 남아 있는 모든 데이터를
            # DB Worker가 저장할 때까지 기다립니다.
            print("[INFO] Waiting for remaining Queue data...")

            await queue.join()

            print("[INFO] Queue drained successfully")

            # ----------------------------------------------------
            # 8. DB Worker 종료 신호 전달
            # ----------------------------------------------------
            # 기존 데이터가 모두 처리된 후
            # None을 전달하여 Worker 종료를 요청합니다.
            await queue.put(None)

            # DB Worker가 정상 종료될 때까지 기다립니다.
            await worker_task

            print("[INFO] DB Worker stopped")

    finally:

        # --------------------------------------------------------
        # 9. Ctrl+C 핸들러 복원
        # --------------------------------------------------------
        # 프로그램 종료 작업이 끝나면 기존 SIGINT 핸들러로 복원합니다.
        signal.signal(
            signal.SIGINT,
            original_sigint_handler
        )


# ============================================================
# 7. 프로그램 실행 진입점
# ============================================================

# 이 파일을 직접 실행했을 때만 main() 함수 실행
# 다른 Python 파일에서 import할 경우 자동 실행되지 않음

if __name__ == "__main__":

    try:

        # asyncio 이벤트 루프를 생성하고 main()을 실행합니다.
        # main()이 종료되면 이벤트 루프도 정리합니다.
        asyncio.run(main())

    except KeyboardInterrupt:

        # 사용자가 Ctrl+C로 종료한 경우입니다.
        print("[INFO] Collector stopped by user")
