import sys
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import text

# 프로젝트 루트 경로 등록
PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.db.connection import engine


st.set_page_config(
    page_title="Crypto Market Dashboard",
    page_icon="📈",
    layout="wide",
)

st.title("Crypto Market Data Dashboard")
st.caption("Upbit 실시간 거래 데이터 기반 OHLCV 분석")


# 데이터 조회
@st.cache_data(ttl=10)
def load_candles(market, table_name, limit=200):
    query = text(f"""
        SELECT
            candle_time,
            open,
            high,
            low,
            close,
            volume,
            trade_count,
            updated_at
        FROM {table_name}
        WHERE market_code = :market
        ORDER BY candle_time DESC
        LIMIT :limit
    """)

    with engine.connect() as connection:
        df = pd.read_sql(
            query,
            connection,
            params={"market": market, "limit": limit},
        )

    return df.sort_values("candle_time")


# 화면 설정
market = st.sidebar.selectbox(
    "거래 마켓",
    ["KRW-BTC", "KRW-ETH", "KRW-XRP"],
)

interval = st.sidebar.selectbox(
    "캔들 주기",
    ["1분봉", "5분봉"],
)

table_map = {
    "1분봉": "mart_crypto_ohlcv_1m",
    "5분봉": "mart_crypto_ohlcv_5m",
}

table_name = table_map[interval]

if st.sidebar.button("데이터 새로고침"):
    st.cache_data.clear()

df = load_candles(market, table_name)

if df.empty:
    st.warning("조회할 캔들 데이터가 없습니다.")
    st.stop()


# 숫자형 변환: PostgreSQL NUMERIC → 차트 표시용 숫자
numeric_columns = [
    "open", "high", "low", "close", "volume"
]

for column in numeric_columns:
    df[column] = pd.to_numeric(df[column])


# 최신 데이터
latest = df.iloc[-1]

col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "최신 종가",
    f"₩{latest['close']:,.0f}",
)

col2.metric(
    "거래량",
    f"{latest['volume']:,.4f}",
)

col3.metric(
    "체결 건수",
    f"{int(latest['trade_count']):,}" if pd.notna(latest["trade_count"]) else "N/A",
)

col4.metric(
    "캔들 시각",
    latest["candle_time"].strftime("%Y-%m-%d %H:%M"),
)

st.divider()


# OHLC 캔들 차트
st.subheader(f"{market} {interval} 차트")

fig = go.Figure(
    data=[
        go.Candlestick(
            x=df["candle_time"],
            open=df["open"],
            high=df["high"],
            low=df["low"],
            close=df["close"],
            name="OHLC",
        )
    ]
)

fig.update_layout(
    xaxis_title="시간",
    yaxis_title="가격 (KRW)",
    height=550,
    xaxis_rangeslider_visible=False,
)

st.plotly_chart(
    fig,
    width="stretch",
    key="ohlc_chart",
)


# 거래량 차트
st.subheader("거래량")

volume_fig = go.Figure(
    data=[
        go.Bar(
            x=df["candle_time"],
            y=df["volume"],
            name="Volume",
        )
    ]
)

volume_fig.update_layout(
    xaxis_title="시간",
    yaxis_title="거래량",
    height=300,
)

st.plotly_chart(
    volume_fig,
    width="stretch",
    key="volume_chart",
)


# 최근 데이터 테이블
st.subheader("최근 캔들 데이터")

st.dataframe(
    df.sort_values("candle_time", ascending=False).head(20),
    width="stretch",
)

st.caption(
    f"최근 데이터 갱신 시각: {latest['updated_at']} | "
    "최근 200개 캔들 조회"
)