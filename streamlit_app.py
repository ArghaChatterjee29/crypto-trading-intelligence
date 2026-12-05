import streamlit as st
import ccxt
import pandas as pd
import numpy as np

st.set_page_config(page_title="CTI Crypto Intelligence", page_icon="📈", layout="wide")
st.title("📈 CTI — Crypto Trading Intelligence")
st.caption("Multi-exchange market analysis • Spot and futures market data • Paper-trading starter")

EXCHANGES = ["binance", "bybit", "okx", "kucoin", "gateio", "bitget", "kraken"]
TIMEFRAMES = ["5m", "15m", "1h", "4h", "1d"]

@st.cache_data(ttl=300)
def get_symbols(exchange_id, market_type):
    ex = getattr(ccxt, exchange_id)({"enableRateLimit": True})
    markets = ex.load_markets()
    found = []
    for symbol, m in markets.items():
        if not m.get("active", True):
            continue
        if market_type == "spot" and m.get("spot") and m.get("quote") in ("USDT", "USDC", "INR", "BTC"):
            found.append(symbol)
        elif market_type == "futures" and (m.get("swap") or m.get("future")) and m.get("quote") in ("USDT", "USDC", "USD"):
            found.append(symbol)
    return found

def analyse(exchange_id, symbol, market_type, timeframe):
    ex = getattr(ccxt, exchange_id)({"enableRateLimit": True})
    if market_type == "futures":
        ex.options["defaultType"] = "swap"
    candles = ex.fetch_ohlcv(symbol, timeframe=timeframe, limit=220)
    df = pd.DataFrame(candles, columns=["time","open","high","low","close","volume"])
    if len(df) < 205:
        raise ValueError("Not enough candle history for EMA 200.")
    close = df.close
    ema20 = close.ewm(span=20, adjust=False).mean()
    ema50 = close.ewm(span=50, adjust=False).mean()
    ema200 = close.ewm(span=200, adjust=False).mean()
    delta = close.diff()
    gain = delta.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    rsi = 100 - 100 / (1 + gain / loss.replace(0, np.nan))
    macd = close.ewm(span=12, adjust=False).mean() - close.ewm(span=26, adjust=False).mean()
    macd_sig = macd.ewm(span=9, adjust=False).mean()
    tr = pd.concat([df.high-df.low, (df.high-close.shift()).abs(), (df.low-close.shift()).abs()], axis=1).max(axis=1)
    atr = tr.rolling(14).mean().iloc[-1]
    price = float(close.iloc[-1])
    score = int(price > ema20.iloc[-1]) + int(ema20.iloc[-1] > ema50.iloc[-1]) + int(ema50.iloc[-1] > ema200.iloc[-1]) + int(macd.iloc[-1] > macd_sig.iloc[-1]) + int(50 < rsi.iloc[-1] < 70)
    score -= int(price <= ema20.iloc[-1]) + int(ema20.iloc[-1] <= ema50.iloc[-1]) + int(ema50.iloc[-1] <= ema200.iloc[-1]) + int(macd.iloc[-1] <= macd_sig.iloc[-1]) + int(30 < rsi.iloc[-1] < 50)
    signal = "BUY" if score >= 3 else ("SELL" if score <= -3 else "WAIT")
    distance = max(float(atr) * 1.5, price * 0.005)
    direction = 1 if signal == "BUY" else (-1 if signal == "SELL" else 0)
    return {
        "Signal": signal, "Score": score, "Last / Entry": price,
        "Stop Loss": price-direction*distance if direction else np.nan,
        "TP1": price+direction*distance if direction else np.nan,
        "TP2": price+direction*distance*2 if direction else np.nan,
        "TP3": price+direction*distance*3 if direction else np.nan,
        "RSI": float(rsi.iloc[-1]), "ATR": float(atr), "Candles": df
    }

with st.sidebar:
    st.header("Market settings")
    exchange = st.selectbox("Exchange", EXCHANGES)
    market_type = st.radio("Market", ["spot", "futures"])
    timeframe = st.selectbox("Timeframe", TIMEFRAMES, index=2)
    st.caption("Public market data only. No API credentials required.")
    st.warning("Paper trading only. Live order execution is not enabled in this starter.")

tab1, tab2 = st.tabs(["Market scanner", "Single-pair analysis"])
with tab1:
    st.subheader("Scan listed markets")
    scan_limit = st.selectbox("Scan size", ["First 20 pairs", "First 50 pairs", "All eligible pairs"])
    if st.button("Load markets and scan", type="primary"):
        try:
            symbols = get_symbols(exchange, market_type)
            if scan_limit == "First 20 pairs": symbols = symbols[:20]
            elif scan_limit == "First 50 pairs": symbols = symbols[:50]
            results = []
            progress = st.progress(0)
            status = st.empty()
            for i, sym in enumerate(symbols):
                try:
                    r = analyse(exchange, sym, market_type, timeframe)
                    results.append({"Pair": sym, **{k:v for k,v in r.items() if k != "Candles"}})
                except Exception:
                    pass
                progress.progress((i+1)/max(1,len(symbols)))
                status.caption(f"Checked {i+1} of {len(symbols)} pairs")
            if results:
                st.dataframe(pd.DataFrame(results), use_container_width=True, hide_index=True)
            else:
                st.info("No results. Try another exchange or timeframe.")
        except Exception as e:
            st.error(f"Could not load this market: {e}")
with tab2:
    pair = st.text_input("Trading pair", "BTC/USDT")
    if st.button("Analyse pair"):
        try:
            r = analyse(exchange, pair, market_type, timeframe)
            c1,c2,c3 = st.columns(3)
            c1.metric("Signal", r["Signal"])
            c2.metric("Last / entry", f'{r["Last / Entry"]:.8g}')
            c3.metric("RSI", f'{r["RSI"]:.1f}')
            st.write({k:v for k,v in r.items() if k != "Candles"})
            chart = r["Candles"].copy()
            chart["time"] = pd.to_datetime(chart["time"], unit="ms")
            st.line_chart(chart.set_index("time")["close"])
        except Exception as e:
            st.error(f"Analysis failed: {e}")

st.divider()
st.caption("Educational technical-indicator output only. Signals are not predictions or guarantees. Fees, liquidity, slippage and volatility affect results. This app does not place trades.")
