import time
from datetime import datetime, timezone

import pandas as pd
import plotly.graph_objects as go
import socketio
import streamlit as st

st.set_page_config(page_title="CTI | Crypto Trading Intelligence", page_icon="📈", layout="wide")

PAIRS = {
    "BTC / INR": "BTC,INR", "ETH / INR": "ETH,INR", "XRP / INR": "XRP,INR",
    "SOL / INR": "SOL,INR", "ADA / INR": "ADA,INR", "DOGE / INR": "DOGE,INR",
    "BTC / USDT": "BTC,USDT", "ETH / USDT": "ETH,USDT",
    "XRP / USDT": "XRP,USDT", "SOL / USDT": "SOL,USDT",
}
FIB_RATIOS = [0.0, 0.236, 0.382, 0.5, 0.618, 0.786, 1.0]

def fnum(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None

def connect_coinswitch(pair: str, listen_seconds: int):
    """CoinSwitch PRO public Spot Socket.IO feed."""
    client = socketio.Client(reconnection=False, logger=False, engineio_logger=False)
    result = {"connected": False, "book": None, "candles": [], "trades": [], "acks": [], "errors": []}
    namespace = "/coinswitchx"

    @client.on("FETCH_CANDLESTICK_CS_PRO", namespace=namespace)
    def candle_event(payload):
        if isinstance(payload, dict):
            if "success" in payload:
                result["acks"].append({"stream": "candlestick", "data": payload})
            elif payload.get("o") is not None and payload.get("c") is not None:
                result["candles"].append(payload)

    @client.on("FETCH_ORDER_BOOK_CS_PRO", namespace=namespace)
    def book_event(payload):
        if isinstance(payload, dict):
            if "success" in payload:
                result["acks"].append({"stream": "order-book", "data": payload})
            elif "bids" in payload or "asks" in payload:
                result["book"] = payload

    @client.on("FETCH_TRADES_CS_PRO", namespace=namespace)
    def trade_event(payload):
        if isinstance(payload, dict):
            if "success" in payload:
                result["acks"].append({"stream": "trades", "data": payload})
            elif payload.get("p") is not None and payload.get("q") is not None:
                result["trades"].append(payload)

    @client.event(namespace=namespace)
    def connect():
        result["connected"] = True
        client.emit("FETCH_CANDLESTICK_CS_PRO", {"event": "subscribe", "pair": pair}, namespace=namespace)
        client.emit("FETCH_ORDER_BOOK_CS_PRO", {"event": "subscribe", "pair": pair}, namespace=namespace)
        client.emit("FETCH_TRADES_CS_PRO", {"event": "subscribe", "pair": pair}, namespace=namespace)

    @client.event(namespace=namespace)
    def connect_error(data):
        result["errors"].append(str(data))

    try:
        client.connect(
            "https://ws.coinswitch.co",
            namespaces=[namespace],
            transports=["websocket"],
            socketio_path="/pro/realtime-rates-socket/spot/coinswitchx",
            wait=True,
            wait_timeout=20,
        )
        deadline = time.time() + listen_seconds
        while time.time() < deadline:
            if result["book"] is not None and (result["candles"] or result["trades"]):
                break
            time.sleep(0.2)
    finally:
        if client.connected:
            client.disconnect()
    return result

def trades_to_candles(trades):
    """Build provisional 1-minute OHLCV bars from public trade prints."""
    buckets = {}
    for trade in trades:
        try:
            stamp = int(trade["E"])
            price = float(trade["p"])
            quantity = float(trade["q"])
            if price <= 0 or quantity < 0:
                continue
            minute_start = (stamp // 60000) * 60000
            bar = buckets.get(minute_start)
            if bar is None:
                buckets[minute_start] = {
                    "end_time": str(minute_start + 60000),
                    "o": price, "h": price, "l": price, "c": price,
                    "volume": quantity, "source": "trade-aggregated"
                }
            else:
                bar["h"] = max(bar["h"], price)
                bar["l"] = min(bar["l"], price)
                bar["c"] = price
                bar["volume"] += quantity
        except (KeyError, TypeError, ValueError):
            continue
    return list(buckets.values())


def candles_to_frame(raw):
    rows = []
    for item in raw:
        try:
            stamp = int(item.get("end_time"))
            rows.append({
                "time": pd.to_datetime(stamp, unit="ms", utc=True),
                "open": float(item["o"]), "high": float(item["h"]),
                "low": float(item["l"]), "close": float(item["c"]),
                "volume": float(item.get("volume", 0) or 0),
            })
        except (TypeError, ValueError, KeyError):
            continue
    if not rows:
        return pd.DataFrame()
    frame = pd.DataFrame(rows).drop_duplicates("time").sort_values("time")
    return frame.set_index("time")

def add_indicators(frame):
    df = frame.copy()
    if df.empty:
        return df

    # Trend and momentum
    for period in (9, 21, 50, 200):
        df[f"EMA {period}"] = df["close"].ewm(span=period, adjust=False).mean()

    change = df["close"].diff()
    gains = change.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    losses = (-change.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    rs = gains / losses.replace(0, float("nan"))
    df["RSI 14"] = 100 - (100 / (1 + rs))

    fast = df["close"].ewm(span=12, adjust=False).mean()
    slow = df["close"].ewm(span=26, adjust=False).mean()
    df["MACD"] = fast - slow
    df["MACD signal"] = df["MACD"].ewm(span=9, adjust=False).mean()
    df["MACD histogram"] = df["MACD"] - df["MACD signal"]

    prev_close = df["close"].shift(1)
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - prev_close).abs(),
        (df["low"] - prev_close).abs()
    ], axis=1).max(axis=1)
    df["ATR 14"] = tr.ewm(alpha=1/14, adjust=False).mean()

    # Volume intelligence
    df["Volume SMA 20"] = df["volume"].rolling(20, min_periods=5).mean()
    df["Relative Volume"] = df["volume"] / df["Volume SMA 20"].replace(0, float("nan"))
    direction = df["close"].diff().fillna(0).apply(lambda x: 1 if x > 0 else (-1 if x < 0 else 0))
    df["OBV"] = (direction * df["volume"]).cumsum()
    df["OBV EMA 20"] = df["OBV"].ewm(span=20, adjust=False).mean()
    typical = (df["high"] + df["low"] + df["close"]) / 3
    cumulative_volume = df["volume"].cumsum().replace(0, float("nan"))
    df["VWAP session"] = (typical * df["volume"]).cumsum() / cumulative_volume
    return df

def resample_frame(frame, minutes):
    if frame.empty:
        return frame
    return frame.resample(f"{minutes}min", label="right", closed="right").agg({
        "open": "first", "high": "max", "low": "min",
        "close": "last", "volume": "sum"
    }).dropna()

def fib_levels(frame, lookback=100):
    if len(frame) < 5:
        return None
    recent = frame.tail(lookback)
    high = float(recent["high"].max())
    low = float(recent["low"].min())
    if high <= low:
        return None
    # Determine direction from which extreme occurred most recently.
    high_time = recent["high"].idxmax()
    low_time = recent["low"].idxmin()
    up_swing = low_time < high_time
    span = high - low
    if up_swing:
        levels = {f"{r*100:.1f}%": high - span*r for r in FIB_RATIOS}
        direction = "Upswing (low → high)"
    else:
        levels = {f"{r*100:.1f}%": low + span*r for r in FIB_RATIOS}
        direction = "Downswing (high → low)"
    return {"high": high, "low": low, "direction": direction, "levels": levels,
            "high_time": high_time, "low_time": low_time}

def pivot_points(series, left=3, right=3, mode="high"):
    vals = series.tolist()
    found = []
    for i in range(left, len(vals)-right):
        window = vals[i-left:i+right+1]
        current = vals[i]
        if mode == "high" and current == max(window) and window.count(current) == 1:
            found.append((i, float(current)))
        if mode == "low" and current == min(window) and window.count(current) == 1:
            found.append((i, float(current)))
    return found

def trendline_info(frame):
    if len(frame) < 10:
        return None
    recent = frame.tail(180).copy()
    highs = pivot_points(recent["high"], mode="high")
    lows = pivot_points(recent["low"], mode="low")
    info = {"highs": highs, "lows": lows, "resistance": None, "support": None}
    if len(highs) >= 2:
        x1, y1 = highs[-2]
        x2, y2 = highs[-1]
        slope = (y2-y1)/(x2-x1) if x2 != x1 else 0
        info["resistance"] = {"slope_per_bar": slope, "last_pivots": (x1,y1,x2,y2)}
    if len(lows) >= 2:
        x1, y1 = lows[-2]
        x2, y2 = lows[-1]
        slope = (y2-y1)/(x2-x1) if x2 != x1 else 0
        info["support"] = {"slope_per_bar": slope, "last_pivots": (x1,y1,x2,y2)}
    return info

def liquidity_metrics(book):
    if not book:
        return None
    bids = book.get("bids") or []
    asks = book.get("asks") or []
    if not bids or not asks:
        return None
    bid_rows, ask_rows = [], []
    for row in bids[:20]:
        try:
            bid_rows.append((float(row[0]), float(row[1])))
        except (TypeError, ValueError, IndexError):
            pass
    for row in asks[:20]:
        try:
            ask_rows.append((float(row[0]), float(row[1])))
        except (TypeError, ValueError, IndexError):
            pass
    if not bid_rows or not ask_rows:
        return None
    best_bid, best_ask = bid_rows[0][0], ask_rows[0][0]
    midpoint = (best_bid + best_ask) / 2
    spread = best_ask - best_bid
    spread_pct = (spread / midpoint * 100) if midpoint else None
    bid_depth = sum(price*qty for price, qty in bid_rows)
    ask_depth = sum(price*qty for price, qty in ask_rows)
    total_depth = bid_depth + ask_depth
    imbalance = ((bid_depth-ask_depth)/total_depth*100) if total_depth else 0
    return {
        "best_bid": best_bid, "best_ask": best_ask, "midpoint": midpoint,
        "spread": spread, "spread_pct": spread_pct,
        "bid_depth": bid_depth, "ask_depth": ask_depth,
        "total_depth": total_depth, "imbalance_pct": imbalance,
        "bid_rows": bid_rows, "ask_rows": ask_rows,
    }

def make_setup(df):
    if len(df) < 30:
        return {"signal": "WAIT", "reason": "Collect at least 30 candles before evaluating a setup."}
    last = df.iloc[-1]
    needed = ["EMA 9", "EMA 21", "RSI 14", "MACD", "MACD signal", "ATR 14"]
    if any(pd.isna(last[k]) for k in needed):
        return {"signal": "WAIT", "reason": "Indicator history is insufficient."}
    long_ok = last["EMA 9"] > last["EMA 21"] and last["MACD"] > last["MACD signal"] and 50 <= last["RSI 14"] <= 68
    short_ok = last["EMA 9"] < last["EMA 21"] and last["MACD"] < last["MACD signal"] and 32 <= last["RSI 14"] <= 50
    if not (long_ok or short_ok):
        return {"signal": "WAIT", "reason": "EMA, MACD and RSI are not aligned. Moderate-risk filter avoids forcing a trade."}
    entry, atr = float(last["close"]), float(last["ATR 14"])
    if atr <= 0:
        return {"signal": "WAIT", "reason": "ATR is not valid."}
    distance = 1.5 * atr
    if long_ok:
        stop = entry-distance
        targets = [entry+distance, entry+2*distance, entry+3*distance]
        side = "PAPER BUY"
    else:
        stop = entry+distance
        targets = [entry-distance, entry-2*distance, entry-3*distance]
        side = "PAPER SELL"
    return {"signal": side, "entry": entry, "stop": stop, "targets": targets,
            "reason": "EMA 9/21, MACD and RSI align. Stop and targets are illustrative ATR-based levels."}

def make_price_chart(df, fib=None, trends=None):
    plot = df.tail(180).copy()
    fig = go.Figure()
    fig.add_trace(go.Candlestick(
        x=plot.index, open=plot["open"], high=plot["high"], low=plot["low"], close=plot["close"],
        name="Price"
    ))
    for col in ["EMA 9", "EMA 21", "EMA 50"]:
        if col in plot:
            fig.add_trace(go.Scatter(x=plot.index, y=plot[col], mode="lines", name=col))
    if fib:
        for label, price in fib["levels"].items():
            fig.add_hline(y=price, line_dash="dot", annotation_text=f"Fib {label}: {price:,.6g}")
    if trends:
        n = len(plot)
        for key, name in [("support", "Support trendline"), ("resistance", "Resistance trendline")]:
            line = trends.get(key)
            if line:
                x1,y1,x2,y2 = line["last_pivots"]
                xs = list(range(x1, n))
                ys = [y1 + line["slope_per_bar"]*(x-x1) for x in xs]
                if xs:
                    fig.add_trace(go.Scatter(x=[plot.index[x] for x in xs], y=ys,
                                             mode="lines", name=name, line={"dash":"dash"}))
    fig.update_layout(height=560, xaxis_rangeslider_visible=False, legend_orientation="h",
                      margin={"l":10,"r":10,"t":35,"b":10})
    return fig

# ---------------------------------------------------------------------
# CTI mobile-first interface: exchange-style market overview, simplified
# labels, visual liquidity and optional advanced details.
# ---------------------------------------------------------------------
st.markdown("""
<style>
  .block-container {max-width: 1180px; padding-top: 1.15rem; padding-bottom: 3rem;}
  [data-testid="stMetric"] {background: #17191f; border: 1px solid #2b2e36;
      padding: 13px 15px; border-radius: 14px;}
  [data-testid="stMetricLabel"] {color: #aeb4c0; font-size: .83rem;}
  [data-testid="stMetricValue"] {font-size: clamp(1.15rem, 4vw, 1.8rem);}
  div.stButton > button[kind="primary"] {border-radius: 12px; min-height: 3rem;
      font-weight: 650; background: #d94b5b; border-color: #d94b5b;}
  div[data-testid="stTabs"] button {font-weight: 600;}
  .cti-muted {color: #9da3af; font-size: .88rem;}
  .cti-card {background:#17191f;border:1px solid #2b2e36;border-radius:14px;
      padding:15px 17px;margin:.25rem 0 .8rem 0;}
  .cti-positive {color:#25c58a;font-weight:700;}
  .cti-negative {color:#f06b78;font-weight:700;}
  .cti-brand {font-size:1.7rem;font-weight:800;letter-spacing:-.04em;margin-bottom:0;}
  @media (max-width: 640px) {
    .block-container {padding-left: .8rem; padding-right: .8rem;}
    [data-testid="stMetric"] {padding: 10px 11px;}
    [data-testid="stMetricValue"] {font-size: 1.15rem;}
  }
</style>
""", unsafe_allow_html=True)

st.markdown('<div class="cti-brand">📈 CTI <span style="color:#d94b5b">CoinSwitch Intelligence</span></div>', unsafe_allow_html=True)
st.caption("Simple market view · Technical analysis · Moderate risk · Paper analysis only")

with st.sidebar:
    st.header("⚙️ Market settings")
    pair_label = st.selectbox("Trading pair", list(PAIRS.keys()))
    listen = st.select_slider("Data listening time", options=[20, 45, 75, 120], value=75,
                              format_func=lambda x: f"{x} seconds")
    fib_lookback = st.select_slider("Fibonacci range", options=[50, 100, 150, 180], value=100)
    st.markdown("---")
    st.markdown("**Approach:** Intraday + Swing")
    st.markdown("**Risk:** Moderate")
    st.success("Public market data only")
    st.warning("No live orders or API secrets")

pair = PAIRS[pair_label]
currency = "₹" if pair.endswith(",INR") else "$"
base_asset = pair.split(",")[0]

def money(value, cur=currency):
    if value is None:
        return "—"
    try:
        return f"{cur}{float(value):,.2f}"
    except (TypeError, ValueError):
        return "—"

def short_num(value):
    try:
        value=float(value)
        if abs(value)>=1_000_000_000: return f"{value/1_000_000_000:.2f}B"
        if abs(value)>=1_000_000: return f"{value/1_000_000:.2f}M"
        if abs(value)>=1_000: return f"{value/1_000:.2f}K"
        return f"{value:.4g}"
    except (TypeError, ValueError):
        return "—"

tab_home, tab_chart, tab_liquidity, tab_learn = st.tabs(
    ["🏠 Overview", "📊 Chart & signals", "🌊 Liquidity", "ℹ️ Guide"]
)

live = st.session_state.get("cti_live")
if st.session_state.get("cti_pair") != pair_label:
    live = None
raw = st.session_state.get("cti_store", []) if st.session_state.get("cti_store_pair") == pair_label else []
frame = candles_to_frame(raw)
df = add_indicators(frame) if not frame.empty else pd.DataFrame()
fib = fib_levels(frame, fib_lookback) if not frame.empty else None
trend = trendline_info(frame) if not frame.empty else None
current_book = live.get("book") if live else None
liq = liquidity_metrics(current_book)

with tab_home:
    st.markdown(f"### {pair_label}")
    st.caption(f"{base_asset} Spot market · Quote currency: {'INR' if currency == '₹' else 'USDT'}")

    fetch_col, status_col = st.columns([1.2, 1])
    with fetch_col:
        fetch = st.button("↻  Refresh market data", type="primary", use_container_width=True)
    with status_col:
        if live and live.get("connected"):
            st.success("Connected to CoinSwitch")
        else:
            st.info("Tap refresh to connect")

    if fetch:
        with st.spinner(f"Connecting to CoinSwitch for up to {listen} seconds…"):
            try:
                result = connect_coinswitch(pair, listen)
                st.session_state["cti_live"] = result
                st.session_state["cti_pair"] = pair_label
                st.session_state["cti_checked"] = datetime.now(timezone.utc).strftime("%d %b %Y, %H:%M:%S UTC")
                if st.session_state.get("cti_store_pair") != pair_label:
                    st.session_state["cti_store"] = []
                    st.session_state["cti_store_pair"] = pair_label
                store = st.session_state.get("cti_store", [])
                incoming = list(result.get("candles", []))
                actual_end_times = {str(x.get("end_time")) for x in incoming}
                derived = trades_to_candles(result.get("trades", []))
                incoming.extend(bar for bar in derived if str(bar.get("end_time")) not in actual_end_times)
                by_end_time = {str(x.get("end_time")): x for x in store}
                for candle in incoming:
                    key = str(candle.get("end_time"))
                    if key and (key not in by_end_time or candle.get("source") is None
                                or by_end_time[key].get("source") == "trade-aggregated"):
                        by_end_time[key] = candle
                st.session_state["cti_store"] = sorted(
                    by_end_time.values(), key=lambda x: int(x.get("end_time", 0))
                )[-5000:]
                st.rerun()
            except Exception as exc:
                st.error(f"Could not refresh market data: {type(exc).__name__}: {exc}")

    live = st.session_state.get("cti_live")
    if st.session_state.get("cti_pair") != pair_label:
        live = None
    current_book = live.get("book") if live else None
    liq = liquidity_metrics(current_book)
    if live:
        st.caption(f"Last refreshed: {st.session_state.get('cti_checked', '—')}")
        if live.get("connected"):
            st.success("Market data connection established.")
        else:
            st.error("Could not connect to the CoinSwitch market feed.")
        if liq:
            st.markdown("#### Current order-book prices")
            c1,c2,c3 = st.columns(3)
            c1.metric("Best buyer price", money(liq["best_bid"]))
            c2.metric("Best seller price", money(liq["best_ask"]))
            c3.metric("Mid-market price", money(liq["midpoint"]))
            st.caption("Best buyer = highest visible bid. Best seller = lowest visible ask. Mid-market = average of the two.")
        else:
            st.info("Order-book prices will appear after a valid snapshot arrives.")

        candle_count = len(st.session_state.get("cti_store", []))
        trade_count = len(live.get("trades", []))
        m1,m2 = st.columns(2)
        m1.metric("1-minute candles collected", candle_count)
        m2.metric("Trades received this refresh", trade_count)
        if live.get("candles"):
           
