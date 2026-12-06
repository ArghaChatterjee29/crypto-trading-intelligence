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
# CTI V4 — mobile-first exchange-style dashboard + paper portfolio
# ---------------------------------------------------------------------
st.markdown("""
<style>
  .block-container {max-width: 1120px; padding-top: 1rem; padding-bottom: 3rem;}
  [data-testid="stMetric"] {background:#17191f;border:1px solid #30343d;
    padding:12px 14px;border-radius:14px;}
  [data-testid="stMetricLabel"] {color:#aeb4c0;font-size:.82rem;}
  [data-testid="stMetricValue"] {font-size:clamp(1.1rem,4vw,1.8rem);}
  div.stButton > button[kind="primary"] {border-radius:12px;min-height:2.9rem;
    font-weight:650;background:#d94b5b;border-color:#d94b5b;}
  div[data-testid="stTabs"] button {font-weight:650;}
  .cti-brand {font-size:1.75rem;font-weight:850;letter-spacing:-.04em;margin:0;}
  .cti-sub {color:#9da3af;font-size:.88rem;margin-top:.1rem;}
  .cti-card {background:#17191f;border:1px solid #30343d;border-radius:16px;
    padding:16px;margin:.35rem 0 .8rem 0;}
  .cti-price {font-size:clamp(2rem,7vw,3.2rem);font-weight:800;letter-spacing:-.04em;}
  .cti-green {color:#27c58b;font-weight:700;}
  .cti-red {color:#f06b78;font-weight:700;}
  @media(max-width:640px){
    .block-container{padding-left:.75rem;padding-right:.75rem;}
    [data-testid="stMetric"]{padding:9px 10px;}
    [data-testid="stMetricValue"]{font-size:1.12rem;}
  }
</style>
""", unsafe_allow_html=True)

st.markdown('<div class="cti-brand">📈 CTI <span style="color:#d94b5b">CoinSwitch Intelligence</span></div>', unsafe_allow_html=True)
st.markdown('<div class="cti-sub">Market overview · Technical analysis · Liquidity · Paper portfolio</div>', unsafe_allow_html=True)

with st.sidebar:
    st.header("⚙️ Market settings")
    pair_label = st.selectbox("Trading pair", list(PAIRS.keys()))
    listen = st.select_slider("Refresh listening window", options=[20, 45, 75, 120], value=75,
                              format_func=lambda x: f"{x} seconds")
    fib_lookback = st.select_slider("Fibonacci lookback", options=[30, 50, 100, 150, 180], value=100)
    st.markdown("---")
    st.markdown("**Trading style:** Intraday + Swing")
    st.markdown("**Risk profile:** Moderate")
    st.success("Public CoinSwitch data only")
    st.warning("Paper trading only · No live orders")

pair = PAIRS[pair_label]
currency = "₹" if pair.endswith(",INR") else "$"
base_asset = pair.split(",")[0]

def money(value, cur=currency):
    try:
        if value is None or pd.isna(value):
            return "—"
        return f"{cur}{float(value):,.2f}"
    except (TypeError, ValueError):
        return "—"

def compact(value):
    try:
        v = float(value)
        if abs(v) >= 1e9: return f"{v/1e9:.2f}B"
        if abs(v) >= 1e6: return f"{v/1e6:.2f}M"
        if abs(v) >= 1e3: return f"{v/1e3:.2f}K"
        return f"{v:.4g}"
    except (TypeError, ValueError):
        return "—"

tab_home, tab_chart, tab_liq, tab_portfolio, tab_guide = st.tabs(
    ["🏠 Home", "📊 Chart & analysis", "🌊 Liquidity", "💼 Paper portfolio", "ℹ️ Guide"]
)

live = st.session_state.get("cti_live")
if st.session_state.get("cti_pair") != pair_label:
    live = None
raw = st.session_state.get("cti_store", []) if st.session_state.get("cti_store_pair") == pair_label else []
frame = candles_to_frame(raw)
df = add_indicators(frame) if not frame.empty else pd.DataFrame()
fib = fib_levels(frame, fib_lookback) if not frame.empty else None
trend = trendline_info(frame) if not frame.empty else None
book = live.get("book") if live else None
liq = liquidity_metrics(book)

# Use midpoint for the headline quote; it is a displayed order-book estimate,
# not a last-traded price. Prefer the latest received trade when available.
latest_trade_price = None
if live and live.get("trades"):
    latest_trade_price = fnum(live["trades"][-1].get("p"))
market_price = latest_trade_price or (liq["midpoint"] if liq else None)
if market_price is None and not df.empty:
    market_price = float(df.iloc[-1]["close"])

with tab_home:
    st.markdown(f"### {pair_label}  ·  Spot")
    st.caption(f"{base_asset} market · Quote currency: {'INR' if currency == '₹' else 'USDT'}")

    c_refresh, c_state = st.columns([1.15, 1])
    with c_refresh:
        do_fetch = st.button("↻  Refresh market", type="primary", use_container_width=True)
    with c_state:
        if live and live.get("connected"):
            st.success("CoinSwitch connected")
        else:
            st.info("Refresh to connect")

    if do_fetch:
        with st.spinner(f"Receiving public market data for up to {listen} seconds…"):
            try:
                result = connect_coinswitch(pair, listen)
                st.session_state["cti_live"] = result
                st.session_state["cti_pair"] = pair_label
                st.session_state["cti_checked"] = datetime.now(timezone.utc).strftime("%d %b %Y · %H:%M:%S UTC")
                if st.session_state.get("cti_store_pair") != pair_label:
                    st.session_state["cti_store"] = []
                    st.session_state["cti_store_pair"] = pair_label
                stored = st.session_state.get("cti_store", [])
                incoming = list(result.get("candles", []))
                known_times = {str(x.get("end_time")) for x in incoming}
                incoming.extend(x for x in trades_to_candles(result.get("trades", []))
                                if str(x.get("end_time")) not in known_times)
                indexed = {str(x.get("end_time")): x for x in stored}
                for candle in incoming:
                    key = str(candle.get("end_time"))
                    if key and (key not in indexed or candle.get("source") is None
                                or indexed[key].get("source") == "trade-aggregated"):
                        indexed[key] = candle
                st.session_state["cti_store"] = sorted(
                    indexed.values(), key=lambda x: int(x.get("end_time", 0))
                )[-5000:]
                st.rerun()
            except Exception as exc:
                st.error(f"Market refresh failed: {type(exc).__name__}: {exc}")

    # Refresh references after a Streamlit interaction.
    live = st.session_state.get("cti_live")
    if st.session_state.get("cti_pair") != pair_label:
        live = None
    book = live.get("book") if live else None
    liq = liquidity_metrics(book)
    trades = live.get("trades", []) if live else []
    latest_trade_price = fnum(trades[-1].get("p")) if trades else None
    market_price = latest_trade_price or (liq["midpoint"] if liq else None)
    if market_price is None and not df.empty:
        market_price = float(df.iloc[-1]["close"])

    st.markdown('<div class="cti-card">', unsafe_allow_html=True)
    st.caption("LATEST AVAILABLE MARKET PRICE")
    st.markdown(f'<div class="cti-price">{money(market_price) if market_price is not None else "Waiting for data"}</div>',
                unsafe_allow_html=True)
    if latest_trade_price is not None:
        st.caption("Based on the latest public trade received.")
    elif liq:
        st.caption("Estimated mid-market price: average of the best visible buy and sell quotes.")
    else:
        st.caption("Refresh the market to receive a public trade or order-book quote.")
    st.markdown('</div>', unsafe_allow_html=True)

    m1,m2,m3 = st.columns(3)
    m1.metric("Best buy offer", money(liq["best_bid"]) if liq else "—")
    m2.metric("Best sell offer", money(liq["best_ask"]) if liq else "—")
    m3.metric("Spread", f"{liq['spread_pct']:.3f}%" if liq and liq["spread_pct"] is not None else "—")
    st.caption("24-hour percentage change is not displayed because this public feed session does not provide a verified 24-hour reference price.")

    if live:
        st.caption(f"Last refresh: {st.session_state.get('cti_checked', '—')}")
        if live.get("connected"):
            st.success("Market data connection established.")
        else:
            st.error("Could not establish the CoinSwitch namespace connection.")
        if liq:
            st.success("Order-book snapshot received.")
        else:
            st.warning("No usable order-book snapshot in this refresh.")
        count = len(st.session_state.get("cti_store", []))
        t1,t2 = st.columns(2)
        t1.metric("Candles collected", count)
        t2.metric("Trades in latest refresh", len(trades))
        if trades:
            st.info("Trade updates received. CTI may aggregate them into provisional 1-minute candles.")
        elif not live.get("candles"):
            st.warning("No trade/candle update arrived during this listening window. Quiet periods are normal.")
        if live.get("errors"):
            with st.expander("Connection details"):
                st.write(" · ".join(live["errors"]))
    else:
        st.info("Choose a market in settings and tap **Refresh market** to load CoinSwitch public data.")

    st.markdown("#### Market pulse")
    if not df.empty:
        last = df.iloc[-1]
        prev = df.iloc[-2] if len(df) > 1 else last
        change_pct = ((float(last["close"])/float(prev["close"]))-1)*100 if float(prev["close"]) else 0
        x1,x2,x3 = st.columns(3)
        x1.metric("Last candle close", money(last["close"]), f"{change_pct:+.2f}% vs prior candle")
        x2.metric("RSI momentum", f"{last['RSI 14']:.1f}" if pd.notna(last["RSI 14"]) else "Building")
        x3.metric("Relative volume", f"{last['Relative Volume']:.2f}x" if pd.notna(last["Relative Volume"]) else "Building")
    else:
        st.caption("Technical indicators need a larger candle sample. One or two candles are not enough for reliable analysis.")

    if liq:
        st.markdown("#### Buy-side vs sell-side interest")
        buy_share = liq["bid_depth"]/liq["total_depth"]*100 if liq["total_depth"] else 50
        st.progress(int(max(0,min(100,round(buy_share)))),
                    text=f"Visible buy-side {buy_share:.1f}%  ·  sell-side {100-buy_share:.1f}%")
        if liq["imbalance_pct"] > 10:
            st.markdown('<span class="cti-green">More visible buy-side depth in this snapshot.</span>', unsafe_allow_html=True)
        elif liq["imbalance_pct"] < -10:
            st.markdown('<span class="cti-red">More visible sell-side depth in this snapshot.</span>', unsafe_allow_html=True)
        else:
            st.caption("Visible buy and sell depth are relatively balanced.")
        st.caption("Order-book depth is not a guaranteed signal; orders can be cancelled or changed.")

with tab_chart:
    st.subheader("Chart & technical analysis")
    st.caption(f"{pair_label} · Observed session data · Educational indicators")
    if df.empty:
        st.info("No candle history yet. Refresh the market and keep CTI open while trade/candle updates arrive.")
    else:
        last = df.iloc[-1]
        k1,k2,k3,k4 = st.columns(4)
        k1.metric("Latest close", money(last["close"]))
        k2.metric("RSI (14)", f"{last['RSI 14']:.1f}" if pd.notna(last["RSI 14"]) else "—")
        k3.metric("MACD", f"{last['MACD']:.5g}" if pd.notna(last["MACD"]) else "—")
        k4.metric("Volume vs avg.", f"{last['Relative Volume']:.2f}x" if pd.notna(last["Relative Volume"]) else "—")
        st.plotly_chart(make_price_chart(df, fib, trend), use_container_width=True,
                        config={"displayModeBar": False})
        if fib:
            st.markdown("#### Fibonacci retracement")
            st.caption(f"{fib['direction']} · High {money(fib['high'])} · Low {money(fib['low'])}")
            st.dataframe(pd.DataFrame([
                {"Level": label, "Reference price": money(value)}
                for label,value in fib["levels"].items()
            ]), use_container_width=True, hide_index=True)
        if trend:
            p1,p2 = st.columns(2)
            p1.metric("Confirmed swing highs", len(trend["highs"]))
            p2.metric("Confirmed swing lows", len(trend["lows"]))
            st.caption("Trendlines use confirmed pivot highs/lows; the latest candles may not yet form confirmed pivots.")
        st.markdown("#### Volume")
        v1,v2,v3 = st.columns(3)
        v1.metric("Latest volume", compact(last["volume"]))
        v2.metric("20-candle average", compact(last["Volume SMA 20"]) if pd.notna(last["Volume SMA 20"]) else "—")
        v3.metric("OBV", compact(last["OBV"]))
        st.line_chart(df[["volume","Volume SMA 20"]].tail(100), height=220)

        st.markdown("#### CTI analysis")
        setup = make_setup(df)
        if setup["signal"] == "PAPER BUY":
            st.success("Potential bullish alignment · PAPER BUY")
        elif setup["signal"] == "PAPER SELL":
            st.warning("Potential bearish alignment · PAPER SELL")
        else:
            st.info("WAIT · Conditions are not sufficiently aligned")
        st.write(setup["reason"])
        if "entry" in setup:
            q1,q2,q3 = st.columns(3)
            q1.metric("Entry reference", money(setup["entry"]))
            q2.metric("Stop-loss reference", money(setup["stop"]))
            q3.metric("Target 1", money(setup["targets"][0]))
            q4,q5 = st.columns(2)
            q4.metric("Target 2", money(setup["targets"][1]))
            q5.metric("Target 3", money(setup["targets"][2]))
        st.caption("Paper analysis only. CTI does not place orders or guarantee outcomes.")

with tab_liq:
    st.subheader("Liquidity made simple")
    st.caption("A visual summary of visible orders waiting to buy and sell.")
    if not liq:
        st.info("Refresh the market on Home to receive an order-book snapshot.")
    else:
        z1,z2 = st.columns(2)
        z1.metric("Best visible buy price", money(liq["best_bid"]))
        z2.metric("Best visible sell price", money(liq["best_ask"]))
        z1,z2,z3 = st.columns(3)
        z1.metric("Spread", money(liq["spread"]))
        z2.metric("Spread %", f"{liq['spread_pct']:.4f}%" if liq["spread_pct"] is not None else "—")
        z3.metric("Mid-market", money(liq["midpoint"]))
        buy_share = liq["bid_depth"]/liq["total_depth"]*100 if liq["total_depth"] else 50
        st.markdown("#### Visible order-book balance")
        st.progress(int(max(0,min(100,round(buy_share)))),
                    text=f"Buy-side {buy_share:.1f}%  |  Sell-side {100-buy_share:.1f}%")
        a,b = st.columns(2)
        a.metric("Buy-side value · top 20 levels", money(liq["bid_depth"]))
        b.metric("Sell-side value · top 20 levels", money(liq["ask_depth"]))
        if liq["imbalance_pct"] > 10:
            st.success(f"Buy-side depth is heavier by {liq['imbalance_pct']:.1f}% in this snapshot.")
        elif liq["imbalance_pct"] < -10:
            st.warning(f"Sell-side depth is heavier by {abs(liq['imbalance_pct']):.1f}% in this snapshot.")
        else:
            st.info("The visible order book is relatively balanced.")
        with st.expander("What do these numbers mean?"):
            st.markdown("""
            - **Buy-side:** visible limit orders waiting to buy.
            - **Sell-side:** visible limit orders waiting to sell.
            - **Spread:** difference between best sell and best buy price.
            - **Depth imbalance:** compares the value of visible orders on both sides.

            Large visible orders can be cancelled. These figures are snapshots, not guaranteed liquidity.
            """)
        with st.expander("Advanced: raw order-book rows"):
            left,right = st.columns(2)
            with left:
                st.write("Buy orders (bids)")
                st.dataframe(pd.DataFrame(
                    [{"Price":money(px),"Quantity":qty} for px,qty in liq["bid_rows"]]
                ), use_container_width=True, hide_index=True)
            with right:
                st.write("Sell orders (asks)")
                st.dataframe(pd.DataFrame(
                    [{"Price":money(px),"Quantity":qty} for px,qty in liq["ask_rows"]]
                ), use_container_width=True, hide_index=True)

with tab_portfolio:
    st.subheader("Paper portfolio")
    st.caption("Practice tracking positions without connecting an API or placing real orders.")
    if "cti_paper_positions" not in st.session_state:
        st.session_state["cti_paper_positions"] = []
    positions = st.session_state["cti_paper_positions"]

    with st.form("cti_add_paper_position", clear_on_submit=True):
        st.markdown("**Add a practice position**")
        f1,f2 = st.columns(2)
        with f1:
            paper_pair = st.selectbox("Pair", list(PAIRS.keys()), index=list(PAIRS.keys()).index(pair_label), key="paper_pair")
            side = st.selectbox("Direction", ["BUY / Long", "SELL / Short"])
            quantity = st.number_input("Quantity (coin units)", min_value=0.0, value=0.001, step=0.001, format="%.8f")
        with f2:
            entry_price = st.number_input("Entry price", min_value=0.0, value=float(market_price or 0), step=1.0, format="%.8f")
            stop_price = st.number_input("Stop-loss (optional)", min_value=0.0, value=0.0, step=1.0, format="%.8f")
            target_price = st.number_input("Target (optional)", min_value=0.0, value=0.0, step=1.0, format="%.8f")
        submitted = st.form_submit_button("＋ Add paper position", type="primary", use_container_width=True)
        if submitted:
            if quantity <= 0 or entry_price <= 0:
                st.error("Enter a quantity and entry price greater than zero.")
            else:
                positions.append({
                    "pair": paper_pair, "side": side, "quantity": float(quantity),
                    "entry": float(entry_price), "stop": float(stop_price) if stop_price > 0 else None,
                    "target": float(target_price) if target_price > 0 else None,
                    "created": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                    "status": "OPEN"
                })
                st.session_state["cti_paper_positions"] = positions
                st.success("Paper position added.")
                st.rerun()

    open_positions = [x for x in positions if x["status"] == "OPEN"]
    closed_positions = [x for x in positions if x["status"] == "CLOSED"]
    unrealized = 0.0
    rows = []
    for pos in open_positions:
        mark = market_price if pos["pair"] == pair_label and market_price is not None else pos["entry"]
        direction = 1 if pos["side"] == "BUY / Long" else -1
        pnl = (float(mark)-pos["entry"])*pos["quantity"]*direction
        unrealized += pnl
        rows.append({
            "Pair":pos["pair"],"Side":pos["side"],"Qty":pos["quantity"],
            "Entry":money(pos["entry"], "₹" if PAIRS[pos["pair"]].endswith(",INR") else "$"),
            "Mark":money(mark, "₹" if PAIRS[pos["pair"]].endswith(",INR") else "$"),
            "Unrealized P/L":money(pnl, "₹" if PAIRS[pos["pair"]].endswith(",INR") else "$"),
            "Status":pos["status"]
        })
    a,b,c = st.columns(3)
    a.metric("Open positions", len(open_positions))
    b.metric("Closed positions", len(closed_positions))
    b_currency = "₹" if pair.endswith(",INR") else "$"
    c.metric("Unrealized P/L · selected pair quote", f"{b_currency}{unrealized:,.2f}" if all(x["pair"] == pair_label for x in open_positions) else "See position rows")
    if rows:
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        close_options = [f"{i+1}. {x['pair']} · {x['side']} · {x['created']}" for i,x in enumerate(positions) if x["status"]=="OPEN"]
        selected_close = st.selectbox("Select a position to close", close_options)
        if st.button("Close selected paper position"):
            open_indexes = [i for i,x in enumerate(positions) if x["status"]=="OPEN"]
            selected_index = open_indexes[close_options.index(selected_close)]
            positions[selected_index]["status"] = "CLOSED"
            positions[selected_index]["closed"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            positions[selected_index]["exit"] = market_price if positions[selected_index]["pair"] == pair_label else positions[selected_index]["entry"]
            st.session_state["cti_paper_positions"] = positions
            st.rerun()
    else:
        st.info("Your paper portfolio is empty. Add a practice position above.")
    if closed_positions:
        with st.expander("Closed paper positions"):
            st.dataframe(pd.DataFrame([{
                "Pair":x["pair"],"Side":x["side"],"Quantity":x["quantity"],
                "Entry":x["entry"],"Exit":x.get("exit",x["entry"]),
                "Closed":x.get("closed","")
            } for x in closed_positions]), use_container_width=True, hide_index=True)
    st.caption("Paper portfolio data is stored in this Streamlit session only and may reset when the app restarts. It is not linked to your CoinSwitch balance.")

with tab_guide:
    st.subheader("CTI user guide")
    st.markdown("""
    **Home:** choose a pair and refresh. The large headline is the latest received trade price when available; otherwise it is the order-book midpoint estimate.

    **Chart & analysis:** view candlesticks, Fibonacci retracement, trendlines, EMA, RSI, MACD and volume. Wait for sufficient candles before interpreting indicators.

    **Liquidity:** see buyer/seller depth as a simple visual balance. Advanced raw order-book rows are optional.

    **Paper portfolio:** record practice BUY/Long or SELL/Short positions, review indicative P/L and close practice positions. It does not affect your CoinSwitch account.

    **Data limitations**
    - This build uses CoinSwitch public Spot market streams. No API key is needed.
    - 24-hour price change is intentionally omitted until a verified 24-hour reference is available.
    - Candle history is collected during the active app session; it is not a persistent historical database.
    - 4-hour and daily swing analysis requires reliable historical backfill and is not claimed as complete.
    - Order-book values can change or be cancelled rapidly.
    """)
    st.warning("Never enter API keys, passwords or recovery codes into CTI. Live order execution is disabled.")

st.divider()
st.caption("CTI V4 · CoinSwitch public Spot data · INR-first · Intraday + Swing · Moderate risk · Paper only")
