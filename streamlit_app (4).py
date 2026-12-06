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

st.title("📈 CTI — Crypto Trading Intelligence")
st.caption("CoinSwitch PRO public Spot data • Intraday + Swing framework • Moderate risk • Paper analysis only")

with st.sidebar:
    st.header("CTI settings")
    pair_label = st.selectbox("CoinSwitch market", list(PAIRS.keys()))
    listen = st.select_slider("Listen window", options=[20, 45, 75, 120], value=75,
                              format_func=lambda x: f"{x} seconds")
    fib_lookback = st.select_slider("Fibonacci lookback", options=[50, 100, 150, 180], value=100)
    st.markdown("**Strategy:** Intraday + Swing")
    st.markdown("**Risk profile:** Moderate")
    st.success("Public WebSocket data — no API key required")
    st.warning("Paper analysis only. No live orders.")

pair = PAIRS[pair_label]
tab_market, tab_analysis, tab_liquidity, tab_guide = st.tabs(
    ["Live market", "Technical analysis", "Liquidity", "Roadmap"]
)

with tab_market:
    st.subheader("CoinSwitch Spot market feed")
    st.write(f"Selected market: **{pair_label}**")
    st.info("Press Fetch and keep this page open. Candles are trade-triggered and may not arrive during quiet periods.")
    if st.button("Fetch CoinSwitch market data", type="primary", use_container_width=True):
        with st.spinner(f"Listening for up to {listen} seconds…"):
            try:
                result = connect_coinswitch(pair, listen)
                st.session_state["cti_live"] = result
                st.session_state["cti_pair"] = pair_label
                st.session_state["cti_checked"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
                if st.session_state.get("cti_store_pair") != pair_label:
                    st.session_state["cti_store"] = []
                    st.session_state["cti_store_pair"] = pair_label
                store = st.session_state.get("cti_store", [])
                # Prefer exchange-published 1m candles when present.
                incoming = list(result["candles"])
                actual_end_times = {str(x.get("end_time")) for x in incoming}
                derived = trades_to_candles(result["trades"])
                incoming.extend(
                    bar for bar in derived
                    if str(bar.get("end_time")) not in actual_end_times
                )
                by_end_time = {str(x.get("end_time")): x for x in store}
                for candle in incoming:
                    key = str(candle.get("end_time"))
                    if key:
                        # Exchange candle replaces a provisional trade-built bar.
                        if key not in by_end_time or candle.get("source") is None:
                            by_end_time[key] = candle
                        elif by_end_time[key].get("source") == "trade-aggregated":
                            by_end_time[key] = candle
                st.session_state["cti_store"] = sorted(
                    by_end_time.values(),
                    key=lambda x: int(x.get("end_time", 0))
                )[-5000:]
            except Exception as exc:
                st.error(f"Connection error: {type(exc).__name__}: {exc}")

    live = st.session_state.get("cti_live")
    if live and st.session_state.get("cti_pair") == pair_label:
        st.caption(f"Last checked: {st.session_state.get('cti_checked')}")
        if live["connected"]:
            st.success("CoinSwitch namespace connected.")
        else:
            st.error("Namespace connection failed.")
        book = live["book"]
        metrics = liquidity_metrics(book)
        if metrics:
            a,b,c = st.columns(3)
            a.metric("Best bid", f"{metrics['best_bid']:,.8g}")
            b.metric("Best ask", f"{metrics['best_ask']:,.8g}")
            c.metric("Midpoint", f"{metrics['midpoint']:,.8g}")
            st.success("Order-book snapshot received.")
            st.caption("See Liquidity tab for spread, depth and imbalance.")
        else:
            st.warning("No usable order-book snapshot received.")
        candles = st.session_state.get("cti_store", [])
        st.metric("Stored 1-minute candles in this app session", len(candles))
        st.metric("Trade prints received in this fetch", len(live.get("trades", [])))
        if live["candles"]:
            st.success(f"Received {len(live['candles'])} exchange-published candle update(s).")
        elif live.get("trades"):
            st.info(
                f"Received {len(live['trades'])} public trade print(s). "
                "CTI has aggregated these into provisional 1-minute candles."
            )
        else:
            st.warning(
                "No candle or trade event arrived in this listening window. "
                "The exchange may be quiet, or the selected market may not be printing trades."
            )
        if live["acks"]:
            with st.expander("Subscription acknowledgements"):
                st.json(live["acks"])
        if live["errors"]:
            st.error("Connection feedback: " + " | ".join(live["errors"]))

raw = st.session_state.get("cti_store", [])
frame = candles_to_frame(raw)
df = add_indicators(frame) if not frame.empty else pd.DataFrame()
fib = fib_levels(frame, fib_lookback) if not frame.empty else None
trend = trendline_info(frame) if not frame.empty else None
live_state = st.session_state.get("cti_live")
current_book = live_state.get("book") if live_state and st.session_state.get("cti_pair") == pair_label else None
liq = liquidity_metrics(current_book)

with tab_analysis:
    st.subheader("Technical analysis")
    st.caption(f"{pair_label} • Moderate-risk framework • Paper signals only")
    if df.empty:
        st.info("No candle history collected in this session yet. Use Live market → Fetch. Historical backfill is not included in this public-data MVP.")
    else:
        last = df.iloc[-1]
        a,b,c,d = st.columns(4)
        a.metric("Latest close", f"{last['close']:,.8g}")
        b.metric("RSI 14", f"{last['RSI 14']:.2f}" if pd.notna(last["RSI 14"]) else "Waiting")
        c.metric("Relative volume", f"{last['Relative Volume']:.2f}x" if pd.notna(last["Relative Volume"]) else "Waiting")
        d.metric("ATR 14", f"{last['ATR 14']:,.6g}" if pd.notna(last["ATR 14"]) else "Waiting")

        st.subheader("Price, Fibonacci and trendlines")
        if fib:
            st.caption(f"Recent swing direction: {fib['direction']} • Range high {fib['high']:,.8g} • Range low {fib['low']:,.8g}")
            st.dataframe(pd.DataFrame([{"Level": k, "Price": v} for k,v in fib["levels"].items()]),
                         use_container_width=True, hide_index=True)
        if trend:
            s1,s2 = st.columns(2)
            s1.metric("Confirmed swing-high pivots", len(trend["highs"]))
            s2.metric("Confirmed swing-low pivots", len(trend["lows"]))
            if trend["resistance"]:
                st.write(f"Resistance trendline slope: {trend['resistance']['slope_per_bar']:,.6g} price units per candle")
            if trend["support"]:
                st.write(f"Support trendline slope: {trend['support']['slope_per_bar']:,.6g} price units per candle")
        st.plotly_chart(make_price_chart(df, fib, trend), use_container_width=True)

        st.subheader("Volume intelligence")
        vol_a, vol_b, vol_c = st.columns(3)
        vol_a.metric("Latest volume", f"{last['volume']:,.6g}")
        vol_b.metric("20-candle average", f"{last['Volume SMA 20']:,.6g}" if pd.notna(last["Volume SMA 20"]) else "Waiting")
        vol_c.metric("OBV", f"{last['OBV']:,.6g}")
        st.line_chart(df[["volume", "Volume SMA 20"]].tail(100), height=220)
        if pd.notna(last["Relative Volume"]):
            if last["Relative Volume"] >= 2:
                st.warning("Relative volume is at least 2x its recent average: possible volume expansion.")
            elif last["Relative Volume"] >= 1.2:
                st.info("Volume is above its recent average.")
            else:
                st.caption("No unusually high volume detected in the latest candle.")

        st.subheader("Paper setup")
        setup = make_setup(df)
        st.write(f"**Signal: {setup['signal']}**")
        st.write(setup["reason"])
        if "entry" in setup:
            a,b,c,d = st.columns(4)
            a.metric("Entry reference", f"{setup['entry']:,.8g}")
            b.metric("Stop loss", f"{setup['stop']:,.8g}")
            c.metric("TP1", f"{setup['targets'][0]:,.8g}")
            d.metric("TP2", f"{setup['targets'][1]:,.8g}")
            st.metric("TP3", f"{setup['targets'][2]:,.8g}")
        st.subheader("Intraday timeframe views")
        for minutes, label in [(5,"5-minute"), (15,"15-minute"), (60,"1-hour")]:
            aggregated = resample_frame(frame, minutes)
            st.write(f"**{label}:** {len(aggregated)} bars available")
            if len(aggregated) >= 30:
                st.dataframe(add_indicators(aggregated).tail(5)[["open","high","low","close","EMA 9","EMA 21","RSI 14","Relative Volume"]],
                             use_container_width=True)
            else:
                st.caption("More candle history is needed before this timeframe's indicators are meaningful.")
        st.info("Swing 4h/1d analysis remains pending until reliable historical candles are connected.")

with tab_liquidity:
    st.subheader("Liquidity intelligence")
    if not liq:
        st.info("Fetch a fresh CoinSwitch order-book snapshot from the Live market tab to populate liquidity metrics.")
    else:
        a,b,c,d = st.columns(4)
        a.metric("Bid/ask spread", f"{liq['spread']:,.8g}")
        b.metric("Spread %", f"{liq['spread_pct']:.4f}%" if liq["spread_pct"] is not None else "—")
        c.metric("Bid depth (top 20)", f"{liq['bid_depth']:,.6g}")
        d.metric("Ask depth (top 20)", f"{liq['ask_depth']:,.6g}")
        st.metric("Order-book imbalance", f"{liq['imbalance_pct']:+.2f}%",
                  help="Positive means more quoted bid notional than ask notional in the sampled top 20 levels.")
        if liq["imbalance_pct"] > 10:
            st.success("Top-of-book depth is bid-heavy in this snapshot.")
        elif liq["imbalance_pct"] < -10:
            st.warning("Top-of-book depth is ask-heavy in this snapshot.")
        else:
            st.info("Top-of-book depth is relatively balanced in this snapshot.")
        if liq["spread_pct"] is not None and liq["spread_pct"] > 0.20:
            st.warning("Spread is relatively wide in this snapshot; execution costs may be elevated.")
        else:
            st.caption("Spread is a snapshot only; compare it with normal conditions for this pair.")
        depth_df = pd.DataFrame({
            "Side": ["Bids", "Asks"],
            "Notional depth (top 20)": [liq["bid_depth"], liq["ask_depth"]]
        }).set_index("Side")
        st.bar_chart(depth_df)
        left,right = st.columns(2)
        with left:
            st.write("Top bid levels")
            st.dataframe(pd.DataFrame(liq["bid_rows"], columns=["Price","Quantity"]), use_container_width=True, hide_index=True)
        with right:
            st.write("Top ask levels")
            st.dataframe(pd.DataFrame(liq["ask_rows"], columns=["Price","Quantity"]), use_container_width=True, hide_index=True)
        st.caption("Order-book depth and imbalance can be spoofed, cancelled or changed quickly. They are not guaranteed executable liquidity.")

with tab_guide:
    st.subheader("CTI capabilities and limitations")
    st.markdown("""
**Included in this consolidated build**
- CoinSwitch PRO public Spot order-book, candlestick and trade-print subscriptions.
- Provisional 1-minute OHLCV bars aggregated from public trade prints when exchange candle events are delayed.
- Selected INR and USDT pairs.
- EMA 9/21/50/200, RSI 14, MACD, ATR 14 and session VWAP.
- Fibonacci retracement from the recent observed candle range.
- Automatic pivot-based support/resistance trendlines.
- Volume SMA, relative volume and OBV.
- Order-book spread, top-20 bid/ask notional depth and imbalance.
- Experimental paper BUY / paper SELL / WAIT with ATR-based illustrative SL and targets.
- 5m, 15m and 1h bars resampled from collected 1m candles.

**Still pending**
- Historical candle backfill for dependable 4h/1d swing analysis. CoinSwitch documents a REST candles endpoint, but it requires signed API requests; this public-only build does not request or store API secrets.
- Full exchange-wide scanner and futures markets.
- Persistent server-side 24/7 monitoring.
- Telegram, email and website alerts.
- Backtesting with fees, slippage and out-of-sample validation.
- Any live order execution (intentionally disabled).

**Important interpretation notes**
- Fibonacci levels use the highest high and lowest low in the selected recent observed window; they are reference levels, not guaranteed support/resistance.
- Trendlines use confirmed local pivot highs/lows; pivots need bars on both sides, so the newest few candles cannot yet confirm a pivot.
- Liquidity metrics are based on the current top 20 order-book levels only, not the full market.
- Relative volume compares the latest observed candle with a rolling 20-candle average.
- The app stores received candles in the active Streamlit session. It is not a durable historical database or an always-on collector.
""")
    st.caption("Educational paper-analysis tool. Signals and levels are not predictions or guarantees. No API secrets are stored and no live trades are placed.")

st.divider()
st.caption("CTI • Consolidated V2 • CoinSwitch public Spot • Intraday + Swing framework • Moderate risk • Paper only")
