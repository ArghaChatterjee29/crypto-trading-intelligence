import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import plotly.graph_objects as go
from plotly.subplots import make_subplots
import socketio
import streamlit as st

st.set_page_config(page_title="CTI V6 | CoinSwitch Intelligence", page_icon="📈", layout="wide")

# CTI V6 is public-data-only and alert-only. It never authenticates to CoinSwitch
# and never submits, modifies, or cancels orders. Candles are collected from
# public trade-triggered WebSocket events while the app is running.
PAIRS = {
    "BTC / INR": ("BTC/INR", "coinswitchx"),
    "ETH / INR": ("ETH/INR", "coinswitchx"),
    "XRP / INR": ("XRP/INR", "coinswitchx"),
    "SOL / INR": ("SOL/INR", "coinswitchx"),
    "ADA / INR": ("ADA/INR", "coinswitchx"),
    "DOGE / INR": ("DOGE/INR", "coinswitchx"),
    "BTC / USDT": ("BTC/USDT", "c2c1"),
    "ETH / USDT": ("ETH/USDT", "c2c1"),
    "XRP / USDT": ("XRP/USDT", "c2c1"),
    "SOL / USDT": ("SOL/USDT", "c2c1"),
}
TIMEFRAMES = {"1 minute": 1, "5 minutes": 5, "15 minutes": 15,
              "1 hour": 60, "4 hours": 240, "1 day": 1440}
FIB_RATIOS = [0.0, 0.236, 0.382, 0.5, 0.618, 0.786, 1.0]
DB_PATH = Path(__file__).resolve().parent / "cti_market_cache.sqlite3"


def db_connect():
    con = sqlite3.connect(DB_PATH, timeout=15)
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("""CREATE TABLE IF NOT EXISTS candles (
        pair TEXT NOT NULL, interval_min INTEGER NOT NULL, end_ms INTEGER NOT NULL,
        open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
        close REAL NOT NULL, volume REAL NOT NULL, source TEXT NOT NULL,
        PRIMARY KEY(pair, interval_min, end_ms))""")
    con.commit()
    return con


def save_candles(pair, interval_min, rows):
    if not rows:
        return 0
    values = []
    for c in rows:
        try:
            end_ms = int(c.get("end_time") or c.get("close_time") or c.get("start_time"))
            if c.get("end_time") is None and c.get("close_time") is None and c.get("start_time") is not None:
                end_ms += interval_min * 60_000
            values.append((pair, interval_min, end_ms, float(c["o"]), float(c["h"]),
                           float(c["l"]), float(c["c"]), float(c.get("volume", 0) or 0),
                           str(c.get("source", "coinswitch-history"))))
        except (TypeError, ValueError, KeyError):
            continue
    if not values:
        return 0
    with db_connect() as con:
        con.executemany("INSERT OR REPLACE INTO candles VALUES (?,?,?,?,?,?,?,?,?)", values)
        # Bound local cache size per market/timeframe.
        con.execute("""DELETE FROM candles WHERE pair=? AND interval_min=? AND end_ms NOT IN
                      (SELECT end_ms FROM candles WHERE pair=? AND interval_min=?
                       ORDER BY end_ms DESC LIMIT 6000)""",
                    (pair, interval_min, pair, interval_min))
    return len(values)


def load_candles(pair, interval_min, limit=6000):
    with db_connect() as con:
        rows = con.execute("""SELECT end_ms,open,high,low,close,volume,source FROM candles
                              WHERE pair=? AND interval_min=? ORDER BY end_ms DESC LIMIT ?""",
                           (pair, interval_min, limit)).fetchall()
    rows.reverse()
    return [{"end_time": str(r[0]), "o": r[1], "h": r[2], "l": r[3],
             "c": r[4], "volume": r[5], "source": r[6]} for r in rows]


def fnum(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def connect_coinswitch(pair: str, listen_seconds: int):
    """Unauthenticated CoinSwitch PRO public Spot Socket.IO market streams."""
    client = socketio.Client(reconnection=False, logger=False, engineio_logger=False)
    result = {"connected": False, "book": None, "candles": [], "trades": [], "acks": [], "errors": []}
    namespace = "/coinswitchx" if pair.endswith(",INR") else "/c2c1"
    exchange = "coinswitchx" if pair.endswith(",INR") else "c2c1"
    socket_path = f"/pro/realtime-rates-socket/spot/{exchange}"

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
        client.connect("https://ws.coinswitch.co", namespaces=[namespace],
                       transports=["websocket"], socketio_path=socket_path,
                       wait=True, wait_timeout=20)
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
    buckets = {}
    for trade in trades:
        try:
            stamp = int(trade.get("E") or trade.get("T"))
            price, quantity = float(trade["p"]), float(trade["q"])
            if price <= 0 or quantity < 0:
                continue
            minute = (stamp // 60_000) * 60_000
            bar = buckets.get(minute)
            if bar is None:
                buckets[minute] = {"end_time": str(minute + 60_000), "o": price,
                                   "h": price, "l": price, "c": price,
                                   "volume": quantity, "source": "trade-aggregated"}
            else:
                bar["h"] = max(bar["h"], price)
                bar["l"] = min(bar["l"], price)
                bar["c"] = price
                bar["volume"] += quantity
        except (TypeError, ValueError, KeyError):
            continue
    return list(buckets.values())


def candles_to_frame(raw):
    rows = []
    for item in raw:
        try:
            stamp = int(item.get("end_time") or item.get("close_time") or item.get("start_time"))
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
    return pd.DataFrame(rows).drop_duplicates("time").sort_values("time").set_index("time")


def add_indicators(frame):
    df = frame.copy()
    if df.empty:
        return df
    for period in (9, 21, 50, 200):
        df[f"EMA {period}"] = df["close"].ewm(span=period, adjust=False).mean()
    change = df["close"].diff()
    gains = change.clip(lower=0).ewm(alpha=1/14, adjust=False).mean()
    losses = (-change.clip(upper=0)).ewm(alpha=1/14, adjust=False).mean()
    rs = gains / losses.replace(0, float("nan"))
    df["RSI 14"] = 100 - (100 / (1 + rs))
    df.loc[(losses == 0) & (gains > 0), "RSI 14"] = 100
    df.loc[(losses == 0) & (gains == 0), "RSI 14"] = 50
    fast = df["close"].ewm(span=12, adjust=False).mean()
    slow = df["close"].ewm(span=26, adjust=False).mean()
    df["MACD"] = fast - slow
    df["MACD signal"] = df["MACD"].ewm(span=9, adjust=False).mean()
    df["MACD histogram"] = df["MACD"] - df["MACD signal"]
    prev = df["close"].shift(1)
    tr = pd.concat([df["high"]-df["low"], (df["high"]-prev).abs(),
                    (df["low"]-prev).abs()], axis=1).max(axis=1)
    df["ATR 14"] = tr.ewm(alpha=1/14, adjust=False).mean()
    df["Volume SMA 20"] = df["volume"].rolling(20, min_periods=5).mean()
    df["Relative Volume"] = df["volume"] / df["Volume SMA 20"].replace(0, float("nan"))
    direction = df["close"].diff().fillna(0).apply(lambda x: 1 if x > 0 else (-1 if x < 0 else 0))
    df["OBV"] = (direction * df["volume"]).cumsum()
    typical = (df["high"] + df["low"] + df["close"]) / 3
    cum_vol = df["volume"].cumsum().replace(0, float("nan"))
    df["VWAP"] = (typical * df["volume"]).cumsum() / cum_vol
    return df


def fib_levels(frame, lookback=120):
    if len(frame) < 5:
        return None
    recent = frame.tail(lookback)
    high, low = float(recent.high.max()), float(recent.low.min())
    if high <= low:
        return None
    high_time, low_time = recent.high.idxmax(), recent.low.idxmin()
    up = low_time < high_time
    span = high - low
    levels = ({f"{r*100:.1f}%": high - span*r for r in FIB_RATIOS} if up
              else {f"{r*100:.1f}%": low + span*r for r in FIB_RATIOS})
    return {"high": high, "low": low, "direction": "Upswing (low → high)" if up else "Downswing (high → low)", "levels": levels}


def pivot_points(series, left=3, right=3, mode="high"):
    vals = series.tolist()
    found = []
    for i in range(left, len(vals)-right):
        window, current = vals[i-left:i+right+1], vals[i]
        if mode == "high" and current == max(window) and window.count(current) == 1:
            found.append((i, float(current)))
        elif mode == "low" and current == min(window) and window.count(current) == 1:
            found.append((i, float(current)))
    return found


def trendline_info(frame):
    if len(frame) < 12:
        return None
    recent = frame.tail(240)
    highs, lows = pivot_points(recent.high, mode="high"), pivot_points(recent.low, mode="low")
    info = {"highs": highs, "lows": lows, "resistance": None, "support": None}
    for points, key in ((highs, "resistance"), (lows, "support")):
        if len(points) >= 2:
            x1, y1 = points[-2]
            x2, y2 = points[-1]
            slope = (y2-y1)/(x2-x1) if x2 != x1 else 0
            info[key] = {"slope": slope, "pivots": (x1, y1, x2, y2)}
    return info


def liquidity_metrics(book):
    if not book:
        return None
    bids, asks = book.get("bids") or [], book.get("asks") or []
    bid_rows, ask_rows = [], []
    for source, target in ((bids, bid_rows), (asks, ask_rows)):
        for row in source[:20]:
            try:
                px, qty = float(row[0]), float(row[1])
                if px > 0 and qty >= 0:
                    target.append((px, qty))
            except (TypeError, ValueError, IndexError):
                continue
    if not bid_rows or not ask_rows:
        return None
    bid, ask = bid_rows[0][0], ask_rows[0][0]
    mid = (bid + ask) / 2
    spread = ask - bid
    bid_depth = sum(p*q for p, q in bid_rows)
    ask_depth = sum(p*q for p, q in ask_rows)
    total = bid_depth + ask_depth
    return {"best_bid": bid, "best_ask": ask, "midpoint": mid, "spread": spread,
            "spread_pct": spread/mid*100 if mid else None,
            "bid_depth": bid_depth, "ask_depth": ask_depth, "total_depth": total,
            "imbalance_pct": ((bid_depth-ask_depth)/total*100) if total else 0,
            "bid_rows": bid_rows, "ask_rows": ask_rows}


def build_signal(df, liq=None, max_spread_pct=0.50):
    """Conservative multi-factor educational signal; never sends orders."""
    if len(df) < 60:
        return {"signal": "WAIT", "score": 0,
                "reason": f"Need at least 60 candles; currently have {len(df)}."}
    last = df.iloc[-1]
    cols = ["EMA 9", "EMA 21", "EMA 50", "RSI 14", "MACD histogram", "ATR 14", "VWAP"]
    if any(pd.isna(last[c]) for c in cols):
        return {"signal": "WAIT", "score": 0, "reason": "Indicator values are still building."}
    score, reasons = 0, []
    if last["EMA 9"] > last["EMA 21"] > last["EMA 50"]:
        score += 2; reasons.append("EMA trend bullish")
    elif last["EMA 9"] < last["EMA 21"] < last["EMA 50"]:
        score -= 2; reasons.append("EMA trend bearish")
    if last["MACD histogram"] > 0:
        score += 1; reasons.append("MACD momentum positive")
    elif last["MACD histogram"] < 0:
        score -= 1; reasons.append("MACD momentum negative")
    if 50 <= last["RSI 14"] <= 68:
        score += 1; reasons.append("RSI supports bullish momentum")
    elif 32 <= last["RSI 14"] <= 50:
        score -= 1; reasons.append("RSI supports bearish momentum")
    elif last["RSI 14"] > 75:
        reasons.append("RSI is overbought; avoid chasing")
    elif last["RSI 14"] < 25:
        reasons.append("RSI is oversold; wait for confirmation")
    if last["close"] > last["VWAP"]:
        score += 1; reasons.append("Price above session VWAP")
    elif last["close"] < last["VWAP"]:
        score -= 1; reasons.append("Price below session VWAP")
    relvol = last.get("Relative Volume")
    if pd.notna(relvol) and relvol >= 1.2:
        score += 1 if last["close"] >= last["open"] else -1
        reasons.append("Relative volume confirms candle direction")
    if liq and liq.get("imbalance_pct") is not None:
        if liq["imbalance_pct"] >= 10:
            score += 1; reasons.append("Visible order book favours bids")
        elif liq["imbalance_pct"] <= -10:
            score -= 1; reasons.append("Visible order book favours asks")
    spread_block = bool(liq and liq.get("spread_pct") is not None and liq["spread_pct"] > max_spread_pct)
    if spread_block:
        reasons.append(f"Spread {liq['spread_pct']:.3f}% exceeds the {max_spread_pct:.2f}% filter")
    if spread_block:
        signal = "WAIT — SPREAD TOO HIGH"
    elif score >= 4:
        signal = "PAPER BUY WATCH"
    elif score <= -4:
        signal = "PAPER SELL / EXIT WATCH"
    else:
        signal = "WAIT — NO CONFIRMED EDGE"
    entry, atr = float(last.close), float(last["ATR 14"])
    risk = None
    if atr > 0 and signal.startswith("PAPER BUY"):
        risk = {"entry": entry, "stop": entry-1.5*atr,
                "target1": entry+1.5*atr, "target2": entry+3*atr}
    elif atr > 0 and signal.startswith("PAPER SELL"):
        risk = {"entry": entry, "stop": entry+1.5*atr,
                "target1": entry-1.5*atr, "target2": entry-3*atr}
    return {"signal": signal, "score": score, "reason": "; ".join(reasons) or "No confirming conditions.", "risk": risk}


def make_chart(df, fib=None, trends=None):
    plot = df.tail(240).copy()
    fig = make_subplots(rows=2, cols=1, shared_xaxes=True, vertical_spacing=0.04,
                        row_heights=[0.72, 0.28])
    fig.add_trace(go.Candlestick(x=plot.index, open=plot.open, high=plot.high,
                                 low=plot.low, close=plot.close, name="Price"), row=1, col=1)
    for col in ("EMA 9", "EMA 21", "EMA 50", "VWAP"):
        if col in plot:
            fig.add_trace(go.Scatter(x=plot.index, y=plot[col], mode="lines", name=col), row=1, col=1)
    if fib:
        for label, value in fib["levels"].items():
            fig.add_hline(y=value, line_dash="dot", annotation_text=f"Fib {label}", row=1, col=1)
    if trends:
        n = len(plot)
        for key, name in (("support", "Support trendline"), ("resistance", "Resistance trendline")):
            line = trends.get(key)
            if line:
                x1, y1, x2, y2 = line["pivots"]
                xs = list(range(x1, n))
                ys = [y1 + line["slope"]*(x-x1) for x in xs]
                if xs:
                    fig.add_trace(go.Scatter(x=[plot.index[x] for x in xs], y=ys,
                                             mode="lines", name=name, line={"dash": "dash"}), row=1, col=1)
    fig.add_trace(go.Bar(x=plot.index, y=plot.volume, name="Volume", opacity=0.55), row=2, col=1)
    fig.update_layout(height=650, xaxis_rangeslider_visible=False, legend_orientation="h",
                      margin={"l": 8, "r": 8, "t": 25, "b": 8},
                      xaxis2_rangeslider_visible=False)
    return fig


def money(value, currency):
    try:
        if value is None or pd.isna(value):
            return "—"
        return f"{currency}{float(value):,.2f}"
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


# ----------------------------- UI ----------------------------------
st.markdown("""
<style>
.block-container{max-width:1180px;padding-top:1rem;padding-bottom:3rem}
[data-testid="stMetric"]{background:#17191f;border:1px solid #30343d;padding:12px 14px;border-radius:14px}
[data-testid="stMetricLabel"]{color:#aeb4c0;font-size:.82rem}
[data-testid="stMetricValue"]{font-size:clamp(1.05rem,4vw,1.8rem)}
div.stButton>button[kind="primary"]{border-radius:12px;min-height:2.9rem;font-weight:650;background:#d94b5b;border-color:#d94b5b}
.cti-brand{font-size:1.7rem;font-weight:850;letter-spacing:-.04em;margin:0}
.cti-sub{color:#9da3af;font-size:.88rem;margin-top:.1rem}
@media(max-width:640px){.block-container{padding-left:.75rem;padding-right:.75rem}[data-testid="stMetric"]{padding:8px}[data-testid="stMetricValue"]{font-size:1.05rem}}
</style>
""", unsafe_allow_html=True)
st.markdown('<div class="cti-brand">📈 CTI <span style="color:#d94b5b">CoinSwitch Intelligence</span> <small style="color:#9da3af;font-size:.65em">V6</small></div>', unsafe_allow_html=True)
st.markdown('<div class="cti-sub">Public CoinSwitch Spot data · Technical intelligence · Smart alerts · Risk controls · Manual execution only</div>', unsafe_allow_html=True)

with st.sidebar:
    st.header("⚙️ Market settings")
    pair_label = st.selectbox("Trading pair", list(PAIRS.keys()), key="pair_select")
    listen = st.select_slider("Live listening window", options=[20, 45, 75, 120], value=45,
                              format_func=lambda x: f"{x} seconds")
    timeframe_label = st.selectbox("Chart timeframe", list(TIMEFRAMES.keys()), index=2)
    fib_lookback = st.select_slider("Fibonacci lookback (candles)", options=[30, 50, 100, 150, 200], value=100)
    max_spread = st.select_slider("Maximum spread filter", options=[0.25, 0.50, 0.75, 1.0], value=0.50,
                                  format_func=lambda x: f"{x:.2f}%")
    st.markdown("---")
    st.markdown("**Trading approach:** Intraday + Swing")
    st.markdown("**Risk profile:** Moderate")
    st.success("Public Spot streams only · No API keys")
    st.info("Alerts only · You place orders manually on CoinSwitch PRO")
    st.markdown("---")
    st.subheader("🔔 Price alert")
    alert_enabled = st.checkbox("Enable price alert", value=st.session_state.get("cti_price_alert_enabled", False), key="cti_price_alert_enabled")
    alert_condition = st.selectbox("Trigger when price is", ["Above or equal to", "Below or equal to"], key="cti_price_alert_condition")
    alert_target = st.number_input("Target price", min_value=0.0, value=float(st.session_state.get("cti_price_alert_target", 0.0)), step=100.0, key="cti_price_alert_target")
    st.caption("Price alerts are checked when you refresh the public market feed. Keep CTI open and refresh to check again.")

symbol, exchange = PAIRS[pair_label]
interval_min = TIMEFRAMES[timeframe_label]
currency = "₹" if symbol.endswith("INR") else "$"
base_asset = symbol.split("/")[0]

# Load the local candle cache. SQLite survives Streamlit reruns; cloud instance
# replacement/redeployment can still clear local files, so it is best-effort.
raw = load_candles(symbol, interval_min)
frame = candles_to_frame(raw)
df = add_indicators(frame) if not frame.empty else pd.DataFrame()
st.session_state.setdefault("cti_alert_log", [])
live = st.session_state.get("cti_live") if st.session_state.get("cti_live_pair") == symbol else None
liq = liquidity_metrics(live.get("book")) if live else None
trades = live.get("trades", []) if live else []
last_trade = fnum(trades[-1].get("p")) if trades else None
market_price = last_trade or (liq["midpoint"] if liq else (float(df.iloc[-1].close) if not df.empty else None))
fib = fib_levels(frame, fib_lookback) if not frame.empty else None
trend = trendline_info(frame) if not frame.empty else None

home, analysis, liquidity, portfolio, guide = st.tabs(
    ["🏠 Home", "📊 Chart & analysis", "🌊 Liquidity", "🔔 Alerts & paper log", "ℹ️ Guide"])

with home:
    st.subheader(f"{symbol} · Spot")
    st.caption(f"{base_asset} market · Quote currency: {'INR' if currency == '₹' else 'USDT'}")
    left, right = st.columns([1, 1])
    with left:
        refresh = st.button("↻ Refresh live market", type="primary", use_container_width=True)
    with right:
        st.metric("Cached candles · selected timeframe", len(frame))
    if refresh:
        with st.spinner(f"Connecting to CoinSwitch public market streams for up to {listen}s…"):
            try:
                # Socket symbol format is BASE,QUOTE. No API key is sent.
                socket_pair = symbol.replace("/", ",")
                result = connect_coinswitch(socket_pair, listen)
                st.session_state["cti_live"] = result
                st.session_state["cti_live_pair"] = symbol
                st.session_state["cti_last_refresh"] = datetime.now(timezone.utc).strftime("%d %b %Y · %H:%M:%S UTC")
                incoming = list(result.get("candles", []))
                known = {str(x.get("end_time") or x.get("close_time")) for x in incoming}
                incoming.extend(x for x in trades_to_candles(result.get("trades", []))
                                if str(x.get("end_time")) not in known)
                if incoming:
                    save_candles(symbol, 1, incoming)
                st.session_state["cti_refresh_completed"] = True
                st.rerun()
            except Exception as exc:
                st.error(f"Live refresh failed: {type(exc).__name__}: {exc}")
    live = st.session_state.get("cti_live") if st.session_state.get("cti_live_pair") == symbol else None
    liq = liquidity_metrics(live.get("book")) if live else None
    trades = live.get("trades", []) if live else []
    last_trade = fnum(trades[-1].get("p")) if trades else None
    if last_trade is None and liq:
        market_price = liq["midpoint"]
    elif last_trade is not None:
        market_price = last_trade
    # Price alerts are evaluated only once after a successful user-triggered refresh.
    did_refresh = st.session_state.pop("cti_refresh_completed", False)
    if did_refresh and alert_enabled and alert_target > 0 and market_price is not None:
        hit = (market_price >= alert_target if alert_condition == "Above or equal to"
               else market_price <= alert_target)
        alert_key = f"price:{symbol}:{alert_condition}:{alert_target}"
        if hit and st.session_state.get("cti_last_price_alert_key") != alert_key:
            item = {"Time (UTC)": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                    "Type": "PRICE ALERT", "Pair": symbol,
                    "Message": f"{symbol} reached {money(market_price, currency)} ({alert_condition.lower()} {money(alert_target, currency)})."}
            st.session_state.setdefault("cti_alert_log", []).insert(0, item)
            st.session_state["cti_last_price_alert_key"] = alert_key
            st.toast(item["Message"], icon="🔔")
            st.warning("🔔 Price alert triggered: " + item["Message"])
    st.markdown("#### Latest available market price")
    st.markdown(f"# {money(market_price, currency) if market_price is not None else 'Waiting for market data'}")
    st.caption("Latest public trade when received; otherwise estimated from the best visible bid/ask midpoint.")
    if live and live.get("connected"):
        st.success("CoinSwitch public market stream connected")
    else:
        st.info("Tap Refresh live market to receive a new order-book snapshot and trade/candle events.")
    if liq:
        a, b, c = st.columns(3)
        a.metric("Best buy offer", money(liq["best_bid"], currency))
        b.metric("Best sell offer", money(liq["best_ask"], currency))
        c.metric("Spread", f"{liq['spread_pct']:.3f}%")
        if liq["spread_pct"] > max_spread:
            st.warning(f"Spread is above your {max_spread:.2f}% filter. CTI will suppress a new buy-watch alert.")
    if live:
        st.caption(f"Last refresh: {st.session_state.get('cti_last_refresh', '—')}")
        st.caption(f"Trade prints in latest refresh: {len(trades)} · Live 1-minute candles received: {len(live.get('candles', []))}")
        if live.get("errors"):
            with st.expander("Connection diagnostics"):
                st.write(" · ".join(live["errors"]))
    st.markdown("#### Market pulse")
    # For the home pulse, prefer selected timeframe cache, then the live 1m cache.
    pulse_frame = frame
    if pulse_frame.empty and interval_min != 1:
        pulse_frame = candles_to_frame(load_candles(symbol, 1))
    pulse_df = add_indicators(pulse_frame) if not pulse_frame.empty else pd.DataFrame()
    if not pulse_df.empty:
        last = pulse_df.iloc[-1]
        p1, p2, p3 = st.columns(3)
        p1.metric("RSI (14)", f"{last['RSI 14']:.1f}" if pd.notna(last["RSI 14"]) else "Building")
        p2.metric("Relative volume", f"{last['Relative Volume']:.2f}x" if pd.notna(last["Relative Volume"]) else "Building")
        p3.metric("ATR (14)", money(last["ATR 14"], currency))
    else:
        st.info("No candle history for this timeframe yet. Refresh the public feed and keep CTI open while trades arrive.")
    st.caption("CTI never treats a single order-book snapshot as proof of market direction.")

with analysis:
    st.subheader("Chart & technical analysis")
    st.caption(f"{symbol} · {timeframe_label} · Public live candles collected while CTI is running")
    hist_col, info_col = st.columns([1, 1])
    with hist_col:
        collect_now = st.button("↻ Collect public candles", type="primary", use_container_width=True)
    with info_col:
        st.metric("Candles currently stored", len(frame))
    if collect_now:
        st.info("Use Refresh live market on Home to collect public trades and trade-triggered 1-minute candles. Historical backfill is not available in this public-only build.")
    # Use selected interval cache. If empty and timeframe > 1m, aggregate the
    # 1m local cache to provide a provisional chart, clearly labelled as such.
    chart_rows = load_candles(symbol, interval_min)
    chart_source = "Observed public session candles" if chart_rows else ""
    if not chart_rows and interval_min > 1:
        one_min = candles_to_frame(load_candles(symbol, 1))
        if not one_min.empty:
            chart_frame = one_min.resample(f"{interval_min}min", label="right", closed="right").agg(
                {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"}).dropna()
            chart_rows = [{"end_time": str(int(ts.timestamp()*1000)), "o": r.open,
                           "h": r.high, "l": r.low, "c": r.close, "volume": r.volume,
                           "source": "resampled-live-session"} for ts, r in chart_frame.iterrows()]
            chart_source = "Resampled from observed public 1-minute session candles"
    chart_frame = candles_to_frame(chart_rows)
    chart_df = add_indicators(chart_frame) if not chart_frame.empty else pd.DataFrame()
    if chart_df.empty:
        st.info("No candles available yet. Go to Home → Refresh live market and keep CTI open while trades arrive. Public Spot candles are trade-triggered; quiet periods may produce no new candle. CTI does not invent historical data.")
    else:
        st.caption(f"Data source: {chart_source} · {len(chart_df)} candles")
        last = chart_df.iloc[-1]
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("Latest close", money(last.close, currency))
        k2.metric("RSI (14)", f"{last['RSI 14']:.1f}" if pd.notna(last["RSI 14"]) else "—")
        k3.metric("MACD histogram", f"{last['MACD histogram']:.5g}" if pd.notna(last["MACD histogram"]) else "—")
        k4.metric("Relative volume", f"{last['Relative Volume']:.2f}x" if pd.notna(last["Relative Volume"]) else "—")
        chart_fib = fib_levels(chart_frame, fib_lookback)
        chart_trend = trendline_info(chart_frame)
        st.plotly_chart(make_chart(chart_df, chart_fib, chart_trend), use_container_width=True,
                        config={"displayModeBar": False})
        st.markdown("#### Indicator dashboard")
        i1, i2, i3 = st.columns(3)
        i1.metric("EMA 9", money(last["EMA 9"], currency))
        i2.metric("EMA 21", money(last["EMA 21"], currency))
        i3.metric("EMA 50", money(last["EMA 50"], currency))
        v1, v2, v3 = st.columns(3)
        v1.metric("Latest volume", compact(last.volume))
        v2.metric("20-candle volume average", compact(last["Volume SMA 20"]) if pd.notna(last["Volume SMA 20"]) else "—")
        v3.metric("OBV", compact(last.OBV))
        if chart_fib:
            with st.expander("Fibonacci retracement levels", expanded=True):
                st.caption(f"{chart_fib['direction']} · Swing high {money(chart_fib['high'], currency)} · Swing low {money(chart_fib['low'], currency)}")
                st.dataframe(pd.DataFrame([{"Level": k, "Reference price": money(v, currency)}
                                           for k, v in chart_fib["levels"].items()]),
                             use_container_width=True, hide_index=True)
        if chart_trend:
            st.caption(f"Confirmed swing pivots: {len(chart_trend['highs'])} highs · {len(chart_trend['lows'])} lows. Trendlines require confirmed pivots.")
        st.markdown("#### CTI multi-factor alert")
        setup = build_signal(chart_df, liq, max_spread)
        if setup["signal"].startswith("PAPER BUY"):
            setup["signal"] = "BUY WATCH ALERT"
            st.success(f"🔔 {setup['signal']} · Score {setup['score']:+d}")
        elif setup["signal"].startswith("PAPER SELL"):
            setup["signal"] = "SELL / EXIT WATCH ALERT"
            st.warning(f"🔔 {setup['signal']} · Score {setup['score']:+d}")
        else:
            st.info(f"{setup['signal']} · Score {setup['score']:+d}")
        st.write(setup["reason"])
        if setup.get("risk"):
            r1, r2, r3 = st.columns(3)
            r1.metric("Entry reference", money(setup["risk"]["entry"], currency))
            r2.metric("Stop reference", money(setup["risk"]["stop"], currency))
            r3.metric("Target 1", money(setup["risk"]["target1"], currency))
            st.metric("Target 2", money(setup["risk"]["target2"], currency))
            with st.expander("Position-size calculator (educational)"):
                risk_capital = st.number_input("Trading capital for calculation", min_value=0.0, value=10000.0, step=1000.0, key="cti_risk_capital")
                risk_pct = st.slider("Maximum planned risk", min_value=0.25, max_value=2.0, value=1.0, step=0.25, key="cti_risk_pct")
                per_unit_risk = abs(setup["risk"]["entry"] - setup["risk"]["stop"])
                risk_amount = risk_capital * risk_pct / 100
                suggested_qty = risk_amount / per_unit_risk if per_unit_risk > 0 else 0
                st.metric("Maximum planned loss", money(risk_amount, currency))
                st.metric("Indicative quantity", f"{suggested_qty:.8f} {base_asset}")
                st.caption("Formula: planned risk amount ÷ absolute entry-to-stop distance. This is a calculator, not a trade recommendation; fees, slippage, gaps and exchange minimums are excluded.")
        # Log only a change in the alert state, avoiding duplicate notifications on reruns.
        state_key = f"{symbol}:{timeframe_label}:{setup['signal']}:{setup['score']}"
        if setup["signal"] in ("BUY WATCH ALERT", "SELL / EXIT WATCH ALERT") and st.session_state.get("cti_last_signal_key") != state_key:
            st.session_state.setdefault("cti_alert_log", []).insert(0, {
                "Time (UTC)": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
                "Type": "TECHNICAL ALERT", "Pair": symbol,
                "Message": f"{setup['signal']} · score {setup['score']:+d} · {setup['reason']}"})
            st.session_state["cti_last_signal_key"] = state_key
            st.toast(f"{setup['signal']} for {symbol}", icon="🔔")
        st.caption("Alerts are educational filters, not predictions or guarantees. CTI does not place orders. Confirm fees, slippage, liquidity and market conditions independently.")

with liquidity:
    st.subheader("Liquidity made simple")
    st.caption("A snapshot of visible orders waiting to buy and sell.")
    if not liq:
        st.info("Refresh the market on Home to receive a public order-book snapshot.")
    else:
        a, b = st.columns(2)
        a.metric("Best visible buy price", money(liq["best_bid"], currency))
        b.metric("Best visible sell price", money(liq["best_ask"], currency))
        a, b, c = st.columns(3)
        a.metric("Spread", money(liq["spread"], currency))
        b.metric("Spread %", f"{liq['spread_pct']:.4f}%")
        c.metric("Mid-market", money(liq["midpoint"], currency))
        buy_share = liq["bid_depth"] / liq["total_depth"] * 100 if liq["total_depth"] else 50
        st.markdown("#### Visible order-book balance")
        st.progress(int(max(0, min(100, round(buy_share)))), text=f"Buy-side {buy_share:.1f}% · Sell-side {100-buy_share:.1f}%")
        a, b = st.columns(2)
        a.metric("Buy-side value · top 20 levels", money(liq["bid_depth"], currency))
        b.metric("Sell-side value · top 20 levels", money(liq["ask_depth"], currency))
        if liq["spread_pct"] > max_spread:
            st.error(f"High spread warning: {liq['spread_pct']:.3f}% is above the configured {max_spread:.2f}% filter.")
        if liq["imbalance_pct"] > 10:
            st.success(f"Visible buy-side depth is heavier by {liq['imbalance_pct']:.1f}% in this snapshot.")
        elif liq["imbalance_pct"] < -10:
            st.warning(f"Visible sell-side depth is heavier by {abs(liq['imbalance_pct']):.1f}% in this snapshot.")
        else:
            st.info("Visible buy and sell depth are relatively balanced.")
        with st.expander("What do these numbers mean?"):
            st.markdown("- **Buy-side:** visible limit orders waiting to buy.\n- **Sell-side:** visible limit orders waiting to sell.\n- **Spread:** best sell minus best buy.\n- **Depth imbalance:** compares visible order value on both sides.\n\nOrders can be cancelled or changed. A snapshot is not guaranteed executable liquidity.")
        with st.expander("Advanced: raw order-book rows"):
            l, r = st.columns(2)
            with l:
                st.write("Bids")
                st.dataframe(pd.DataFrame([{"Price": money(px, currency), "Quantity": q} for px, q in liq["bid_rows"]]), use_container_width=True, hide_index=True)
            with r:
                st.write("Asks")
                st.dataframe(pd.DataFrame([{"Price": money(px, currency), "Quantity": q} for px, q in liq["ask_rows"]]), use_container_width=True, hide_index=True)

with portfolio:
    st.subheader("Alerts & paper log")
    st.caption("Review CTI alerts and optionally track practice positions. No CoinSwitch balance or order access.")
    alert_rows = st.session_state.get("cti_alert_log", [])
    if alert_rows:
        st.markdown("#### Recent alerts")
        st.dataframe(pd.DataFrame(alert_rows[:50]), use_container_width=True, hide_index=True)
        csv_alerts = pd.DataFrame(alert_rows).to_csv(index=False).encode("utf-8")
        st.download_button("⬇ Download alert history (CSV)", csv_alerts, file_name="cti_v6_alert_history.csv", mime="text/csv")
        if st.button("Clear alert history"):
            st.session_state["cti_alert_log"] = []
            st.session_state["cti_last_signal_key"] = None
            st.session_state["cti_last_price_alert_key"] = None
            st.rerun()
    else:
        st.info("No alerts recorded yet. Configure a price alert in Market settings or wait for a confirmed technical setup.")
    st.markdown("---")
    st.markdown("#### Paper position tracker")
    if "cti_paper_positions" not in st.session_state:
        st.session_state["cti_paper_positions"] = []
    positions = st.session_state["cti_paper_positions"]
    with st.form("cti_add_paper_v6", clear_on_submit=True):
        st.markdown("**Add a practice position**")
        c1, c2 = st.columns(2)
        with c1:
            p_pair = st.selectbox("Pair", list(PAIRS.keys()), index=list(PAIRS.keys()).index(pair_label))
            side = st.selectbox("Direction", ["BUY / Long", "SELL / Exit"])
            qty = st.number_input("Quantity (coin units)", min_value=0.0, value=0.001, step=0.001, format="%.8f")
        with c2:
            p_entry = st.number_input("Entry price", min_value=0.0, value=float(market_price or 0), step=1.0, format="%.8f")
            p_stop = st.number_input("Stop-loss (optional)", min_value=0.0, value=0.0, step=1.0, format="%.8f")
            p_target = st.number_input("Target (optional)", min_value=0.0, value=0.0, step=1.0, format="%.8f")
        add = st.form_submit_button("＋ Add paper position", type="primary", use_container_width=True)
        if add:
            if qty <= 0 or p_entry <= 0:
                st.error("Quantity and entry price must be greater than zero.")
            else:
                positions.append({"pair": p_pair, "side": side, "qty": float(qty),
                                  "entry": float(p_entry), "stop": p_stop or None,
                                  "target": p_target or None,
                                  "created": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                                  "status": "OPEN"})
                st.session_state["cti_paper_positions"] = positions
                st.rerun()
    opened = [p for p in positions if p["status"] == "OPEN"]
    closed = [p for p in positions if p["status"] == "CLOSED"]
    rows, total_pnl = [], 0.0
    for pos in opened:
        mark = market_price if pos["pair"] == pair_label and market_price is not None else pos["entry"]
        direction = 1 if pos["side"] == "BUY / Long" else -1
        pnl = (float(mark)-pos["entry"])*pos["qty"]*direction
        total_pnl += pnl
        pcurrency = "₹" if PAIRS[pos["pair"]][0].endswith("INR") else "$"
        rows.append({"Pair": pos["pair"], "Side": pos["side"], "Quantity": pos["qty"],
                     "Entry": money(pos["entry"], pcurrency), "Mark": money(mark, pcurrency),
                     "Indicative P/L": money(pnl, pcurrency), "Status": pos["status"]})
    a, b, c = st.columns(3)
    a.metric("Open positions", len(opened))
    b.metric("Closed positions", len(closed))
    c.metric("Selected-pair P/L", money(total_pnl, currency) if all(p["pair"] == pair_label for p in opened) else "See rows")
    if rows:
        st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
        open_indexes = [i for i, p in enumerate(positions) if p["status"] == "OPEN"]
        labels = [f"{i+1}. {positions[i]['pair']} · {positions[i]['side']} · {positions[i]['created']}" for i in open_indexes]
        chosen = st.selectbox("Position to close", labels)
        if st.button("Close selected paper position"):
            idx = open_indexes[labels.index(chosen)]
            positions[idx]["status"] = "CLOSED"
            positions[idx]["closed"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
            positions[idx]["exit"] = market_price if positions[idx]["pair"] == pair_label and market_price is not None else positions[idx]["entry"]
            st.session_state["cti_paper_positions"] = positions
            st.rerun()
    else:
        st.info("Your paper portfolio is empty. Add a practice position above.")
    if closed:
        with st.expander("Closed paper positions"):
            st.dataframe(pd.DataFrame(closed), use_container_width=True, hide_index=True)
    st.caption("Paper positions are session-only in this build and may reset after an app restart. Candle cache is stored locally on the app instance; cloud redeployments may clear it.")

with guide:
    st.subheader("CTI V6 user guide")
    st.markdown("""
**Home:** Select a Spot pair and refresh. The headline uses the latest public trade when received; otherwise it uses the order-book midpoint estimate. Refresh is user-triggered; CTI does not run a background 24/7 process.

**Price alerts:** Set a target above or below the current price. The alert is checked after a successful user-triggered market refresh; keep the app open and refresh to check again.

**Chart & analysis:** Review observed candlesticks, EMA, RSI, MACD, Fibonacci retracement, pivot-based trendlines, VWAP and volume. Higher timeframes are resampled from collected 1-minute candles when enough data exists.

**Liquidity:** Review visible bid/ask spread, depth and imbalance. Order-book snapshots can change or be cancelled and are not guaranteed executable liquidity.

**Alerts & paper log:** Review/download technical and price alerts. Optionally record practice BUY/Long or SELL/Exit positions. No real order is submitted.

**Signal engine:** Requires at least 60 candles and combines EMA structure, MACD, RSI, VWAP, relative volume and available order-book imbalance. A high spread blocks a buy-watch signal. WAIT is a valid result.

**Data limitations:**
- Public CoinSwitch Spot WebSocket streams do not need API credentials.
- The public candlestick stream is 1-minute and trade-triggered. No trade during a quiet period can mean no new candle event.
- CoinSwitch historical REST candle backfill is not used in this public-only build. CTI cannot show candles from before it began collecting data.
- Candle history is stored in a local SQLite cache on the Streamlit instance. Cloud instance replacement/redeployment may clear it; a managed database is a future milestone.
- Alerts are checked during user-triggered refreshes and are not guaranteed background push notifications.
- CTI has no private account access and does not create, modify or cancel orders. You place trades manually on CoinSwitch PRO.
- Signals are educational filters, not predictions or guarantees. Fees, slippage, spread and volatility matter.
""")
    st.success("Public-data-only mode: CTI does not request or store API credentials.")
    st.warning("Never enter API keys, passwords or recovery codes into CTI. Live order execution is not included.")

st.divider()
st.caption("CTI V6 · CoinSwitch PRO public Spot · No API keys · Intraday + Swing · Moderate risk · Alerts + manual execution only")
