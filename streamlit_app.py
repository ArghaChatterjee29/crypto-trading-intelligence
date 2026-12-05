import time
import streamlit as st
import socketio
import pandas as pd
from datetime import datetime, timezone

st.set_page_config(page_title="CTI | CoinSwitch Intelligence", page_icon="📈", layout="wide")
st.title("📈 CTI — CoinSwitch Trading Intelligence")
st.caption("CoinSwitch PRO public market-data prototype • No API key required • No orders placed")

PAIRS = {
    "BTC / INR": "BTC,INR", "ETH / INR": "ETH,INR", "XRP / INR": "XRP,INR",
    "SOL / INR": "SOL,INR", "ADA / INR": "ADA,INR", "DOGE / INR": "DOGE,INR",
    "BTC / USDT": "BTC,USDT", "ETH / USDT": "ETH,USDT", "XRP / USDT": "XRP,USDT",
    "SOL / USDT": "SOL,USDT",
}

def fetch_public_spot(pair: str, wait_seconds: int = 12):
    sio = socketio.Client(reconnection=False, logger=False, engineio_logger=False)
    received = {"candle": None, "book": None, "errors": []}
    namespace = "/coinswitchx"

    @sio.on("FETCH_CANDLESTICK_CS_PRO", namespace=namespace)
    def on_candle(data):
        if isinstance(data, dict) and "success" not in data:
            received["candle"] = data

    @sio.on("FETCH_ORDER_BOOK_CS_PRO", namespace=namespace)
    def on_book(data):
        if isinstance(data, dict) and "success" not in data:
            received["book"] = data

    @sio.event(namespace=namespace)
    def connect():
        sio.emit("FETCH_CANDLESTICK_CS_PRO", {"event": "subscribe", "pair": pair}, namespace=namespace)
        sio.emit("FETCH_ORDER_BOOK_CS_PRO", {"event": "subscribe", "pair": pair}, namespace=namespace)

    @sio.event(namespace=namespace)
    def connect_error(data):
        received["errors"].append(str(data))

    try:
        sio.connect(
            "https://ws.coinswitch.co",
            namespaces=[namespace],
            transports=["websocket"],
            socketio_path="/pro/realtime-rates-socket/spot",
            wait=True,
            wait_timeout=15,
        )
        deadline = time.time() + wait_seconds
        while time.time() < deadline:
            if received["candle"] and received["book"]:
                break
            time.sleep(0.25)
    finally:
        if sio.connected:
            sio.disconnect()
    return received

def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None

with st.sidebar:
    st.header("Market settings")
    pair_label = st.selectbox("CoinSwitch spot pair", list(PAIRS.keys()))
    pair = PAIRS[pair_label]
    st.success("Primary exchange: CoinSwitch PRO")
    st.caption("Public Spot WebSocket only. No API key or API Trading activation required.")
    st.warning("Analysis prototype only. No live orders or automatic execution.")

st.subheader("CoinSwitch public market feed")
st.write(f"Selected pair: **{pair_label}**")
if st.button("Fetch latest CoinSwitch data", type="primary", use_container_width=True):
    with st.spinner("Connecting to CoinSwitch public market feed…"):
        try:
            st.session_state["cs_result"] = fetch_public_spot(pair)
            st.session_state["cs_pair"] = pair_label
            st.session_state["cs_time"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        except Exception as exc:
            st.error(f"CoinSwitch connection failed: {exc}")
            st.caption("The public feed or selected pair may be temporarily unavailable.")

result = st.session_state.get("cs_result")
if result and st.session_state.get("cs_pair") == pair_label:
    st.caption(f"Last checked: {st.session_state.get('cs_time')}")
    candle, book = result.get("candle"), result.get("book")
    if candle:
        o, h, l, c, vol = [num(candle.get(k)) for k in ("o", "h", "l", "c", "volume")]
        a,b,c1,d = st.columns(4)
        a.metric("Latest 1m close", f"{c:,.8g}" if c is not None else "—")
        b.metric("Open", f"{o:,.8g}" if o is not None else "—")
        c1.metric("High / Low", f"{h:,.8g} / {l:,.8g}" if h is not None and l is not None else "—")
        d.metric("Volume", f"{vol:,.8g}" if vol is not None else "—")
        st.success(f"Received candle for {candle.get('symbol', pair)}")
        st.json(candle)
    else:
        st.warning("No candle update arrived in the 12-second window. The pair may be inactive or have no recent trades.")

    if book:
        bids, asks = book.get("bids") or [], book.get("asks") or []
        bid = num(bids[0][0]) if bids and bids[0] else None
        ask = num(asks[0][0]) if asks and asks[0] else None
        mid = (bid + ask)/2 if bid is not None and ask is not None else None
        x,y,z = st.columns(3)
        x.metric("Best bid", f"{bid:,.8g}" if bid is not None else "—")
        y.metric("Best ask", f"{ask:,.8g}" if ask is not None else "—")
        z.metric("Bid/ask midpoint", f"{mid:,.8g}" if mid is not None else "—")
        st.caption(f"Order-book symbol: {book.get('s', pair)}")
        st.write("Top bids")
        st.dataframe(pd.DataFrame(bids[:5], columns=["Price", "Quantity"]), use_container_width=True, hide_index=True)
        st.write("Top asks")
        st.dataframe(pd.DataFrame(asks[:5], columns=["Price", "Quantity"]), use_container_width=True, hide_index=True)
        st.success("Received order-book snapshot.")
    else:
        st.info("No order-book snapshot arrived in the connection window.")
    if not candle and not book and result.get("errors"):
        st.error("Connection feedback: " + "; ".join(result["errors"]))

st.divider()
st.subheader("Scope of this update")
st.markdown("""
**Included:** CoinSwitch public Spot WebSocket connection, selected INR/USDT pair, latest 1-minute candle and order-book snapshot. No API key or API Trading activation is required.

**Not included yet:** Historical candle backfill, 5m/15m/1h/4h/1d technical signals, futures integration, all-market scanning, alerts, persistent 24/7 workers, or order execution. Those need separate verified data endpoints and testing.

This prototype does not place trades. Market data may be unavailable for inactive pairs or during exchange service interruptions.
""")
st.caption("Educational market-data prototype only. Not investment advice.")
