import time
from datetime import datetime, timezone

import pandas as pd
import socketio
import streamlit as st

st.set_page_config(page_title="CTI | CoinSwitch Intelligence", page_icon="📈", layout="wide")
st.title("📈 CTI — CoinSwitch Trading Intelligence")
st.caption("CoinSwitch PRO public Spot market-data test • No API key • No orders")

PAIRS = {
    "BTC / INR": "BTC,INR",
    "ETH / INR": "ETH,INR",
    "XRP / INR": "XRP,INR",
    "SOL / INR": "SOL,INR",
    "ADA / INR": "ADA,INR",
    "DOGE / INR": "DOGE,INR",
    "BTC / USDT": "BTC,USDT",
    "ETH / USDT": "ETH,USDT",
    "XRP / USDT": "XRP,USDT",
    "SOL / USDT": "SOL,USDT",
}

def fetch_public_spot(pair: str, wait_seconds: int = 20):
    """CoinSwitch documented Spot Socket.IO v4 public feed."""
    sio = socketio.Client(
        reconnection=False,
        logger=False,
        engineio_logger=False,
        request_timeout=15,
    )
    received = {
        "candle": None,
        "book": None,
        "acks": [],
        "errors": [],
        "connected": False,
    }
    namespace = "/coinswitchx"

    @sio.on("FETCH_CANDLESTICK_CS_PRO", namespace=namespace)
    def on_candle(data):
        if isinstance(data, dict):
            if "success" in data:
                received["acks"].append({"stream": "candlestick", "message": data})
            else:
                received["candle"] = data

    @sio.on("FETCH_ORDER_BOOK_CS_PRO", namespace=namespace)
    def on_book(data):
        if isinstance(data, dict):
            if "success" in data:
                received["acks"].append({"stream": "order book", "message": data})
            else:
                received["book"] = data

    @sio.event(namespace=namespace)
    def connect():
        received["connected"] = True
        sio.emit(
            "FETCH_CANDLESTICK_CS_PRO",
            {"event": "subscribe", "pair": pair},
            namespace=namespace,
        )
        sio.emit(
            "FETCH_ORDER_BOOK_CS_PRO",
            {"event": "subscribe", "pair": pair},
            namespace=namespace,
        )

    @sio.event(namespace=namespace)
    def connect_error(data):
        received["errors"].append(str(data))

    try:
        sio.connect(
            "https://ws.coinswitch.co",
            namespaces=[namespace],
            transports=["websocket"],
            socketio_path="/pro/realtime-rates-socket/spot/coinswitchx",
            wait=True,
            wait_timeout=20,
        )
        deadline = time.time() + wait_seconds
        while time.time() < deadline:
            if received["candle"] is not None and received["book"] is not None:
                break
            time.sleep(0.2)
    finally:
        if sio.connected:
            sio.disconnect()
    return received

def as_float(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None

with st.sidebar:
    st.header("Market settings")
    pair_label = st.selectbox("CoinSwitch spot pair", list(PAIRS.keys()))
    pair = PAIRS[pair_label]
    st.success("Primary exchange: CoinSwitch PRO")
    st.caption("Public Spot feed only. No API key, API consent or trading permission is needed.")
    st.warning("This is a connection test. It does not place orders.")

st.subheader("CoinSwitch public market feed")
st.write(f"Selected pair: **{pair_label}**")

if st.button("Fetch latest CoinSwitch data", type="primary", use_container_width=True):
    with st.spinner("Connecting to CoinSwitch public Spot feed…"):
        try:
            result = fetch_public_spot(pair)
            st.session_state["cs_result"] = result
            st.session_state["cs_pair"] = pair_label
            st.session_state["cs_time"] = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
        except Exception as exc:
            st.error(f"Connection error: {type(exc).__name__}: {exc}")
            st.info("The app could not complete the documented Socket.IO connection. No account credentials are involved.")

result = st.session_state.get("cs_result")
if result and st.session_state.get("cs_pair") == pair_label:
    st.caption(f"Checked at {st.session_state.get('cs_time')}")
    if result["connected"]:
        st.success("Socket.IO namespace connected. Checking subscribed data streams…")
    else:
        st.error("Socket.IO namespace did not connect.")

    candle = result.get("candle")
    if candle:
        open_p = as_float(candle.get("o"))
        high = as_float(candle.get("h"))
        low = as_float(candle.get("l"))
        close = as_float(candle.get("c"))
        volume = as_float(candle.get("volume"))
        c1, c2, c3, c4 = st.columns(4)
        c1.metric("Latest 1m close", f"{close:,.8g}" if close is not None else "—")
        c2.metric("Open", f"{open_p:,.8g}" if open_p is not None else "—")
        c3.metric("High / Low", f"{high:,.8g} / {low:,.8g}" if high is not None and low is not None else "—")
        c4.metric("Volume", f"{volume:,.8g}" if volume is not None else "—")
        st.success("Candlestick update received.")
        st.json(candle)
    else:
        st.warning("No candle update arrived in the 20-second test window. CoinSwitch documents this stream as trade-triggered, so a candle may not arrive if no new trade occurs during the test.")

    book = result.get("book")
    if book:
        bids = book.get("bids") or []
        asks = book.get("asks") or []
        bid = as_float(bids[0][0]) if bids and bids[0] else None
        ask = as_float(asks[0][0]) if asks and asks[0] else None
        mid = (bid + ask) / 2 if bid is not None and ask is not None else None
        c1, c2, c3 = st.columns(3)
        c1.metric("Best bid", f"{bid:,.8g}" if bid is not None else "—")
        c2.metric("Best ask", f"{ask:,.8g}" if ask is not None else "—")
        c3.metric("Bid/ask midpoint", f"{mid:,.8g}" if mid is not None else "—")
        st.write("Top bids")
        st.dataframe(pd.DataFrame(bids[:5], columns=["Price", "Quantity"]), use_container_width=True, hide_index=True)
        st.write("Top asks")
        st.dataframe(pd.DataFrame(asks[:5], columns=["Price", "Quantity"]), use_container_width=True, hide_index=True)
        st.success("Order-book snapshot received.")
    else:
        st.warning("No order-book snapshot received in the test window.")

    if result["acks"]:
        with st.expander("CoinSwitch subscription acknowledgements"):
            st.json(result["acks"])
    if result["errors"]:
        st.error("Connection feedback: " + " | ".join(result["errors"]))

st.divider()
st.subheader("About this test")
st.markdown("""
This version uses CoinSwitch's documented Spot Socket.IO v4 connection path, including the exchange-specific `coinswitchx` path segment.

- Public market data only; no API key is required.
- Spot pairs use `BASE,QUOTE`, for example `BTC,INR`.
- The order book should update when the book changes.
- Candlesticks are 1-minute updates delivered when trades occur.
- No historical backfill, indicator signals, futures, notifications, background 24/7 worker, or order execution is included yet.
""")
st.caption("Educational market-data prototype only. Verify prices on CoinSwitch before making any trading decision.")
