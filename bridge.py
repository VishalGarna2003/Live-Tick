import asyncio
import json
import logging
import os
import sys
import time
from urllib.parse import quote

import websockets
from signalrcore_async.hub_connection_builder import HubConnectionBuilder

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

API_TOKEN = "GpzdTdDD7j8wBIanm64QD33VgMo="
API_HOST = os.getenv("ACCELPIX_HOST", "greeks.accelpix.in").strip()
WS_HOST = "0.0.0.0"
WS_PORT = 8765

SYMBOLS = [
    "NIFTY25JUN24550PE",
    "NIFTY25JUN24600CE",
    "BANKNIFTY25JUN52000CE",
    "FINNIFTY25JUN23500PE",
]


class ApiData:
    """SignalR client for Accelpix live market data."""

    def __init__(self):
        self.connection = None
        self.connection_started = None
        self.connection_stopped = None
        self.on_trade = None
        self.on_tradeSnapshot = None
        self.on_best = None
        self.on_refs = None
        self.on_srefs = None
        self.on_greeks = None
        self.on_greekSnapshot = None
        self.IsConnectionEstablished = False

    async def initialize(self, api_token: str, api_host: str) -> str:
        encoded_token = quote(api_token)
        hub_url = f"wss://{api_host}/api/fda/apidata/stream?api_token={encoded_token}"

        self.connection = HubConnectionBuilder().with_url(hub_url).build()

        if self.connection_stopped:
            self.connection.on_close(self.connection_stopped)
        if self.connection_started:
            self.connection.on_open(self.connection_started)

        try:
            await self.connection.start()
            logging.info("SignalR connection established: %s", api_host)

            self.connection.on("_t", self.on_tradeSnapshot_handler)
            self.connection.on("t", self.on_trade_handler)
            self.connection.on("_b", self.on_best_handler)
            self.connection.on("b", self.on_best_handler)
            self.connection.on("_r", self.on_srefs_handler)
            self.connection.on("f", self.on_refs_handler)
            self.connection.on("_G", self.on_greekSnapshot_handler)
            self.connection.on("G", self.on_greeks_handler)

            self.IsConnectionEstablished = True
            return "ok"
        except Exception as err:
            logging.exception("SignalR initialize failed: %s", err)
            self.IsConnectionEstablished = False
            return "not_ok"

    async def disconnect(self):
        if not self.IsConnectionEstablished or self.connection is None:
            return
        await self.connection.stop()
        self.IsConnectionEstablished = False

    def on_connection_started(self, callback):
        self.connection_started = callback

    def on_connection_stopped(self, callback):
        self.connection_stopped = callback

    def on_trade_handler(self, msg):
        if self.on_trade:
            self.on_trade(msg)

    def on_tradeSnapshot_handler(self, msg):
        if self.on_tradeSnapshot:
            self.on_tradeSnapshot(msg)

    def on_best_handler(self, msg):
        if self.on_best:
            self.on_best(msg)

    def on_refs_handler(self, msg):
        if self.on_refs:
            self.on_refs(msg)

    def on_srefs_handler(self, msg):
        if self.on_srefs:
            self.on_srefs(msg)

    def on_greekSnapshot_handler(self, msg):
        if self.on_greekSnapshot:
            self.on_greekSnapshot(msg)

    def on_greeks_handler(self, msg):
        if self.on_greeks:
            self.on_greeks(msg)

    def on_trade_update(self, callback):
        self.on_trade = callback

    def on_tradeSnapshot_update(self, callback):
        self.on_tradeSnapshot = callback

    def on_best_update(self, callback):
        self.on_best = callback

    def on_refs_update(self, callback):
        self.on_refs = callback

    def on_srefs_update(self, callback):
        self.on_srefs = callback

    def on_greekSnapshot_update(self, callback):
        self.on_greekSnapshot = callback

    def on_greeks_update(self, callback):
        self.on_greeks = callback

    async def subscribeAll(self, syms):
        if self.connection:
            await self.connection.invoke("SubscribeAll", [syms])

    async def subscribeTrade(self, syms):
        if self.connection:
            await self.connection.invoke("Ticks", [syms])

    async def subscribeBestAndRefs(self, syms):
        if self.connection:
            await self.connection.invoke("Others", [syms])

    async def unsubscribeAll(self, syms):
        if self.connection:
            await self.connection.invoke("UnsubscribeAll", [syms])

    async def subscribeGreeks(self, syms):
        if self.connection:
            await self.connection.invoke("SubscribeGreeks", [syms])


CLIENTS = set()


async def broadcast(event_name: str, payload):
    if not CLIENTS:
        return
    envelope = json.dumps(
        {
            "event": event_name,
            "data": payload,
            "bridge_ts": int(time.time() * 1000),
        },
        default=str,
    )
    await asyncio.gather(
        *(client.send(envelope) for client in list(CLIENTS)),
        return_exceptions=True,
    )


async def ws_handler(websocket):
    CLIENTS.add(websocket)
    logging.info("Phone connected (%d active)", len(CLIENTS))
    try:
        await websocket.wait_closed()
    finally:
        CLIENTS.discard(websocket)
        logging.info("Phone disconnected (%d active)", len(CLIENTS))


async def main():
    if not API_TOKEN:
        logging.error("Set ACCELPIX_KEY environment variable before running bridge.py")
        sys.exit(1)

    loop = asyncio.get_running_loop()
    api = ApiData()

    def forward(event_name: str, msg):
        print(f"[{event_name}] {msg}", flush=True)
        asyncio.run_coroutine_threadsafe(broadcast(event_name, msg), loop)

    api.on_trade_update(lambda msg: forward("t", msg))
    api.on_tradeSnapshot_update(lambda msg: forward("_t", msg))
    api.on_best_update(lambda msg: forward("b", msg))
    api.on_greeks_update(lambda msg: forward("G", msg))
    api.on_greekSnapshot_update(lambda msg: forward("_G", msg))

    status = await api.initialize(API_TOKEN, API_HOST)
    logging.info("INIT status: %s", status)
    if status == "ok":
        await api.subscribeAll(SYMBOLS)
        logging.info("Subscribed to: %s", SYMBOLS)

    async with websockets.serve(ws_handler, WS_HOST, WS_PORT):
        logging.info("Bridge WS listening on ws://%s:%d", WS_HOST, WS_PORT)
        try:
            await asyncio.Event().wait()
        finally:
            await api.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
