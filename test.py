import asyncio, json, websockets
from your_apidata_module import ApiData

CLIENTS = set()

async def broadcast(event_name, payload):
    if not CLIENTS:
        return
    msg = json.dumps({"event": event_name, "data": payload, "ts": asyncio.get_running_loop().time()})
    await asyncio.gather(*(c.send(msg) for c in list(CLIENTS)), return_exceptions=True)

async def ws_handler(ws):
    CLIENTS.add(ws)
    try:
        await ws.wait_closed()
    finally:
        CLIENTS.discard(ws)

async def main():
    loop = asyncio.get_running_loop()
    api = ApiData()
    api.on_trade_update(lambda msg: asyncio.run_coroutine_threadsafe(broadcast("t", msg), loop))
    api.on_greeks_update(lambda msg: asyncio.run_coroutine_threadsafe(broadcast("G", msg), loop))

    res = await api.initialize("GpzdTdDD7j8wBIanm64QD33VgMo=", "greeks.accelpix.in")
    print("INIT:", res, flush=True)
    if res == "ok":
        await api.subscribeAll(["NIFTY25JUN24550PE"])

    async with websockets.serve(ws_handler, "0.0.0.0", 8765):
        await asyncio.Event().wait()

asyncio.run(main())
