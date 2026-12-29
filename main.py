#    export API_KEY="DudUPV4S"
#    export CLIENT_CODE="A556000"
#    export MPIN="9928"
#    export TOTP_SECRET="2JREMUQNBZJZ62HC5ZWULWS4HE"
# uvicorn app:app --host 0.0.0.0 --port 8000 --reload --ws wsproto
# import os
# from datetime import datetime, timedelta, timezone
# import pyotp
# import requests
# from SmartApi import SmartConnect
# from SmartApi.smartWebSocketV2 import SmartWebSocketV2

# IST = timezone(timedelta(hours=5, minutes=30))

# API_KEY = os.environ["API_KEY"]
# CLIENT_CODE = os.environ["CLIENT_CODE"]
# MPIN = os.environ["MPIN"]
# TOTP_SECRET = os.environ["TOTP_SECRET"]

# # Manual fallback mapping (agar Scrip Master download fail ho)
# TOKEN_META = {
#     ("1", "2885"): {"symbol": "RELIANCE-EQ", "company": "Reliance Industries Ltd"},
#     ("1", "1594"): {"symbol": "INFY-EQ", "company": "Infosys Ltd"},
#     ("1", "1333"): {"symbol": "HDFCBANK-EQ", "company": "HDFC Bank Ltd"},
# }

# EXCH_MAP = {"NSE": "1", "BSE": "3", "NFO": "2", "MCX": "5"}
# SCRIP_MASTER_URLS = [
#     "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
#     "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",
# ]


# def load_scrip_master_meta() -> dict:
#     meta = dict(TOKEN_META)
#     for url in SCRIP_MASTER_URLS:
#         try:
#             resp = requests.get(url, timeout=20)
#             resp.raise_for_status()
#             scrips = resp.json()
#             for s in scrips:
#                 exch = EXCH_MAP.get(s.get("exch_seg"))
#                 token = s.get("token")
#                 if exch and token is not None:
#                     meta[(exch, str(token))] = {
#                         "symbol": s.get("symbol", ""),
#                         "company": s.get("name", ""),
#                     }
#             print(f"Loaded scrip master from: {url} ({len(meta)} entries)")
#             return meta
#         except Exception as exc:
#             print(f"Scrip master fetch failed ({url}): {exc}")
#     print("Using fallback TOKEN_META only.")
#     return meta


# def main():
#     token_meta = load_scrip_master_meta()

#     # 1. Session & Tokens
#     smart_api = SmartConnect(api_key=API_KEY)
#     totp = pyotp.TOTP(TOTP_SECRET).now()

#     session = smart_api.generateSession(CLIENT_CODE, MPIN, totp)
#     if not session.get("status"):
#         raise RuntimeError(f"Login failed: {session}")

#     jwt_token = session["data"]["jwtToken"]
#     feed_token = smart_api.getfeedToken()

#     profile = smart_api.getProfile(session["data"]["refreshToken"])
#     print("Logged in user:", profile.get("data", {}).get("name"))

#     # 2. WebSocket 2.0 Setup
#     # exchangeType: 1 = NSE_CM, 2 = NSE_FO, 3 = BSE_CM, 4 = BSE_FO, 5 = MCX_FO
#     # mode: 1 = LTP, 2 = QUOTE, 3 = SNAP_QUOTE
#     token_list = [
#         {"exchangeType": 1, "tokens": ["10666", "18391", "324" ,"1997","438","9599","7406"]}
#     ]
#     correlation_id = "stream_01"
#     latest_prices = {}

#     sws = SmartWebSocketV2(jwt_token, API_KEY, CLIENT_CODE, feed_token)

#     def on_open(wsapp):
#         print("WebSocket connected")
#         sws.subscribe(correlation_id, 1, token_list)

#     def on_data(wsapp, message):
#         exch = str(message.get("exchange_type", ""))
#         token = str(message.get("token", ""))
#         ltp_paise = message.get("last_traded_price", 0)
#         ltp = ltp_paise / 100.0
#         seq = message.get("sequence_number")
#         ts_ms = message.get("exchange_timestamp", 0)

#         info = token_meta.get(
#             (exch, token),
#             {"symbol": f"TOKEN_{token}", "company": "Unknown"},
#         )
#         ts_ist = (
#             datetime.fromtimestamp(ts_ms / 1000, tz=IST).strftime("%H:%M:%S")
#             if ts_ms
#             else "--:--:--"
#         )

#         key = (exch, token)
#         latest_prices[key] = {
#             "symbol": info["symbol"],
#             "company": info["company"],
#             "ltp": ltp,
#             "seq": seq,
#             "time_ist": ts_ist,
#         }

#         print(
#             f"[{ts_ist}] {info['symbol']} ({info['company']}) "
#             f"-> Rs.{ltp:.2f} | seq={seq}"
#         )

#     def on_error(wsapp, error):
#         print("WS ERROR:", error)

#     def on_close(wsapp):
#         print("WebSocket closed")

#     sws.on_open = on_open
#     sws.on_data = on_data
#     sws.on_error = on_error
#     sws.on_close = on_close

#     sws.connect()


# if __name__ == "__main__":
#     main()




API_KEY = "GpzdTdDD7j8wBIanm64QD33VgMo="
API_HOST = "apidata.accelpix.in"

import asyncio
import os
from pix_apidata import *

# API_KEY  = os.environ["ACCELPIX_API_KEY"]
API_HOST = "apidata.accelpix.in"

api = apidata_lib.ApiData()

def on_trade(msg):
    t = apidata_models.Trade(msg)
    print(f"[TRADE] {t.ticker:20} ₹{t.price} | Vol:{t.volume} OI:{t.oi}")

def on_trade_snapshot(msg):
    t = apidata_models.Trade(msg)
    print(f"[SNAP]  {t.ticker:20} ₹{t.price} (last known)")

def on_best(msg):
    b = apidata_models.Best(msg)
    print(f"[BEST]  Bid:₹{b.bidPrice}×{b.bidQty}  Ask:₹{b.askPrice}×{b.askQty}")

def on_refs(msg):
    r = apidata_models.Refs(msg)
    print(f"[REFS]  {r.ticker} price={r.price}")

def on_srefs(msg):
    s = apidata_models.RefsSnapshot(msg)
    print(f"[OHLC]  {s.ticker} O:{s.open} H:{s.high} L:{s.low} C:{s.close}")

async def main():
    api.on_connection_started(lambda: print("✅ Connected to Accelpix"))
    api.on_connection_stopped(lambda: print("❌ Disconnected"))

    api.on_trade_update(on_trade)
    api.on_tradeSnapshot_update(on_trade_snapshot)
    api.on_best_update(on_best)
    api.on_refs_update(on_refs)
    api.on_srefs_update(on_srefs)

    await api.initialize(API_KEY, API_HOST)

    print("Subscribing to live data...")
    await api.subscribeAll(["NIFTY-1", "BANKNIFTY-1"])
    # Update the expiry string to a current active contract if needed:
    # await api.subscribeOptionChainRange("NIFTY", "20261231", 10)

    print("🚀 Live. Waiting for data (Ctrl+C to stop)...")
    await asyncio.Event().wait()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n👋 Stopped.")


