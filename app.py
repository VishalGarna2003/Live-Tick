# import asyncio
# import json
# import os
# import threading
# from datetime import datetime, timedelta, timezone
# from fastapi import FastAPI, WebSocket, WebSocketDisconnect
# from fastapi.responses import HTMLResponse
# import pyotp
# import requests
# from SmartApi import SmartConnect
# from SmartApi.smartWebSocketV2 import SmartWebSocketV2
# from dotenv import load_dotenv

# load_dotenv()
# app = FastAPI()
# IST = timezone(timedelta(hours=5, minutes=30))

# API_KEY = os.environ["API_KEY"]
# CLIENT_CODE = os.environ["CLIENT_CODE"]
# MPIN = os.environ["MPIN"]
# TOTP_SECRET = os.environ["TOTP_SECRET"]

# SNAP_QUOTE_MODE = 3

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

# clients = set()
# latest_ticks = {}
# main_loop = None
# token_meta = {}


# def load_scrip_master_meta() -> dict:
#     meta = dict(TOKEN_META)
#     for url in SCRIP_MASTER_URLS:
#         try:
#             resp = requests.get(url, timeout=20)
#             resp.raise_for_status()
#             for s in resp.json():
#                 exch = EXCH_MAP.get(s.get("exch_seg"))
#                 token = s.get("token")
#                 if exch and token is not None:
#                     meta[(exch, str(token))] = {
#                         "symbol": s.get("symbol", ""),
#                         "company": s.get("name", ""),
#                     }
#             print(f"Loaded scrip master: {len(meta)} entries")
#             return meta
#         except Exception as exc:
#             print(f"Scrip master failed ({url}): {exc}")
#     return meta


# def _extract_best_level(depth_list):
#     if not isinstance(depth_list, list) or not depth_list:
#         return None, None
#     top = depth_list[0] or {}
#     raw_price = top.get("price")
#     raw_qty = top.get("quantity")
#     price = round(raw_price / 100.0, 2) if isinstance(raw_price, (int, float)) and raw_price > 0 else None
#     qty = int(raw_qty) if isinstance(raw_qty, (int, float)) else None
#     return price, qty


# async def broadcast(payload: dict):
#     msg = json.dumps(payload)
#     dead = set()
#     for ws in list(clients):
#         try:
#             await ws.send_text(msg)
#         except Exception:
#             dead.add(ws)
#     clients.difference_update(dead)


# def start__ws():
#     smart_api = SmartConnect(api_key=API_KEY)
#     totp = pyotp.TOTP(TOTP_SECRET).now()
#     session = smart_api.generateSession(CLIENT_CODE, MPIN, totp)
#     if not session.get("status"):
#         raise RuntimeError(f"Login failed: {session}")

#     jwt_token = session["data"]["jwtToken"]
#     feed_token = smart_api.getfeedToken()

#     token_list = [{"exchangeType": 1, "tokens": ["10666", "18391", "324" ,"1997","438","9599","7406"]}]
#     sws = SmartWebSocketV2(jwt_token, API_KEY, CLIENT_CODE, feed_token)

#     def on_open(wsapp):
#         print("WebSocket connected")
#         sws.subscribe("stream_01", SNAP_QUOTE_MODE, token_list)

#     def on_data(wsapp, message):
#         if not isinstance(message, dict):
#             return

#         exch = str(message.get("exchange_type", ""))
#         token = str(message.get("token", ""))
#         key = f"{exch}_{token}"
#         prev = latest_ticks.get(key, {})

#         raw_ltp = message.get("last_traded_price")
#         ltp = round(raw_ltp / 100.0, 2) if isinstance(raw_ltp, (int, float)) else prev.get("ltp", 0.0)

#         buy_price, buy_qty = _extract_best_level(message.get("best_5_buy_data"))
#         sell_price, sell_qty = _extract_best_level(message.get("best_5_sell_data"))

#         if buy_price is None:
#             buy_price = prev.get("buy_price")
#             buy_qty = prev.get("buy_qty")
#         if sell_price is None:
#             sell_price = prev.get("sell_price")
#             sell_qty = prev.get("sell_qty")

#         ts_ms = message.get("exchange_timestamp", 0)
#         ts_ist = (
#             datetime.fromtimestamp(ts_ms / 1000, tz=IST).strftime("%H:%M:%S")
#             if ts_ms
#             else prev.get("time_ist", "--:--:--")
#         )

#         info = token_meta.get(
#             (exch, token), {"symbol": f"TOKEN_{token}", "company": "Unknown"}
#         )

#         payload = {
#             "key": key,
#             "symbol": info["symbol"],
#             "company": info["company"],
#             "buy_price": buy_price,
#             "buy_qty": buy_qty,
#             "sell_price": sell_price,
#             "sell_qty": sell_qty,
#             "ltp": ltp,
#             "time_ist": ts_ist,
#         }
#         latest_ticks[key] = payload

#         if main_loop and clients:
#             asyncio.run_coroutine_threadsafe(broadcast(payload), main_loop)

#     def on_error(wsapp, error):
#         print("WS ERROR:", error)

#     def on_close(wsapp):
#         print("WebSocket closed")

#     sws.on_open = on_open
#     sws.on_data = on_data
#     sws.on_error = on_error
#     sws.on_close = on_close
#     sws.connect()


# @app.on_event("startup")
# async def startup_event():
#     global main_loop, token_meta
#     main_loop = asyncio.get_running_loop()
#     token_meta = load_scrip_master_meta()
#     t = threading.Thread(target=start__ws, daemon=True)
#     t.start()


# @app.websocket("/ws")
# async def websocket_endpoint(ws: WebSocket):
#     await ws.accept()
#     clients.add(ws)
#     for snap in latest_ticks.values():
#         try:
#             await ws.send_text(json.dumps(snap))
#         except Exception:
#             break
#     try:
#         while True:
#             await ws.receive_text()
#     except WebSocketDisconnect:
#         clients.discard(ws)


# HTML = """
# <!DOCTYPE html>
# <html>
# <head>
#     <title>Live Ticks</title>
#     <style>
#         body { font-family: system-ui, sans-serif; background: #0f172a; color: #f8fafc; padding: 24px; }
#         table { width: 100%; max-width: 820px; border-collapse: collapse; margin-top: 16px; }
#         th, td { padding: 12px; border-bottom: 1px solid #334155; text-align: left; }
#         th { background: #1e293b; color: #94a3b8; }
#         .buy { color: #4ade80; font-weight: 600; }
#         .sell { color: #f87171; font-weight: 600; }
#         .qty { color: #94a3b8; font-size: 0.85rem; margin-left: 4px; }
#         .ltp { font-weight: 700; font-size: 1.1rem; }
#         .up { color: #4ade80; }
#         .down { color: #f87171; }
#     </style>
# </head>
# <body>
#     <h2>Live Ticks (Best Bid / Ask + LTP)</h2>
#     <table>
#         <thead>
#             <tr>
#                 <th>Symbol</th>
#                 <th>Company</th>
#                 <th>Buy (Qty)</th>
#                 <th>Sell (Qty)</th>
#                 <th>LTP (Rs.)</th>
#                 <th>Time (IST)</th>
#             </tr>
#         </thead>
#         <tbody id="rows"></tbody>
#     </table>

#     <script>
#         const ws = new WebSocket(`ws://${location.host}/ws`);
#         const tbody = document.getElementById("rows");
#         const prevPrices = {};

#         const fmtPrice = (v) => (typeof v === "number" ? v.toFixed(2) : "--");
#         const fmtQty = (q) => (typeof q === "number" ? `(${q})` : "");

#         ws.onmessage = (e) => {
#             const d = JSON.parse(e.data);
#             let tr = document.getElementById(d.key);
#             if (!tr) {
#                 tr = document.createElement("tr");
#                 tr.id = d.key;
#                 tr.innerHTML = `
#                     <td>${d.symbol}</td>
#                     <td>${d.company}</td>
#                     <td class="buy"></td>
#                     <td class="sell"></td>
#                     <td class="ltp"></td>
#                     <td class="time"></td>
#                 `;
#                 tbody.appendChild(tr);
#             }

#             tr.querySelector(".buy").innerHTML = `${fmtPrice(d.buy_price)}<span class="qty">${fmtQty(d.buy_qty)}</span>`;
#             tr.querySelector(".sell").innerHTML = `${fmtPrice(d.sell_price)}<span class="qty">${fmtQty(d.sell_qty)}</span>`;

#             const ltpCell = tr.querySelector(".ltp");
#             const oldPrice = prevPrices[d.key];
#             if (oldPrice !== undefined && typeof d.ltp === "number") {
#                 ltpCell.className = d.ltp > oldPrice ? "ltp up" : d.ltp < oldPrice ? "ltp down" : "ltp";
#             }
#             prevPrices[d.key] = d.ltp;
#             ltpCell.textContent = fmtPrice(d.ltp);
#             tr.querySelector(".time").textContent = d.time_ist || "--:--:--";
#         };
#     </script>
# </body>
# </html>
# """


# @app.get("/")
# async def index():
#     return HTMLResponse(HTML)

import asyncio
import json
import os
import threading
from datetime import datetime, timedelta, timezone
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
import pyotp
import requests
from SmartApi import SmartConnect
from SmartApi.smartWebSocketV2 import SmartWebSocketV2
from dotenv import load_dotenv

load_dotenv()
app = FastAPI()
IST = timezone(timedelta(hours=5, minutes=30))

API_KEY = os.environ["API_KEY"]
CLIENT_CODE = os.environ["CLIENT_CODE"]
MPIN = os.environ["MPIN"]
TOTP_SECRET = os.environ["TOTP_SECRET"]

SNAP_QUOTE_MODE = 3
EQUITY_TOKENS = ["10666", "18391", "324", "1997", "438", "9599", "7406"]

TOKEN_META = {
    ("1", "2885"): {"symbol": "RELIANCE-EQ", "company": "Reliance Industries Ltd"},
    ("1", "1594"): {"symbol": "INFY-EQ", "company": "Infosys Ltd"},
    ("1", "1333"): {"symbol": "HDFCBANK-EQ", "company": "HDFC Bank Ltd"},
}

EXCH_MAP = {"NSE": "1", "BSE": "3", "NFO": "2", "MCX": "5"}
SCRIP_MASTER_URLS = [
    "https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json",
    "https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json",
]

clients = set()
latest_ticks = {}
eq_to_fut = {}
fut_to_eq = {}
main_loop = None
token_meta = {}


def _parse_expiry(exp_str: str):
    if not exp_str:
        return None
    for fmt in ("%d%b%Y", "%d-%b-%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(exp_str.strip().upper(), fmt).date()
        except ValueError:
            continue
    return None


def load_scrip_master_and_futures(eq_tokens: list[str]):
    meta = dict(TOKEN_META)
    scrip_data = None

    for url in SCRIP_MASTER_URLS:
        try:
            resp = requests.get(url, timeout=25)
            resp.raise_for_status()
            scrip_data = resp.json()
            print(f"Loaded scrip master: {len(scrip_data)} entries")
            break
        except Exception as exc:
            print(f"Scrip master failed ({url}): {exc}")

    eq_map = {}
    fut_candidates = {}
    today_ist = datetime.now(IST).date()

    if scrip_data:
        for s in scrip_data:
            exch_seg = s.get("exch_seg")
            exch = EXCH_MAP.get(exch_seg)
            token = str(s.get("token", ""))
            if not exch or not token:
                continue

            symbol = s.get("symbol", "")
            name = (s.get("name") or "").strip().upper()
            meta[(exch, token)] = {"symbol": symbol, "company": s.get("name", "")}

            if exch_seg == "NSE" and token in eq_tokens:
                eq_map[token] = name

            if exch_seg == "NFO" and s.get("instrumenttype") == "FUTSTK":
                exp_date = _parse_expiry(s.get("expiry", ""))
                if exp_date and exp_date >= today_ist and name:
                    existing = fut_candidates.get(name)
                    if existing is None or exp_date < existing["expiry"]:
                        fut_candidates[name] = {
                            "expiry": exp_date,
                            "token": token,
                            "symbol": symbol,
                            "expiry_str": s.get("expiry", ""),
                        }

    resolved_eq_to_fut = {}
    resolved_fut_to_eq = {}
    for eq_tok in eq_tokens:
        underlying = eq_map.get(eq_tok)
        fut = fut_candidates.get(underlying) if underlying else None
        if fut:
            fut_key = f"2_{fut['token']}"
            resolved_eq_to_fut[f"1_{eq_tok}"] = fut_key
            resolved_fut_to_eq[fut_key] = f"1_{eq_tok}"
            meta[("2", fut["token"])] = {
                "symbol": fut["symbol"],
                "company": f"{underlying} FUT ({fut['expiry_str']})",
            }
        else:
            print(f"No active FUTSTK found for equity token {eq_tok} ({underlying})")

    return meta, resolved_eq_to_fut, resolved_fut_to_eq


def _extract_best_level(depth_list):
    if not isinstance(depth_list, list) or not depth_list:
        return None, None
    top = depth_list[0] or {}
    raw_price = top.get("price")
    raw_qty = top.get("quantity")
    price = round(raw_price / 100.0, 2) if isinstance(raw_price, (int, float)) and raw_price > 0 else None
    qty = int(raw_qty) if isinstance(raw_qty, (int, float)) else None
    return price, qty


async def broadcast(payload: dict):
    msg = json.dumps(payload)
    dead = set()
    for ws in list(clients):
        try:
            await ws.send_text(msg)
        except Exception:
            dead.add(ws)
    clients.difference_update(dead)


def start__ws():
    smart_api = SmartConnect(api_key=API_KEY)
    totp = pyotp.TOTP(TOTP_SECRET).now()
    session = smart_api.generateSession(CLIENT_CODE, MPIN, totp)
    if not session.get("status"):
        raise RuntimeError(f"Login failed: {session}")

    jwt_token = session["data"]["jwtToken"]
    feed_token = smart_api.getfeedToken()

    fut_tokens = [k.split("_", 1)[1] for k in eq_to_fut.values()]
    token_list = [{"exchangeType": 1, "tokens": EQUITY_TOKENS}]
    if fut_tokens:
        token_list.append({"exchangeType": 2, "tokens": fut_tokens})

    sws = SmartWebSocketV2(jwt_token, API_KEY, CLIENT_CODE, feed_token)

    def on_open(wsapp):
        print(f"WebSocket connected | EQ={len(EQUITY_TOKENS)} | FUT={len(fut_tokens)}")
        sws.subscribe("stream_01", SNAP_QUOTE_MODE, token_list)

    def on_data(wsapp, message):
        if not isinstance(message, dict):
            return

        exch = str(message.get("exchange_type", ""))
        token = str(message.get("token", ""))
        key = f"{exch}_{token}"
        prev = latest_ticks.get(key, {})

        raw_ltp = message.get("last_traded_price")
        ltp = round(raw_ltp / 100.0, 2) if isinstance(raw_ltp, (int, float)) else prev.get("ltp", 0.0)

        buy_price, buy_qty = _extract_best_level(message.get("best_5_buy_data"))
        sell_price, sell_qty = _extract_best_level(message.get("best_5_sell_data"))

        if buy_price is None:
            buy_price = prev.get("buy_price")
            buy_qty = prev.get("buy_qty")
        if sell_price is None:
            sell_price = prev.get("sell_price")
            sell_qty = prev.get("sell_qty")

        ts_ms = message.get("exchange_timestamp", 0)
        ts_ist = (
            datetime.fromtimestamp(ts_ms / 1000, tz=IST).strftime("%H:%M:%S")
            if ts_ms
            else prev.get("time_ist", "--:--:--")
        )

        info = token_meta.get(
            (exch, token), {"symbol": f"TOKEN_{token}", "company": "Unknown"}
        )

        if exch == "2":
            segment = "FNO"
            group_key = fut_to_eq.get(key, key)
        else:
            segment = "EQ"
            group_key = key

        payload = {
            "key": key,
            "group_key": group_key,
            "segment": segment,
            "symbol": info["symbol"],
            "company": info["company"],
            "buy_price": buy_price,
            "buy_qty": buy_qty,
            "sell_price": sell_price,
            "sell_qty": sell_qty,
            "ltp": ltp,
            "time_ist": ts_ist,
        }
        latest_ticks[key] = payload

        if main_loop and clients:
            asyncio.run_coroutine_threadsafe(broadcast(payload), main_loop)

    def on_error(wsapp, error):
        print("WS ERROR:", error)

    def on_close(wsapp):
        print("WebSocket closed")

    sws.on_open = on_open
    sws.on_data = on_data
    sws.on_error = on_error
    sws.on_close = on_close
    sws.connect()


@app.on_event("startup")
async def startup_event():
    global main_loop, token_meta, eq_to_fut, fut_to_eq
    main_loop = asyncio.get_running_loop()
    token_meta, eq_to_fut, fut_to_eq = load_scrip_master_and_futures(EQUITY_TOKENS)
    t = threading.Thread(target=start__ws, daemon=True)
    t.start()


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    for snap in latest_ticks.values():
        try:
            await ws.send_text(json.dumps(snap))
        except Exception:
            break
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        clients.discard(ws)


HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Live Equity & Futures</title>
    <style>
        body { font-family: system-ui, sans-serif; background: #0f172a; color: #f8fafc; padding: 20px; }
        .grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 18px; }
        @media (max-width: 1100px) { .grid { grid-template-columns: 1fr; } }
        .box { background: #111827; border: 1px solid #334155; border-radius: 10px; padding: 14px; }
        .box h3 { margin: 0 0 10px 0; font-size: 1rem; color: #e2e8f0; }
        table { width: 100%; border-collapse: collapse; font-size: 0.9rem; }
        th, td { padding: 9px 8px; border-bottom: 1px solid #1e293b; text-align: left; }
        th { background: #1e293b; color: #94a3b8; }
        .buy { color: #4ade80; font-weight: 600; }
        .sell { color: #f87171; font-weight: 600; }
        .qty { color: #94a3b8; font-size: 0.8rem; margin-left: 3px; }
        .ltp { font-weight: 700; }
        .up { color: #4ade80; }
        .down { color: #f87171; }
    </style>
</head>
<body>
    <h2>Live Ticks — Equity & Current-Month Futures (Parallel)</h2>
    <div class="grid">
        <div class="box">
            <h3>Equity (NSE Cash)</h3>
            <table>
                <thead>
                    <tr><th>Symbol</th><th>Buy (Qty)</th><th>Sell (Qty)</th><th>LTP</th><th>Time</th></tr>
                </thead>
                <tbody id="eq-rows"></tbody>
            </table>
        </div>
        <div class="box">
            <h3>F&O Futures (Nearest Expiry)</h3>
            <table>
                <thead>
                    <tr><th>Contract</th><th>Buy (Qty)</th><th>Sell (Qty)</th><th>LTP</th><th>Time</th></tr>
                </thead>
                <tbody id="fno-rows"></tbody>
            </table>
        </div>
    </div>

    <script>
        const ws = new WebSocket(`ws://${location.host}/ws`);
        const prevPrices = {};

        const fmtPrice = (v) => (typeof v === "number" ? v.toFixed(2) : "--");
        const fmtQty = (q) => (typeof q === "number" ? `(${q})` : "");

        function upsertRow(tbodyId, d) {
            const tbody = document.getElementById(tbodyId);
            const rowId = `${d.segment}_${d.group_key}`;
            let tr = document.getElementById(rowId);
            if (!tr) {
                tr = document.createElement("tr");
                tr.id = rowId;
                tr.innerHTML = `
                    <td title="${d.company}">${d.symbol}</td>
                    <td class="buy"></td>
                    <td class="sell"></td>
                    <td class="ltp"></td>
                    <td class="time"></td>
                `;
                tbody.appendChild(tr);
            }
            tr.querySelector("td").textContent = d.symbol;
            tr.querySelector(".buy").innerHTML = `${fmtPrice(d.buy_price)}<span class="qty">${fmtQty(d.buy_qty)}</span>`;
            tr.querySelector(".sell").innerHTML = `${fmtPrice(d.sell_price)}<span class="qty">${fmtQty(d.sell_qty)}</span>`;

            const ltpCell = tr.querySelector(".ltp");
            const oldPrice = prevPrices[d.key];
            if (oldPrice !== undefined && typeof d.ltp === "number") {
                ltpCell.className = d.ltp > oldPrice ? "ltp up" : d.ltp < oldPrice ? "ltp down" : "ltp";
            }
            prevPrices[d.key] = d.ltp;
            ltpCell.textContent = fmtPrice(d.ltp);
            tr.querySelector(".time").textContent = d.time_ist || "--:--:--";
        }

        ws.onmessage = (e) => {
            const d = JSON.parse(e.data);
            if (d.segment === "FNO") {
                upsertRow("fno-rows", d);
            } else {
                upsertRow("eq-rows", d);
            }
        };
    </script>
</body>
</html>
"""


@app.get("/")
async def index():
    return HTMLResponse(HTML)
