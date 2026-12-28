import logging
import time
from truedata import TD_live

# 1. Initialize the TrueData live WebSocket object
USERNAME = "YOUR_TRUEDATA_USERNAME"
PASSWORD = "YOUR_TRUEDATA_PASSWORD"

td_obj = TD_live(USERNAME, PASSWORD, log_level=logging.DEBUG)

# 2. Define symbols to subscribe to
symbols = ["RELIANCE", "TCS", "NIFTY-I"]

# 3. Register real-time WebSocket callbacks (do NOT put infinite loops inside these)
@td_obj.trade_callback
def my_tick_data(tick_data):
    print(f"[TICK] {tick_data.symbol} | LTP: {tick_data.ltp} | Time: {tick_data.timestamp}")

@td_obj.one_min_bar_callback
def my_one_min_bar_data(bar_data):
    print(f"[1-MIN BAR] {bar_data.symbol} | Close: {bar_data.close} | Vol: {bar_data.volume}")

@td_obj.bidask_callback
def my_bidask_data(bidask_data):
    print(f"[BID/ASK] {bidask_data.symbol} | Bid: {bidask_data.best_bid_price} | Ask: {bidask_data.best_ask_price}")

# 4. Start live streaming for the symbols
td_obj.start_live_data(symbols)

# Give the WebSocket a moment to connect and receive the first ticks
time.sleep(2)

# 5. Keep the main thread alive (and optionally read from td_obj.live_data dict)
try:
    while True:
        # Safely read the latest cached tick using dot access
        for sym in symbols:
            if sym in td_obj.live_data:
                ltp = td_obj.live_data[sym].ltp
                timestamp = td_obj.live_data[sym].timestamp
                print(f"[CACHE] {sym} -> LTP: {ltp} at {timestamp}")
        time.sleep(1)

except KeyboardInterrupt:
    print("\nStopping live data...")
    td_obj.stop_live_data(symbols)
    td_obj.disconnect()
    print("Disconnected.")