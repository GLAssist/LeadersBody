from cProfile import label
from urllib.parse import urlparse
from enum import Enum
import asyncio, json, os
from pathlib import Path
import websockets
import numpy as np
from NiftyIndexCandles import GetScriptOHLC
import redis.asyncio as redis
from collections import defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo
from dotenv import load_dotenv
from websockets.headers import T

load_dotenv()

IST = ZoneInfo("Asia/Kolkata")
CLIENTS = set()
LATEST = None          # last payload, sent to new clients on connect

#  Loading Environment
ENCTOKEN = os.getenv("ENCTOKEN")
USER = os.getenv("USER_ID")
SERVER = os.getenv("SERVER")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
REDIS_CLIENT = redis.Redis.from_url(REDIS_URL, decode_responses=True)
Symbols = json.loads(Path("index_scripts.json").read_text(encoding="utf-8"))
CandleStore = {}
stream_data = defaultdict(list)

async def ReadRedisCandles(websocket):
    """Read fresh candles from Redis and send them to the connected client."""
    flag = await REDIS_CLIENT.get("IndexFreshFlag")
    if flag is None:
        print("IndexFreshFlag is missing in Redis; skipping candle read.")
        return False

    if flag == "1":
        for stock in Symbols:
            symbol = stock["tradingsymbol"]
            candles_json = await REDIS_CLIENT.get(f"nifty:candles:{symbol}")
            CandleStore[symbol] = json.loads(candles_json) if candles_json else []

            candles_hl_json = await REDIS_CLIENT.get(f"nifty:candlesHL:{symbol}")
            if candles_hl_json:
                CandleStore[f"{symbol}_HL"] = json.loads(candles_hl_json)

        await websocket.send(json.dumps({"IndexCandles": CandleStore}))

        await REDIS_CLIENT.set("IndexFreshFlag", 0)
        print("Fresh data read from Redis and sent to client.")

    # The flag's existence enables sentiment calculation. Its value only
    # controls whether the local candle store needs refreshing.
    return True

def SentimentMatrix(streamdata):
    matrix = defaultdict(list)

    for symbol, prices in streamdata.items():
        candles = CandleStore.get(symbol, [])[-3:]
        
        if  len(candles) == 3:
            highs = [candle[2] for candle in candles]
            lows = [candle[3] for candle in candles]
            MAX = max(highs)
            MIN = min(lows)
            rel_position = (prices - MIN) / (MAX - MIN) if (MAX - MIN) != 0 else 0.5

            for i in (1, 2):
                hh = highs[i] > highs[i-1]
                lh = lows[i] > lows[i-1]

                if hh and lh:
                    matrix[symbol].append('U')
                elif not hh and not lh:
                    matrix[symbol].append('D')
                elif not hh and lh:
                    matrix[symbol].append('N')
                elif hh and not lh:
                    matrix[symbol].append('V')

            matrix[symbol].append(rel_position)

    return matrix

async def handler(websocket):
    print("Client connected")
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
            except (json.JSONDecodeError, UnicodeDecodeError):
                print("Invalid JSON received")
                continue
            
            if not isinstance(data, dict) or not isinstance(data.get("HLC"), dict):
                print("Ignoring message without an HLC object")
                continue

            if await ReadRedisCandles(websocket):
                hlc_data = data.get("HLC")
                if isinstance(hlc_data, dict):
                    for symbol, values in hlc_data.items():
                        close_price = values.get("Close")                
                        stream_data[symbol] = close_price
    
                    sentiment = SentimentMatrix(stream_data)
                    if sentiment:
                        await websocket.send(json.dumps({'LeadersSentiment': sentiment}))
                    else:
                        print("no sentiment")
            else:
                print("IndexFreshFlag is missing; skipping sentiment calculation.")

    except websockets.ConnectionClosed:
        print("Client disconnected")        


URL = os.getenv("WS_URL", f"ws://{SERVER}:7000")
async def run_sender():
    retry_delay = 5

    while True:
        try:
            async with websockets.connect(
                URL,
                subprotocols=["LeadersSentimentProvider_Receiver"],
                open_timeout=10,
            ) as ws:
                print("Connected!")
                await handler(ws)

        except (
            OSError,
            asyncio.TimeoutError,
            websockets.exceptions.WebSocketException,
        ) as e:
            print(f"Connection lost: {e}. Retrying in {retry_delay}s.")

        # handler() may return normally after a clean close too.
        await asyncio.sleep(retry_delay)


asyncio.run(run_sender())
