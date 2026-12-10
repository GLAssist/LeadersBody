from cProfile import label
from urllib.parse import urlparse
from enum import Enum
import asyncio, json, os
import redis
import websockets
import numpy as np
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
REDIS_URL = os.getenv("REDIS_URL") or "redis://localhost:6379/0"
REDIS_CLIENT = redis.Redis.from_url(REDIS_URL, decode_responses=True)


stream_data = defaultdict(list)

def compressarray(price_arr):
    # 1. Split into 14 roughly equal chunks
    k, m = divmod(len(price_arr), 60)
    groups = [price_arr[i*k + min(i, m):(i+1)*k + min(i+1, m)] for i in range(60)]
    # groups = [price_arr[i * k : (i + 1) * k] for i in range(3)]
    # 2. Get min and max in order
    min_max_list = []
    for g in groups:
        g_max = max(g)
        g_min = min(g)
        min_max_list.extend([x for x in g if x in [g_max, g_min]])

    return min_max_list

def max_min_compress(price_arr):
    min_max_list = []
    g_max = max(price_arr)
    g_min = min(price_arr)
    min_max_list.extend([x for x in price_arr if x in [g_max, g_min]])
    return min_max_list

def LeaderPath(streamdata):
    leader_path = defaultdict(list)
    for symbol, prices in streamdata.items():
        latest60 = prices[-60:]
        compress_prices = prices[:-60]
       
        if len(compress_prices) >= 120:
            compress_prices = compressarray(compress_prices)

        leader_path[symbol] = compress_prices + latest60

    return leader_path

def SentimentMatrix(streamdata):
    matrix = defaultdict(list)

    for symbol, prices in streamdata.items():
        prices = prices[-180:]
        num_groups = len(prices) // 3
        
        if num_groups > 4:
            np_price = np.array(prices)
            max_price = max(np_price)
            min_price = min(np_price)

            rel_position = round(
                (np_price[-1] - min_price) /
                (max_price - min_price) * 100, 2
            )

            three_slices = np_price[:3 * num_groups].reshape(3, num_groups)

            hights = three_slices.max(axis=1)
            lows = three_slices.min(axis=1)

            for i in (1, 2):
                hh = hights[i] > hights[i-1]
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
            data = json.loads(message)
            hlc_data = data.get("HLC")
            if isinstance(hlc_data, dict):
                for symbol, values in hlc_data.items():
                    close_price = values.get("Close")
                                                
                    stream_data[symbol].append(close_price)
                    if len(stream_data[symbol]) > 900:
                        stream_data[symbol].pop(0)

 
                sentiment = SentimentMatrix(stream_data)
                if sentiment:
                    await websocket.send(json.dumps({'LeadersSentiment': sentiment}))
                else:
                    print("no sentiment")

                leaderpath = LeaderPath(stream_data)
                if len(leaderpath) > 0:
                    await websocket.send(json.dumps({'LeadersPath': leaderpath}))
                else:
                    print("no data")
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


try:
    asyncio.run(run_sender())
finally:
    REDIS_CLIENT.close()
