"""Analyze the incoming NIFTY price stream and cache it in Redis."""

import asyncio
import json
import os
from urllib.parse import urlparse

import redis.asyncio as redis
import websockets
from dotenv import load_dotenv

load_dotenv()

SERVER = os.getenv("SERVER")
WS_URL = os.getenv("WS_URL", f"ws://{SERVER}:7000")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_DATA_KEY = "niftyanalysis:stream_data"
stream_data = []


def BusinessLogic():
    """Calculate busted buy/sale streaks from the in-memory price history."""
    buy_count = 0
    buy_sum = 0.0
    sale_count = 0
    sale_sum = 0.0
    previous_direction = ""
    data = []

    for index in range(1, len(stream_data)):
        change = stream_data[index] - stream_data[index - 1]

        if change > 0:
            if previous_direction == "S":
                if sale_count > 1:
                    print(f"Sale Busted: {sale_count} - {sale_sum:.2f}")
                    data.append(
                        {
                            "type": "SB",
                            "Count": sale_count,
                            "Sum": round(sale_sum, 2),
                        }
                    )
                sale_count = 0
                sale_sum = 0.0

            buy_count += 1
            buy_sum += change
            previous_direction = "B"

        elif change < 0:
            if previous_direction == "B":
                if buy_count > 1:
                    print(f"Buy Busted: {buy_count} - {buy_sum:.2f}")
                    data.append(
                        {
                            "type": "BB",
                            "Count": buy_count,
                            "Sum": round(buy_sum, 2),
                        }
                    )
                buy_count = 0
                buy_sum = 0.0

            sale_count += 1
            sale_sum += abs(change)
            previous_direction = "S"

    return data


async def RestoreStreamData(redis_client):
    """Restore the persisted price list after service startup."""
    saved_prices = await redis_client.lrange(STREAM_DATA_KEY, 0, -1)
    stream_data.extend(float(price) for price in saved_prices)
    print(f"Restored {len(stream_data)} NIFTY prices from Redis.")


async def handler(websocket, redis_client):
    print("Client connected")
    try:
        async for message in websocket:
            try:
                data = json.loads(message)
                nifty_data = data.get("NIFTY") if isinstance(data, dict) else None
                price = float(nifty_data["NiftyPrice"])
            except (json.JSONDecodeError, KeyError, TypeError, ValueError):
                print("Ignoring invalid message; expected NIFTY.NiftyPrice.")
                continue

            # Persist the input first so stream_data can be restored after a restart.
            await redis_client.rpush(STREAM_DATA_KEY, repr(price))
            stream_data.append(price)

            result = BusinessLogic()
            await websocket.send(json.dumps({"NiftyBusterStats": result}))
            if result:
                print(f"Sent processed data: {len(result)} event(s)")
            else:
                print("Sent empty result; no streak reversal in the data yet.")
    except websockets.ConnectionClosed:
        print("Client disconnected")


async def check_socket(url, timeout=3):
    parsed = urlparse(url)
    host = parsed.hostname
    port = parsed.port or (443 if parsed.scheme == "wss" else 80)

    try:
        _, writer = await asyncio.wait_for(
            asyncio.open_connection(host, port), timeout=timeout
        )
        writer.close()
        await writer.wait_closed()
        return True
    except (OSError, asyncio.TimeoutError):
        return False


async def run_sender():
    redis_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        await redis_client.ping()
        await RestoreStreamData(redis_client)

        if not await check_socket(WS_URL):
            raise ConnectionError(f"WebSocket endpoint is unavailable: {WS_URL}")

        async with websockets.connect(
            WS_URL, subprotocols=["NiftyBuster_Receiver"]
        ) as websocket:
            print(f"Connected to {WS_URL}")
            await handler(websocket, redis_client)
    finally:
        await redis_client.aclose()


if __name__ == "__main__":
    asyncio.run(run_sender())
