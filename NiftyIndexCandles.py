import json
import os
import requests
import redis
from datetime import date, datetime, timedelta
from dotenv import load_dotenv
from zoneinfo import ZoneInfo
from apscheduler.schedulers.blocking import BlockingScheduler
from apscheduler.triggers.combining import OrTrigger
from apscheduler.triggers.cron import CronTrigger

load_dotenv()

#  Loading Environment
ENCTOKEN = os.getenv("ENCTOKEN")
USER = os.getenv("USER_ID")
IST = ZoneInfo("Asia/Kolkata")
REDIS_CLIENT = redis.Redis.from_url(
    os.getenv("REDIS_URL") or "redis://localhost:6379/0",
    decode_responses=True,
)

def GetScriptOHLC(instrument='256265', timeframe=15, timeunit='minute'):

    today = date.today().strftime('%Y-%m-%d')
    fromday = (date.today() - timedelta(days=5)).strftime('%Y-%m-%d')
    url = f"https://kite.zerodha.com/oms/instruments/historical/{instrument}/{timeframe}{timeunit}?user_id={USER}&oi=1&from={fromday}&to={today}"
    headers = {
        "Authorization": f"enctoken {ENCTOKEN}"
    }
    try:
        # Make a GET request
        response = requests.get(url, headers=headers, timeout=10)  # timeout in seconds
        
        # Raise an error for bad status codes (4xx, 5xx)
        response.raise_for_status()
        
        # If the API returns JSON, parse it
        data = response.json().get('data') or {}
        candles = data.get('candles')
        return candles if isinstance(candles, list) else None
    
    except requests.exceptions.Timeout:
        print(f"15-minute OHLC request timed out for instrument {instrument}.")
    except requests.exceptions.HTTPError as err:
        print(f"15-minute OHLC HTTP error for instrument {instrument}: {err}")
    except requests.exceptions.RequestException as err:
        print(f"15-minute OHLC request failed for instrument {instrument}: {err}")


def GetSwingPoints(candles):
    """Return swing-high and swing-low prices from OHLC candle arrays.

    A candle is a swing high when its high is greater than the highs of both
    neighboring candles. A candle is a swing low when its low is less than the
    lows of both neighboring candles.
    """
    swing_highs = []
    swing_lows = []

    for index in range(1, len(candles) - 1):
        previous_candle = candles[index - 1]
        candle = candles[index]
        next_candle = candles[index + 1]

        high = candle[2]
        low = candle[3]

        if high > previous_candle[2] and high > next_candle[2]:
            swing_highs.append(high)

        if low < previous_candle[3] and low < next_candle[3]:
            swing_lows.append(low)

    return swing_highs, swing_lows


def RunBusinessLogic():
    with open("index_scripts.json", "r") as f:
        stocks = json.load(f)

    for stock in stocks:

        token = stock["instrument_token"]
        symbol = stock["tradingsymbol"]

        try:
            ohlc = GetScriptOHLC(token)
            if ohlc is not None:
                REDIS_CLIENT.set(
                    f"nifty:candles:{symbol}",
                    json.dumps(ohlc[-25:]),
                )
                highslist, lowslist = GetSwingPoints(ohlc)
                REDIS_CLIENT.set(
                    f"nifty:candlesHL:{symbol}",  
                    json.dumps([highslist, lowslist])
                )
            else:
                print(f"No 15-minute OHLC data for {symbol}; its candle cache was not updated.")

        except Exception as e:
            print(f"Error processing 15-minute candles for {symbol}: {e}")

    REDIS_CLIENT.set("IndexFreshFlag", int(True))

def CreateMarketScheduleTrigger():
    """Run on weekdays every 15 minutes from 09:15 through 15:30 IST."""
    return OrTrigger([
        CronTrigger(
            day_of_week="mon-fri",
            hour=9,
            minute="15,30,45",
            second=1,
            timezone=IST
        ),
        CronTrigger(
            day_of_week="mon-fri",
            hour="10-14",
            minute="*/15",
            second=1,
            timezone=IST
        ),
        CronTrigger(
            day_of_week="mon-fri",
            hour=15,
            minute="0,15,30",
            second=1,
            timezone=IST
        )
    ])


if __name__ == "__main__":
    scheduler = BlockingScheduler(timezone=IST)
    scheduler.add_job(
        RunBusinessLogic,
        trigger=CreateMarketScheduleTrigger(),
        id="save_ohlc_high_low_to_redis",
        next_run_time=datetime.now(IST),
    )

    print("OHLC Redis job scheduled every 15 minutes, weekdays 09:15 to 15:30 IST.")
    scheduler.start()
