import json
import os
import logging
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


def GetScriptOHLC(instrument='256265', timeframe=15, timeunit='minute', ):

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
        data = response.json()
        candles = data.get('data').get('candles')
        return candles
    
    except requests.exceptions.Timeout:
        print("Request timed out.")
    except requests.exceptions.HTTPError as err:
        print(f"HTTP error occurred: {err}")
    except requests.exceptions.RequestException as err:
        print(f"Error occurred: {err}")


def RunBusinessLogic():
    with open("index_scripts.json", "r") as f:
        stocks = json.load(f)

    for stock in stocks:

        token = stock["instrument_token"]
        symbol = stock["tradingsymbol"]

        try:
            ohlc = GetScriptOHLC(token)
            if not ohlc:
                print(f"No OHLC data for {symbol}; skipping.")
                continue

            candles = ohlc[-25:]
            REDIS_CLIENT.set(
                f"nifty:candles:{symbol}",
                json.dumps(candles),
            )
        except Exception as e:
            print(f"Error processing {symbol}: {e}")
            continue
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
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    scheduler = BlockingScheduler(timezone=IST)
    scheduler.add_job(
        RunBusinessLogic,
        trigger=CreateMarketScheduleTrigger(),
        id="save_ohlc_high_low_to_redis",
        next_run_time=datetime.now(IST),
        misfire_grace_time=None,
    )

    print("OHLC Redis job scheduled every 15 minutes, weekdays 09:15 to 15:30 IST.")
    scheduler.start()
