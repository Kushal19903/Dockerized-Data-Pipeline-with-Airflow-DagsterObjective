import os
import time
import logging
from typing import Dict, List, Optional, Tuple
from datetime import datetime, timezone

import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type, RetryError

from scripts.db_utils import upsert_prices, last_timestamp_for_symbol, create_tables

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
logging.basicConfig(level=LOG_LEVEL, format="%(asctime)s %(levelname)s %(name)s - %(message)s")
logger = logging.getLogger("data_fetcher")

ALPHA_API_KEY = os.getenv("ALPHA_VANTAGE_API_KEY")
REQUESTS_TIMEOUT = int(os.getenv("REQUESTS_TIMEOUT", "15"))
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "5"))
BACKOFF_BASE = int(os.getenv("BACKOFF_BASE", "2"))
FETCH_FREQUENCY = os.getenv("FETCH_FREQUENCY", "daily").lower()  # daily or intraday
BATCH_WINDOW_DAYS = int(os.getenv("BATCH_WINDOW_DAYS", "365"))

ALPHA_BASE = "https://www.alphavantage.co/query"

class APIRateLimitError(Exception):
    pass

class PartialIngestDueToRateLimit(Exception):
    pass


def _alpha_params(symbol: str, last_ts_iso: Optional[str]) -> Dict[str, str]:
    if FETCH_FREQUENCY == "daily":
        # Use free daily endpoint to avoid premium/adjusted gating
        params = {
            "function": "TIME_SERIES_DAILY",
            "symbol": symbol,
            "apikey": ALPHA_API_KEY,
            "outputsize": "full" if last_ts_iso is None else "compact",
        }
    else:
        # intraday 5min as example
        params = {
            "function": "TIME_SERIES_INTRADAY",
            "symbol": symbol,
            "interval": "5min",
            "apikey": ALPHA_API_KEY,
            "outputsize": "full" if last_ts_iso is None else "compact",
        }
    return params


@retry(stop=stop_after_attempt(MAX_RETRIES),
       wait=wait_exponential(multiplier=1, min=BACKOFF_BASE, max=60),
       retry=retry_if_exception_type((requests.RequestException, APIRateLimitError)))
def _call_alpha(params: Dict[str, str]) -> Dict:
    resp = requests.get(ALPHA_BASE, params=params, timeout=REQUESTS_TIMEOUT)
    if resp.status_code == 429:
        logger.warning("Alpha Vantage rate limited (HTTP 429).")
        raise APIRateLimitError("Rate limited")
    resp.raise_for_status()
    data = resp.json()
    if "Error Message" in data:
        raise ValueError(data["Error Message"])
    if any(k in data for k in ["Note", "Information"]):
        # API rate limit notice
        logger.warning("Alpha Vantage note: %s", data.get("Note") or data.get("Information"))
        raise APIRateLimitError("API note / rate limit")
    return data


def _parse_time_series(symbol: str, data: Dict) -> List[Tuple[str, str, float, float, float, float, int]]:
    series_key = None
    for key in data.keys():
        if "Time Series" in key:
            series_key = key
            break
    if not series_key:
        raise ValueError("Time series not found in response")
    series = data[series_key]
    rows: List[Tuple[str, str, float, float, float, float, int]] = []
    for ts_str, row in series.items():
        try:
            # Alpha Vantage returns date or datetime strings in US/Eastern market time; treat as naive and convert to UTC
            if len(ts_str) == 10:
                # daily
                dt = datetime.strptime(ts_str, "%Y-%m-%d").replace(tzinfo=timezone.utc)
            else:
                dt = datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
            open_p = float(row.get("1. open") or row.get("1. open", 0))
            high_p = float(row.get("2. high") or row.get("2. high", 0))
            low_p = float(row.get("3. low") or row.get("3. low", 0))
            # For daily (non-adjusted), keys are '4. close' and '6. volume'. Keep fallbacks for compatibility.
            close_p = float(row.get("4. close") or row.get("5. adjusted close") or row.get("4. close", 0))
            volume = int(float(row.get("6. volume") or row.get("5. volume") or row.get("6. volume", 0)))
            rows.append((symbol, dt.isoformat(), open_p, high_p, low_p, close_p, volume))
        except Exception as e:
            logger.warning("Skipping malformed row for %s at %s: %s", symbol, ts_str, e)
    # sort ascending by timestamp for incremental upserts
    rows.sort(key=lambda r: r[1])
    return rows


def fetch_and_store(symbols: List[str]) -> dict:
    if not ALPHA_API_KEY:
        raise RuntimeError("ALPHA_VANTAGE_API_KEY is not set")
    create_tables()
    total = 0
    rate_limited_any = False
    for symbol in symbols:
        last_ts = last_timestamp_for_symbol(symbol)
        params = _alpha_params(symbol, last_ts)
        try:
            data = _call_alpha(params)
            rows = _parse_time_series(symbol, data)
            if last_ts:
                # filter only newer than last_ts
                rows = [r for r in rows if r[1] > last_ts]
            if BATCH_WINDOW_DAYS and FETCH_FREQUENCY == "daily" and not last_ts:
                # optional: limit initial backfill
                cutoff = datetime.now(timezone.utc).timestamp() - BATCH_WINDOW_DAYS * 86400
                rows = [r for r in rows if datetime.fromisoformat(r[1]).timestamp() >= cutoff]
            upsert_prices(rows)
            total += len(rows)
            logger.info("%s: upserted %d rows", symbol, len(rows))
            # Respect free tier rate limit (~5 requests/min). Sleep between symbols.
            time.sleep(15)
        except APIRateLimitError:
            rate_limited_any = True
            logger.warning("Hit API rate limits; sleeping before retry...")
            time.sleep(60)
            continue
        except RetryError as e:
            # Tenacity raises RetryError after exhausting retries due to APIRateLimitError
            rate_limited_any = True
            logger.warning("Exhausted retries due to rate limiting for %s: %s", symbol, e)
            # Back off a bit and continue to next symbol
            time.sleep(60)
            continue
        except Exception as e:
            logger.exception("Failed processing symbol %s: %s", symbol, e)
    return {"total_rows": total, "rate_limited": rate_limited_any}


if __name__ == "__main__":
    symbols_env = os.getenv("SYMBOLS", "AAPL,MSFT").split(",")
    symbols = [s.strip().upper() for s in symbols_env if s.strip()]
    result = fetch_and_store(symbols)
    if isinstance(result, dict):
        logger.info("Completed upserting %d total rows. Rate limited: %s", result.get("total_rows", 0), result.get("rate_limited", False))
    else:
        logger.info("Completed upserting %d total rows.", result)

