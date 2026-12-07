"""Strictly public Delta INDIA production market data, NEVER trading/account API.

This module cannot sign requests and does not accept credentials, arbitrary
hosts, or arbitrary paths. Demo order/position/wallet/product ID calls must
continue through delta.Delta with Config.base_url fixed to DEMO.
"""
from __future__ import annotations

import math
import re
import time
import requests

PRODUCTION_PUBLIC_URL = "https://api.india.delta.exchange"
VALID_FUTURES = frozenset(("BTCUSD", "ETHUSD"))
OPTION_SYMBOL = re.compile(r"^[CP]-(BTC|ETH)-[0-9]+(?:\.[0-9]+)?-[0-9]{6}$")
TRANSIENT_CODES = frozenset((429, 500, 502, 503, 504))


class MarketDataError(RuntimeError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


def category(exc):
    """Sanitized diagnostic category, not an arbitrary API response body."""
    if isinstance(exc, MarketDataError):
        return exc.reason
    message = str(exc).lower()
    if "stale" in message: return "TICKER_STALE"
    if "missing" in message and ("bar" in message or "candle" in message): return "CANDLE_MISSING"
    if "http 502" in message: return "HTTP_502"
    if "http 5" in message: return "HTTP_5XX"
    if "timeout" in message: return "TIMEOUT"
    return "MARKET_DATA_UNAVAILABLE"


def _symbol(symbol: str, allow_options: bool = False) -> str:
    if symbol in VALID_FUTURES:
        return symbol
    if allow_options and OPTION_SYMBOL.fullmatch(str(symbol)):
        return symbol
    raise ValueError("Unsupported symbol for public market data")


def _timestamp(raw):
    try:
        stamp = float(raw)
        if stamp > 1e14: stamp /= 1e6
        elif stamp > 1e11: stamp /= 1e3
        if not math.isfinite(stamp) or stamp <= 0:
            raise ValueError
        return stamp
    except (ValueError, TypeError):
        raise MarketDataError("TICKER_INVALID_TIMESTAMP") from None


def validate_underlying(ticker, symbol, max_age, now=None):
    if not isinstance(ticker, dict) or ticker.get("symbol") not in (None, symbol):
        raise MarketDataError("TICKER_INVALID_PAYLOAD")
    try:
        close = float(ticker.get("close"))
        mark = float(ticker.get("mark_price"))
    except (ValueError, TypeError):
        raise MarketDataError("TICKER_INVALID_PRICE") from None
    if not all(math.isfinite(v) and v > 0 for v in (close, mark)):
        raise MarketDataError("TICKER_INVALID_PRICE")
    at = _timestamp(ticker.get("timestamp"))
    age = (time.time() if now is None else now) - at
    if age < -8 or age > max_age:
        raise MarketDataError("TICKER_STALE")
    return close, mark, at


def validate_futures_quote(ticker, symbol, max_age, max_spread_pct=0.30, now=None):
    """No synthetic bid/ask; rejects spreads and sizes that distort paper P&L."""
    close, mark, stamp = validate_underlying(ticker, symbol, max_age, now)
    q = ticker.get("quotes")
    if not isinstance(q, dict):
        raise MarketDataError("QUOTE_MISSING")
    try:
        bid, ask = float(q["best_bid"]), float(q["best_ask"])
        bsz, asz = float(q["bid_size"]), float(q["ask_size"])
    except (TypeError, ValueError, KeyError):
        raise MarketDataError("QUOTE_MISSING") from None
    if not all(math.isfinite(v) for v in (bid,ask,bsz,asz)):
        raise MarketDataError("QUOTE_INVALID")
    if bid <= 0 or ask < bid or bsz < 1 or asz < 1:
        raise MarketDataError("QUOTE_INVALID")
    spread = 100.0 * (ask-bid) / ((ask+bid)/2)
    if spread > max_spread_pct:
        raise MarketDataError("QUOTE_TOO_WIDE")
    return close,mark,dict(bid=bid,ask=ask,bid_size=bsz,ask_size=asz,
                           timestamp=stamp,spread_pct=spread)


class PublicMarket:
    """Bounded GET-only public client pinned to India's PRODUCTION data host."""
    def __init__(self):
        # Only opted-in production-public readers are routed; private Demo
        # account/order/mark-price connections are not handled here.
        import os
        if os.environ.get("DELTA_RESILIENT_PUBLIC_FEED")=="1":
            from resilient_public_client import PublicSession
            self.session=PublicSession()
        else:self.session = requests.Session()
        self.session.headers.update({"Accept": "application/json",
                                     "User-Agent": "delta-demo-public-market-v1/1.0",
                                     "Cache-Control": "no-cache"})

    def _get(self, path, params=None):
        if not (path.startswith("/v2/tickers/") or
                path in ("/v2/tickers", "/v2/history/candles") or
                path.startswith("/v2/products/")):
            raise ValueError("Non-market-data endpoint forbidden")
        last = None
        for attempt in range(3):
            try:
                r = self.session.request(
                    "GET", PRODUCTION_PUBLIC_URL + path,
                    params=params, timeout=(3, 9), allow_redirects=False)
                if r.status_code != 200:
                    if r.status_code in TRANSIENT_CODES:
                        last = MarketDataError("PUBLIC_HTTP_" + str(r.status_code))
                    else:
                        raise MarketDataError("PUBLIC_HTTP_" + str(r.status_code))
                else:
                    obj = r.json()
                    if not isinstance(obj, dict) or obj.get("success") is not True:
                        raise MarketDataError("PUBLIC_INVALID_RESPONSE")
                    return obj.get("result")
            except requests.RequestException:
                last = MarketDataError("PUBLIC_TIMEOUT_OR_NETWORK")
            except ValueError:
                raise MarketDataError("PUBLIC_INVALID_JSON") from None
            if attempt < 2:
                time.sleep(0.25 * (attempt + 1))
        raise last or MarketDataError("PUBLIC_UNAVAILABLE")

    def ticker(self, symbol="BTCUSD"):
        return self._get("/v2/tickers/" + _symbol(symbol, allow_options=True))

    def product(self, symbol="BTCUSD"):
        return self._get("/v2/products/" + _symbol(symbol, allow_options=True))

    def option_product(self, symbol):
        if not OPTION_SYMBOL.fullmatch(str(symbol)):
            raise ValueError("Not a supported option symbol")
        return self.product(symbol)

    def option_chain(self, asset):
        if asset not in ("BTC", "ETH"):
            raise ValueError("Unsupported asset")
        rows = self._get("/v2/tickers",{
            "contract_types": "call_options,put_options",
            "underlying_asset_symbols": asset,
        })
        if not isinstance(rows,list):
            raise MarketDataError("PUBLIC_OPTION_CHAIN_INVALID")
        return rows

    def candles(self,start,end,symbol="BTCUSD",resolution="15m"):
        _symbol(symbol)
        if resolution not in ("1m","15m","1h"):
            raise ValueError("Unsupported candle resolution")
        start=int(start);end=int(end)
        if start<=0 or end<=start or end-start>4_000_000:
            raise ValueError("Invalid candle interval")
        rows=self._get("/v2/history/candles",{
            "resolution": resolution,"symbol":symbol,"start":start,"end":end,
        })
        if not isinstance(rows,list):
            raise MarketDataError("CANDLE_MISSING")
        return rows
