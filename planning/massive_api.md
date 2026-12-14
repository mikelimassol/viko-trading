# Massive API Reference: Stock Prices for Multiple Tickers

Reference for the parts of the Massive market data API that FinAlly uses: live (real-time or 15-minute delayed) prices and end-of-day (EOD) prices for a set of tickers.

Researched on 2026-12-11 against the official Massive documentation, knowledge base and the official Python client (`massive-com/client-python`, `master` branch). Sources are listed at the end, and each section cites the pages it relies on.

> **Massive is Polygon.io.** Polygon.io renamed itself Massive on 2025-10-30. Existing API keys still work. `api.polygon.io` still answers "for an extended period", but Massive plans to phase it out, and has not yet given a date. Use `https://api.massive.com` and the `massive` Python package. The older `polygon` package still talks to `api.polygon.io`. ([rebrand post](https://massive.com/blog/polygon-is-now-massive))

---

## 1. Which endpoint to use

| Need | Endpoint | Calls for N tickers | Min. plan |
|---|---|---|---|
| **Live prices, many tickers** (FinAlly's poller) | Full Market Snapshot, filtered: `GET /v2/snapshot/locale/us/markets/stocks/tickers?tickers=A,B,C` | **1** | Stocks Starter (15-min delayed), Advanced (real-time) |
| Live prices, many tickers, mixed asset classes | Unified Snapshot: `GET /v3/snapshot?ticker.any_of=A,B,C` | 1 (≤250 tickers per page) | Same as above |
| Live price, one ticker | Single Ticker Snapshot: `GET /v2/snapshot/locale/us/markets/stocks/tickers/{ticker}` | N | Same as above |
| Last trade, one ticker | `GET /v2/last/trade/{ticker}` | N | Stocks Developer |
| **EOD prices, many tickers** (free tier) | Daily Market Summary (grouped daily): `GET /v2/aggs/grouped/locale/us/market/stocks/{date}` | **1** (returns the whole market) | Stocks Basic (free) |
| EOD price, one ticker | Previous Day Bar: `GET /v2/aggs/ticker/{ticker}/prev` | N | Stocks Basic (free) |
| EOD with pre/after-hours, one ticker | Daily Ticker Summary: `GET /v1/open-close/{ticker}/{date}` | N | Stocks Basic (free) |
| History / bars | Custom Bars: `GET /v2/aggs/ticker/{ticker}/range/{mult}/{timespan}/{from}/{to}` | N | Stocks Basic (free, 2 years) |

**What this means for FinAlly:**

- **Paid stocks plan (Starter or higher):** poll the filtered Full Market Snapshot once per interval. A single request returns every watched ticker.
- **Free plan (Stocks Basic):** snapshots are **not included**. The only data is end-of-day: one call to the grouped daily endpoint per trading day covers every ticker. The free tier allows 5 requests a minute, so per-ticker polling of `/prev` breaks down past 5 tickers. See §9 for how the client handles this.

---

## 2. Base URL and authentication

Base URL: `https://api.massive.com` ([quickstart](https://massive.com/docs/rest/quickstart))

Get a key at <https://massive.com/dashboard/keys>. There are two ways to send it:

```bash
# 1. Query parameter
curl "https://api.massive.com/v2/aggs/ticker/AAPL/prev?apiKey=$MASSIVE_API_KEY"

# 2. Bearer header (preferred: keeps the key out of URLs and access logs)
curl -H "Authorization: Bearer $MASSIVE_API_KEY" \
  "https://api.massive.com/v2/aggs/ticker/AAPL/prev"
```

If the key is missing or invalid, the response is an authorization error with an HTTP 4xx status.

The Python client reads `MASSIVE_API_KEY` from the environment by default and sends it as `Authorization: Bearer …`. If no key is found, the constructor raises `massive.exceptions.AuthError("Must specify env var MASSIVE_API_KEY or pass api_key in constructor")`. ([client `rest/__init__.py`, `rest/base.py`](https://github.com/massive-com/client-python))

FinAlly uses the same variable name (`MASSIVE_API_KEY`), so `RESTClient()` with no arguments picks it up. FinAlly should still pass the key explicitly. The factory has already read the variable, and passing it keeps the code easy to follow.

---

## 3. Plans, data freshness and rate limits

### Data freshness by plan (stocks, individual plans)

From the "Plan Recency" tables on each endpoint page:

| Plan | Snapshots (full / single / unified) | Last trade | Aggregates (prev, grouped, open-close, bars) | History |
|---|---|---|---|---|
| Stocks Basic (free) | Not included | Not included | End-of-day | 2 years |
| Stocks Starter | 15-minute delayed | Not included | 15-minute delayed | 5 years |
| Stocks Developer | 15-minute delayed | 15-minute delayed | 15-minute delayed | 10 years |
| Stocks Advanced ($199/mo) | Real-time | Real-time | Real-time | All (back to 2003-09-10) |

Business plans (Stocks Business and Business + Expansion) are real-time and are licensed separately. `fmv` (fair market value) appears only on Business plans.

### Rate limits

From the [knowledge-base article on request limits](https://massive.com/knowledge-base/article/what-is-the-request-limit-for-massives-restful-apis):

- **Free (Basic) tier: 5 requests per minute *per asset class*** that you have not subscribed to. Stocks, options, indices, currencies and futures are counted separately.
- **Paid plans: no request limit** for the asset class you pay for. A paid Options plan does not lift the Stocks limit. Creating more API keys does not raise any limit.
- WebSocket connections are counted separately and are not REST requests.
- A **429 on a paid asset class** is not expected. Report it to Massive with the `request_id` rather than retrying in a loop.
- A **403 `NOT_AUTHORIZED`** means the requested data is fresher than your plan covers. Examples are a snapshot request on Basic, or real-time data on a delayed plan.

The [Finnhub migration guide](https://massive.com/docs/migration/guides/finnhub) confirms this: "Paid Massive plans have no per-minute limit."

**Polling intervals FinAlly should use:**

| Plan | Requests per poll | Safe interval |
|---|---|---|
| Free | 1 (grouped daily) | ≥ 15 s (4 req/min, under the 5/min cap). EOD data changes once a day, so 60 s or more is fine. |
| Starter or Developer | 1 (snapshot) | 5–15 s (data is 15 min old anyway) |
| Advanced | 1 (snapshot) | 1–2 s |

---

## 4. Endpoint details

All timestamps are in UTC. **Aggregate and minute-bar `t` values are Unix milliseconds. Trade, quote and snapshot `updated` timestamps are Unix nanoseconds.** Convert carefully.

### 4.1 Full Market Snapshot (filtered): live prices for many tickers

Docs: <https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot>

```
GET /v2/snapshot/locale/us/markets/stocks/tickers
```

| Query param | Type | Default | Notes |
|---|---|---|---|
| `tickers` | string | (all) | Comma-separated and **case-sensitive** (`AAPL,TSLA,GOOG`). If omitted, returns the whole market (about 10k tickers), which you should never do in a poll loop. The docs give no maximum, so keep the list short (the watchlist). |
| `include_otc` | bool | `false` | Include OTC securities. |

Response:

```json
{
  "status": "OK",
  "count": 2,
  "tickers": [
    {
      "ticker": "AAPL",
      "todaysChange": 1.23,
      "todaysChangePerc": 0.65,
      "updated": 1765468800000000000,
      "day":     {"o": 190.1, "h": 192.0, "l": 189.5, "c": 191.3, "v": 51234567, "vw": 190.9},
      "prevDay": {"o": 188.0, "h": 190.4, "l": 187.6, "c": 190.07, "v": 48765432, "vw": 189.2},
      "min":     {"o": 191.2, "h": 191.4, "l": 191.1, "c": 191.3, "v": 120000, "vw": 191.25,
                  "av": 51234567, "n": 1450, "t": 1765468740000},
      "lastTrade": {"p": 191.31, "s": 100, "t": 1765468799123456789, "x": 4, "i": "52983525029461", "c": [14, 41]},
      "lastQuote": {"p": 191.30, "s": 2, "P": 191.32, "S": 3, "t": 1765468799120000000}
    }
  ]
}
```

(This example is abridged. The field names are exact and the values are made up.)

| Field | Meaning |
|---|---|
| `ticker` | Symbol |
| `todaysChange` / `todaysChangePerc` | Change from the previous day's close, in dollars and in percent |
| `updated` | Last update time (**ns**) |
| `day.{o,h,l,c,v,vw}` | Today's bar so far: open, high, low, close, volume, VWAP. Also `dv` (fractional volume string). |
| `prevDay.{o,h,l,c,v,vw}` | Previous session's bar. `prevDay.c` is the previous close. |
| `min.{o,h,l,c,v,vw,av,n,t}` | Latest minute bar. `av` is accumulated volume, `n` is the trade count, `t` is in **ms**. |
| `lastTrade.{p,s,t,x,i,c}` | Last trade price, size, time (**ns**), exchange, trade id and conditions. **Only present if the plan includes trades.** |
| `lastQuote.{p,s,P,S,t}` | Bid price/size (`p`,`s`), ask price/size (`P`,`S`), time (**ns**). **Only present if the plan includes quotes.** |
| `fmv` | Fair market value (Business plans only) |

**Picking "the current price".** Not every field is present on every plan or at every time of day, so use this order of fallbacks:

1. `lastTrade.p`, when the plan includes trades.
2. `min.c`, the latest minute close.
3. `day.c`, today's close so far.
4. `prevDay.c`, used right after the daily reset before any trades have come in.

**Daily reset.** "From 2026-12-06, snapshot data is cleared daily before the overnight session opens at 9:00 PM ET and repopulates as exchanges report new data." Right after the reset, `day` and `min` can be empty or zero, so the fallback list above is required. The client's docstring still says "cleared at 12am EST". That text is out of date, and the docs page is correct.

### 4.2 Single Ticker Snapshot

Docs: <https://massive.com/docs/rest/stocks/snapshots/single-ticker-snapshot>

```
GET /v2/snapshot/locale/us/markets/stocks/tickers/{stocksTicker}
```

The response is `{"status": "OK", "request_id": "...", "ticker": { ...same object as one item of tickers[] above... }}`. Use it only for one-off lookups, such as validating a ticker the user is adding.

### 4.3 Unified Snapshot (v3)

Docs: <https://massive.com/docs/rest/stocks/snapshots/unified-snapshot>

```
GET /v3/snapshot?ticker.any_of=AAPL,MSFT,NVDA&limit=250
```

| Query param | Notes |
|---|---|
| `ticker` | Single ticker. Other asset classes use prefixes: `O:` options, `C:` forex, `X:` crypto, `I:` indices. |
| `ticker.any_of` | Comma-separated, **max 250** |
| `ticker.gte/gt/lte/lt` | Range filters |
| `type` | `stocks`, `options`, `fx`, `crypto`, `indices` |
| `limit` | Default 10, max 250 |
| `order`, `sort` | Ordering |

Response: `{status, request_id, next_url, results[]}`. Each result has `ticker`, `type`, `name`, `market_status` (`overnight_trading` / `open` / `closed` / `early_trading` / `late_trading`), `session{price, change, change_percent, open, high, low, close, previous_close, volume, …}`, `last_trade`, `last_quote`, `last_minute`, and, **per ticker**, `error` and `message` (for example `NOT_FOUND`, "Ticker not found.").

This endpoint is useful because unknown tickers come back as per-ticker errors instead of a failed request, and `limit` defaults to 10, so it **must be raised** for a watchlist larger than 10. FinAlly uses v2 (§4.1) as its main endpoint because its response matches the client's `TickerSnapshot` model.

### 4.4 Last Trade

Docs: <https://massive.com/docs/rest/stocks/trades-quotes/last-trade>

```
GET /v2/last/trade/{stocksTicker}
→ {"status":"OK","request_id":"...","results":{"T":"AAPL","p":191.31,"s":100,"t":<ns>,"x":4,...}}
```

This endpoint takes one ticker per call and needs Developer or higher. It is not used by FinAlly.

### 4.5 Daily Market Summary (grouped daily): EOD for every ticker in one call

Docs: <https://massive.com/docs/rest/stocks/aggregates/daily-market-summary>

```
GET /v2/aggs/grouped/locale/us/market/stocks/{date}      # date = YYYY-MM-DD
```

| Query param | Default | Notes |
|---|---|---|
| `adjusted` | `true` | Split-adjusted |
| `include_otc` | `false` | |

Response:

```json
{
  "status": "OK",
  "adjusted": true,
  "queryCount": 11234,
  "resultsCount": 11234,
  "request_id": "...",
  "results": [
    {"T": "AAPL", "o": 188.0, "h": 190.4, "l": 187.6, "c": 190.07, "v": 48765432, "vw": 189.2, "n": 612345, "t": 1765400400000}
  ]
}
```

`T` is the ticker, `t` is in ms, and `n` is the number of trades. The endpoint returns the **entire market**, so filter it on your side. On a weekend or holiday `results` is empty or missing. Step back one day at a time, up to about 5 days, until you get data.

**Trading-day naming (from 2026-12-06, 23/5 trading):** "A trading day is named for the date it ends." A daily bar covers 9:00 PM ET the evening before through 8:00 PM ET on its date. ([stocks overview](https://massive.com/docs/rest/stocks/overview.md))

### 4.6 Previous Day Bar

Docs: <https://massive.com/docs/rest/stocks/aggregates/previous-day-bar>

```
GET /v2/aggs/ticker/{stocksTicker}/prev?adjusted=true
→ {"status":"OK","ticker":"AAPL","adjusted":true,"queryCount":1,"resultsCount":1,"request_id":"...",
   "results":[{"T":"AAPL","o":..,"h":..,"l":..,"c":190.07,"v":..,"vw":..,"n":..,"t":<ms>}]}
```

### 4.7 Daily Ticker Summary (open/close)

Docs: <https://massive.com/docs/rest/stocks/aggregates/daily-ticker-summary>

```
GET /v1/open-close/{stocksTicker}/{date}?adjusted=true
→ {"status":"OK","symbol":"AAPL","from":"2026-12-10","open":..,"high":..,"low":..,"close":..,
   "volume":..,"preMarket":..,"afterHours":..}
```

### 4.8 Custom Bars (history)

Docs: <https://massive.com/docs/rest/stocks/aggregates/custom-bars>

```
GET /v2/aggs/ticker/{stocksTicker}/range/{multiplier}/{timespan}/{from}/{to}?adjusted=true&sort=asc&limit=5000
```

`from` and `to` are `YYYY-MM-DD` dates or ms timestamps, and both ends are inclusive. `limit` defaults to 5000 with a maximum of 50000. The response carries `next_url` when there is more data. Bars are aligned to ET, and intervals with no trades produce no bar. FinAlly does not use this endpoint now. It could later seed charts with history.

---

## 5. Response envelope, status values and pagination

- Successful JSON responses carry `"status": "OK"` and usually a `request_id`.
- Massive's migration guides say: **"Check the HTTP status code rather than the [status] string."** ([Twelve Data guide](https://massive.com/docs/migration/guides/twelve-data), [Alpha Vantage guide](https://massive.com/docs/migration/guides/alpha-vantage))
- **Pagination:** list-style endpoints include `next_url` when more data exists. Follow it, adding your key again as a header. The Python client's `list_*` methods follow it automatically (`pagination=True` by default). Arrow-format responses put the next page in a `Link: <…>; rel="next"` header instead.

---

## 6. Errors

| HTTP | Meaning | What FinAlly does |
|---|---|---|
| 200 | OK. The body can still contain per-ticker `error` fields (v3 snapshot), and a filtered v2 snapshot simply leaves out unknown tickers. | Treat tickers missing from the response as "no update this cycle". |
| 400 | Bad request (malformed parameters) | Log it and do not retry. This is a bug. |
| 401 | Missing or invalid API key | Log it clearly and stop polling. Prices go stale and the app keeps running. |
| 403 `NOT_AUTHORIZED` | The plan does not include this data or this freshness (for example a snapshot on Basic) | **Downgrade:** switch from snapshot to the grouped-daily EOD mode (§9). |
| 404 | Unknown ticker (single-ticker endpoints) | Mark the ticker as invalid. |
| 429 | Rate limited (free tier: more than 5 requests a minute) | Back off by doubling the poll interval, up to 60 s. |
| 5xx | Server error | Retry on the next poll cycle. |

**Error body.** The pages we read do not document the JSON shape of error responses. In practice error bodies look like this:

```json
{"status": "ERROR", "request_id": "...", "error": "..."}
```

Some error bodies use `message` instead of `error`. Do not depend on either one. Branch on the HTTP status and log the raw body.

**Python client behaviour** ([`rest/base.py`](https://github.com/massive-com/client-python/blob/master/massive/rest/base.py), [`exceptions.py`](https://github.com/massive-com/client-python/blob/master/massive/exceptions.py)):

- `massive.exceptions.AuthError` is raised by the constructor when no key is given.
- `massive.exceptions.BadResponse` is raised for **any non-200** response. Its message is the **raw response body**. The HTTP status is *not* stored on the exception, so you have to parse the status out of the body text (look for `NOT_AUTHORIZED` and similar), or call with `raw=True` and check `resp.status` yourself.
- Built-in retries: urllib3 `Retry(total=retries, status_forcelist=[413, 429, 499, 500, 502, 503, 504], backoff_factor=0.1)`. `retries` defaults to 3. The backoff is very short (0.2 s, 0.4 s, 0.8 s), so it does **not** wait out a per-minute rate limit. Your own poll loop has to slow down.
- The client is **synchronous**, built on urllib3. In an asyncio app, call it with `asyncio.to_thread(...)`.
- Timeouts are set by `connect_timeout` and `read_timeout`, both 10 s by default.

---

## 7. Python client

```bash
uv add massive        # or: pip install -U massive   (Python ≥ 3.10)
```

Constructor ([client `rest/__init__.py`](https://github.com/massive-com/client-python/blob/master/massive/rest/__init__.py)):

```python
RESTClient(
    api_key: str | None = os.getenv("MASSIVE_API_KEY"),
    connect_timeout: float = 10.0,
    read_timeout: float = 10.0,
    num_pools: int = 10,
    retries: int = 3,
    base: str = "https://api.massive.com",
    # also: pagination=True, maxsize=10, trace=False, verbose=False, proxy=..., ...
)
```

Methods used here, with exact signatures:

```python
client.get_snapshot_all(market_type, tickers=None, params=None, raw=False,
                        include_otc=False, options=None) -> list[TickerSnapshot]
client.get_snapshot_ticker(market_type, ticker, ...) -> TickerSnapshot
client.list_universal_snapshots(ticker_any_of=[...], ...) -> Iterator[UniversalSnapshot]
client.get_grouped_daily_aggs(date, adjusted=None, params=None, raw=False,
                              locale="us", market_type="stocks", include_otc=False,
                              options=None) -> list[GroupedDailyAgg]
client.get_previous_close_agg(ticker, adjusted=None, ...) -> PreviousCloseAgg
client.get_daily_open_close_agg(ticker, date, adjusted=None, ...) -> DailyOpenCloseAgg
client.list_aggs(ticker, multiplier, timespan, from_, to, adjusted=None, sort=None,
                 limit=None, ...) -> Iterator[Agg]
```

`get_snapshot_all` joins a list passed as `tickers` into a comma-separated string for you.

`TickerSnapshot` maps the JSON fields to Python attributes in snake_case:

| Attribute | JSON | Type |
|---|---|---|
| `ticker` | `ticker` | str |
| `todays_change` | `todaysChange` | float |
| `todays_change_percent` | `todaysChangePerc` | float |
| `updated` | `updated` | int (ns) |
| `day` | `day` | `Agg` (`open, high, low, close, volume, vwap, timestamp, transactions`) |
| `prev_day` | `prevDay` | `Agg` |
| `min` | `min` | `MinuteSnapshot` (`open, high, low, close, volume, vwap, accumulated_volume, timestamp, transactions`) |
| `last_trade` | `lastTrade` | `LastTrade` (`price, size, sip_timestamp, exchange, …`) |
| `last_quote` | `lastQuote` | `LastQuote` |
| `fair_market_value` | `fmv` | float |

`GroupedDailyAgg` has `ticker` (from `T`), `open`, `high`, `low`, `close`, `volume`, `vwap`, `timestamp` (ms) and `transactions`.

---

## 8. Working Python examples

### 8.1 Real-time or delayed prices for several tickers (one request)

```python
"""Live prices for several tickers via the filtered full-market snapshot."""

import os
from datetime import datetime, timezone

from massive import RESTClient
from massive.exceptions import BadResponse

TICKERS = ["AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"]


def current_price(snap) -> float | None:
    """Best available price: last trade, then minute close, then day close, then previous close."""
    if snap.last_trade and snap.last_trade.price:
        return snap.last_trade.price
    if snap.min and snap.min.close:
        return snap.min.close
    if snap.day and snap.day.close:
        return snap.day.close
    if snap.prev_day and snap.prev_day.close:
        return snap.prev_day.close
    return None


def main() -> None:
    client = RESTClient(api_key=os.environ["MASSIVE_API_KEY"])
    try:
        snapshots = client.get_snapshot_all("stocks", tickers=TICKERS)
    except BadResponse as exc:  # message is the raw JSON body
        if "NOT_AUTHORIZED" in str(exc):
            print("Plan does not include snapshots; use end-of-day data instead.")
            return
        raise

    for snap in snapshots:
        price = current_price(snap)
        ts = (
            datetime.fromtimestamp(snap.updated / 1e9, tz=timezone.utc)
            if snap.updated
            else None
        )
        print(f"{snap.ticker:6} {price:>10.2f}  {snap.todays_change_percent:+.2f}%  {ts}")

    missing = set(TICKERS) - {s.ticker for s in snapshots}
    if missing:
        print("No data for:", ", ".join(sorted(missing)))


if __name__ == "__main__":
    main()
```

### 8.2 End-of-day prices for several tickers (free tier, one request)

```python
"""Latest end-of-day close for several tickers via grouped daily aggregates."""

import os
from datetime import date, timedelta

from massive import RESTClient

TICKERS = {"AAPL", "GOOGL", "MSFT", "AMZN", "TSLA"}


def latest_eod(client: RESTClient, tickers: set[str], max_lookback: int = 5) -> dict[str, float]:
    """Walk back from yesterday until a trading day with data is found (weekends/holidays)."""
    day = date.today()
    for _ in range(max_lookback):
        day -= timedelta(days=1)
        bars = client.get_grouped_daily_aggs(day.isoformat(), adjusted=True)
        if bars:
            return {b.ticker: b.close for b in bars if b.ticker in tickers}
    return {}


if __name__ == "__main__":
    client = RESTClient(api_key=os.environ["MASSIVE_API_KEY"])
    for ticker, close in sorted(latest_eod(client, TICKERS).items()):
        print(f"{ticker:6} {close:>10.2f}")
```

The grouped endpoint can be called for today's date while the session is still open. On Basic it returns nothing until the end of the day, which is why the loop starts at yesterday.

### 8.3 Without the SDK (plain `httpx`): status-code-aware error handling

```python
"""Snapshot request with explicit HTTP status handling."""

import os

import httpx

BASE = "https://api.massive.com"


def fetch_snapshot(tickers: list[str]) -> dict:
    resp = httpx.get(
        f"{BASE}/v2/snapshot/locale/us/markets/stocks/tickers",
        params={"tickers": ",".join(tickers)},
        headers={"Authorization": f"Bearer {os.environ['MASSIVE_API_KEY']}"},
        timeout=10.0,
    )
    if resp.status_code == 200:
        return resp.json()
    if resp.status_code == 401:
        raise PermissionError(f"Invalid Massive API key: {resp.text}")
    if resp.status_code == 403:
        raise PermissionError(f"Plan not entitled to this data: {resp.text}")
    if resp.status_code == 429:
        raise RuntimeError("Rate limited (free tier is 5 requests/minute)")
    resp.raise_for_status()
    return resp.json()


if __name__ == "__main__":
    data = fetch_snapshot(["AAPL", "NVDA"])
    for t in data.get("tickers", []):
        print(t["ticker"], t.get("lastTrade", {}).get("p") or t["day"]["c"] or t["prevDay"]["c"])
```

### 8.4 Calling the sync client from asyncio (how FinAlly's poller will do it)

```python
import asyncio

from massive import RESTClient


async def poll_once(client: RESTClient, tickers: list[str]):
    return await asyncio.to_thread(client.get_snapshot_all, "stocks", tickers=tickers)
```

---

## 9. Recommended strategy for FinAlly

1. **Mode detection at startup.** Make one snapshot call. If it succeeds, use **snapshot mode**. If it fails with `BadResponse` containing `NOT_AUTHORIZED`, which is the free plan, switch to **EOD mode**.
2. **Snapshot mode:** every `poll_interval` seconds (default 15 s, configurable with `MASSIVE_POLL_INTERVAL`), call `get_snapshot_all("stocks", tickers=watchlist)` and pick each price as in §4.1.
3. **EOD mode:** call `get_grouped_daily_aggs` for the latest trading day, then re-check every 60 s or more (well under 5 requests a minute). Prices only change once a day, so the UI shows a steady EOD price. The SSE layer still runs normally.
4. **Errors:** catch every exception in the poll loop. A failed cycle keeps the last cached price. On 429, double the interval, up to 60 s. On 401, log once and stop polling.
5. **Never** request the unfiltered full market snapshot in the loop.
6. Uppercase tickers before sending them. The `tickers` parameter is case-sensitive.

---

## Sources

- Quickstart (auth, base URL, pagination): <https://massive.com/docs/rest/quickstart>
- Stocks overview (sessions, 23/5 trading, trading-day naming, snapshot reset): <https://massive.com/docs/rest/stocks/overview.md>
- Full Market Snapshot: <https://massive.com/docs/rest/stocks/snapshots/full-market-snapshot>
- Single Ticker Snapshot: <https://massive.com/docs/rest/stocks/snapshots/single-ticker-snapshot>
- Unified Snapshot: <https://massive.com/docs/rest/stocks/snapshots/unified-snapshot>
- Last Trade: <https://massive.com/docs/rest/stocks/trades-quotes/last-trade>
- Previous Day Bar: <https://massive.com/docs/rest/stocks/aggregates/previous-day-bar>
- Daily Market Summary: <https://massive.com/docs/rest/stocks/aggregates/daily-market-summary>
- Daily Ticker Summary: <https://massive.com/docs/rest/stocks/aggregates/daily-ticker-summary>
- Custom Bars: <https://massive.com/docs/rest/stocks/aggregates/custom-bars>
- Request limits (KB): <https://massive.com/knowledge-base/article/what-is-the-request-limit-for-massives-restful-apis>
- Migration guides (errors, rate limits): <https://massive.com/docs/migration/guides/finnhub>, <https://massive.com/docs/migration/guides/alpha-vantage>, <https://massive.com/docs/migration/guides/twelve-data>
- Pricing: <https://massive.com/pricing>
- Rebrand announcement: <https://massive.com/blog/polygon-is-now-massive>
- Python client: <https://github.com/massive-com/client-python> (`massive/rest/__init__.py`, `rest/base.py`, `rest/aggs.py`, `rest/snapshot.py`, `rest/models/snapshot.py`, `exceptions.py`)

**Not found in the official docs:** the JSON shape of error bodies, a maximum ticker count for the `tickers` filter on the v2 snapshot, and the prices of the Basic, Starter and Developer plans (the pricing grid is rendered in the browser). The guidance above for these is conservative on purpose.
