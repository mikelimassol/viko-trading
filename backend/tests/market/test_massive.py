from __future__ import annotations

import asyncio
from datetime import date, datetime, timezone
from types import SimpleNamespace as NS

from massive.exceptions import BadResponse
from urllib3.exceptions import MaxRetryError, ResponseError

from app.market.cache import PriceCache
from app.market.massive_client import (
    ErrorKind,
    MassiveDataSource,
    MassiveMode,
    classify_error,
    snapshot_price,
)
from tests.market.fakes import NOT_AUTHORIZED, UNKNOWN_KEY, FakeRESTClient

MONDAY = date(2026, 12, 14)


def test_snapshot_price_fallbacks():
    bar = lambda c: NS(close=c, timestamp=1_765_400_400_000)  # noqa: E731
    base = dict(ticker="AAPL", updated=None, last_trade=None, min=None, day=None, prev_day=None)
    assert snapshot_price(NS(**{**base, "prev_day": bar(190.07)}))[0] == 190.07
    assert snapshot_price(NS(**{**base, "prev_day": bar(190.07), "day": bar(191.0)}))[0] == 191.0
    m = NS(close=191.3, timestamp=1_765_468_740_000)
    assert snapshot_price(NS(**{**base, "day": bar(191.0), "min": m}))[0] == 191.3
    lt = NS(price=191.31, sip_timestamp=1_765_468_799_123_456_789)
    price, ts = snapshot_price(NS(**{**base, "min": m, "last_trade": lt}))
    assert price == 191.31 and ts.tzinfo is not None and ts.year == 2025
    # after the daily reset day/min are zeros
    assert snapshot_price(NS(**{**base, "day": bar(0), "prev_day": bar(190.07)}))[0] == 190.07
    assert snapshot_price(NS(**base)) is None


def test_snapshot_price_timestamp_fallback_to_now():
    lt = NS(price=10.0, sip_timestamp=None)
    snap = NS(ticker="X", updated=None, last_trade=lt, min=None, day=None, prev_day=None)
    _, ts = snapshot_price(snap)
    assert (datetime.now(timezone.utc) - ts).total_seconds() < 5


def test_classify_error():
    assert classify_error(BadResponse(NOT_AUTHORIZED)) is ErrorKind.NOT_ENTITLED
    assert classify_error(BadResponse(UNKNOWN_KEY)) is ErrorKind.AUTH
    assert classify_error(BadResponse("You exceeded the maximum requests per minute")) is ErrorKind.RATE_LIMITED
    assert classify_error(BadResponse("boom")) is ErrorKind.OTHER
    e429 = MaxRetryError(None, "/v2/snapshot", ResponseError("too many 429 error responses"))
    assert classify_error(e429) is ErrorKind.RATE_LIMITED
    assert classify_error(ConnectionError("x")) is ErrorKind.OTHER


async def test_snapshot_mode_polls_all_tickers_in_one_call():
    client = FakeRESTClient({"AAPL": 191.31, "MSFT": 420.5})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=0.05, client=client)
    await src.start(["aapl", "MSFT", "NOPE"])
    assert src.mode is MassiveMode.SNAPSHOT
    assert client.snapshot_calls[0] == ["AAPL", "MSFT", "NOPE"]
    assert src.cache.get_price("AAPL") == 191.31
    assert src.cache.get("NOPE") is None  # unknown tickers are simply absent
    assert src.cache.get("AAPL").source == "massive"
    await src.stop()


async def test_add_ticker_does_one_off_fetch_in_snapshot_mode():
    client = FakeRESTClient({"AAPL": 1.0, "MSFT": 2.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=60, client=client)
    await src.start(["AAPL"])
    await src.add_ticker("MSFT")
    assert client.snapshot_calls[-1] == ["MSFT"]
    assert src.cache.get_price("MSFT") == 2.0
    await src.stop()


async def test_add_ticker_one_off_failure_is_swallowed():
    client = FakeRESTClient({"AAPL": 1.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=60, client=client)
    await src.start(["AAPL"])
    client.fail_next = ConnectionError("down")
    await src.add_ticker("MSFT")
    assert "MSFT" in src.get_tickers()
    await src.stop()


async def test_no_tickers_means_no_request():
    client = FakeRESTClient({"AAPL": 1.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=60, client=client)
    await src.start([])
    assert client.snapshot_calls == []
    await src.stop()


async def test_falls_back_to_eod_on_free_plan():
    client = FakeRESTClient(
        snapshot_error=NOT_AUTHORIZED,
        grouped={"2026-12-12": {}, "2026-12-11": {"AAPL": 190.07, "MSFT": 418.0, "IBM": 250.0}},
    )
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=15, client=client,
                            today=lambda: MONDAY)
    await src.start(["AAPL", "MSFT"])
    assert src.mode is MassiveMode.EOD
    assert src.poll_interval == 60
    assert client.grouped_calls == ["2026-12-13", "2026-12-12", "2026-12-11"]  # Sun, Sat, Fri
    assert src.cache.get_price("AAPL") == 190.07
    assert src.cache.get("AAPL").timestamp == datetime(2026, 12, 11, 21, 0, tzinfo=timezone.utc)
    await src.add_ticker("IBM")  # filled from memory, no new request
    assert src.cache.get_price("IBM") == 250.0
    assert len(client.grouped_calls) == 3
    assert src.status()["mode"] == "eod"
    await src.stop()


async def test_eod_not_refetched_within_window():
    client = FakeRESTClient(snapshot_error=NOT_AUTHORIZED, grouped={"2026-12-13": {"AAPL": 1.0}})
    src = MassiveDataSource(PriceCache(), api_key="k", client=client, today=lambda: MONDAY)
    await src.start(["AAPL"])
    n = len(client.grouped_calls)
    await src._poll_once()
    await src._poll_once()
    assert len(client.grouped_calls) == n
    await src.stop()


async def test_eod_with_no_data_keeps_cache_empty():
    client = FakeRESTClient(snapshot_error=NOT_AUTHORIZED)
    src = MassiveDataSource(PriceCache(), api_key="k", client=client, today=lambda: MONDAY)
    await src.start(["AAPL"])
    assert len(client.grouped_calls) == 7  # full look-back
    assert src.cache.get("AAPL") is None
    await src.stop()


async def test_bad_key_disables_polling_but_keeps_app_alive():
    client = FakeRESTClient(snapshot_error=UNKNOWN_KEY)
    src = MassiveDataSource(PriceCache(), api_key="bad", poll_interval=0.01, client=client)
    await src.start(["AAPL"])
    assert src.mode is MassiveMode.DISABLED
    await asyncio.sleep(0.05)
    assert len(client.snapshot_calls) == 1
    assert src.status()["last_error"].startswith("auth")
    await src.stop()


async def test_other_error_keeps_last_prices_and_records_error():
    client = FakeRESTClient({"AAPL": 5.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=15, client=client)
    await src.start(["AAPL"])
    client.fail_next = ConnectionError("down")
    await src._poll_once()
    assert src.cache.get_price("AAPL") == 5.0
    assert src.status()["last_error"].startswith("other")
    await src._poll_once()
    assert src.status()["last_error"] is None and src.status()["last_success"]


async def test_rate_limit_backoff_and_recovery():
    client = FakeRESTClient({"AAPL": 1.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=15, client=client)
    src._tickers = {"AAPL"}
    for expected in (30, 60, 60):
        client.fail_next = MaxRetryError(None, "/", ResponseError("too many 429 error responses"))
        await src._poll_once()
        assert src.poll_interval == expected
    await src._poll_once()
    assert src.poll_interval == 30
    await src._poll_once()
    assert src.poll_interval == 15


async def test_removed_ticker_not_resurrected_by_inflight_poll():
    client = FakeRESTClient({"AAPL": 1.0, "MSFT": 2.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=15, client=client)
    src._tickers = {"AAPL", "MSFT"}
    snaps = client.get_snapshot_all("stocks", tickers=["AAPL", "MSFT"])
    await src.remove_ticker("MSFT")  # removed while the "request" was in flight
    src._apply_snapshots(snaps)
    assert src.cache.get("MSFT") is None
