"""Contract C1-C8: both sources must pass the same suite."""

from __future__ import annotations

import asyncio
import time

import pytest

from app.market.cache import PriceCache
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource
from tests.market.fakes import FakeRESTClient

PRICES = {"AAPL": 191.31, "MSFT": 420.5, "NVDA": 130.2, "PYPL": 70.1}


def make_simulator(cache: PriceCache):
    return SimulatorDataSource(cache, tick_interval=0.05, seed=42)


def make_massive(cache: PriceCache):
    return MassiveDataSource(cache, api_key="test", poll_interval=0.05,
                             client=FakeRESTClient(PRICES))


@pytest.fixture(params=[make_simulator, make_massive], ids=["simulator", "massive"])
async def source(request):
    cache = PriceCache()
    src = request.param(cache)
    yield src
    await src.stop()


async def test_c1_start_seeds_cache(source):
    await source.start(["AAPL", "MSFT"])
    assert source.cache.get("AAPL") is not None
    assert source.cache.get("MSFT") is not None


async def test_c1_start_twice_raises(source):
    await source.start(["AAPL"])
    with pytest.raises(RuntimeError):
        await source.start(["AAPL"])


async def test_c2_uppercase(source):
    await source.start([])
    await source.add_ticker(" aapl ")
    assert source.get_tickers() == ["AAPL"]
    assert "AAPL" in source.cache


async def test_c3_noops(source):
    await source.start(["AAPL"])
    await source.add_ticker("AAPL")
    await source.remove_ticker("ZZZZ")
    assert source.get_tickers() == ["AAPL"]


async def test_c4_remove(source):
    await source.start(["AAPL", "MSFT"])
    await source.remove_ticker("aapl")
    await asyncio.sleep(0.15)  # let a few ticks/polls run
    assert source.get_tickers() == ["MSFT"]
    assert source.cache.get("AAPL") is None


async def test_c5_survives_failures(source, monkeypatch):
    await source.start(["AAPL"])
    if isinstance(source, SimulatorDataSource):
        calls = {"n": 0}
        real = source._sim.step

        def flaky():
            calls["n"] += 1
            if calls["n"] == 1:
                raise RuntimeError("boom")
            return real()

        monkeypatch.setattr(source._sim, "step", flaky)
    else:
        source._client.fail_next = ConnectionError("network down")
    v = source.cache.version
    await asyncio.sleep(0.3)
    assert source.cache.version > v  # still producing after the failure


async def test_c6_stop_fast_and_idempotent(source):
    await source.start(["AAPL"])
    t0 = time.perf_counter()
    await source.stop()
    await source.stop()
    assert time.perf_counter() - t0 < 1.0


async def test_c7_price_format(source):
    await source.start(["AAPL", "MSFT"])
    await asyncio.sleep(0.15)
    for upd in source.cache.get_all().values():
        assert upd.price > 0 and round(upd.price, 2) == upd.price
        assert upd.timestamp.tzinfo is not None


async def test_c8_concurrent_mutation(source):
    await source.start(["AAPL"])

    async def churn():
        for _ in range(20):
            await source.add_ticker("NVDA")
            await asyncio.sleep(0)
            await source.remove_ticker("NVDA")

    await asyncio.gather(churn(), asyncio.sleep(0.2))
    assert source.get_tickers() == ["AAPL"]


async def test_sync_tickers(source):
    await source.start(["AAPL", "MSFT"])
    await source.sync_tickers(["msft", "NVDA"])
    assert source.get_tickers() == ["MSFT", "NVDA"]
    assert source.cache.get("AAPL") is None


async def test_status_has_basics(source):
    await source.start(["AAPL"])
    st = source.status()
    assert st["source"] == source.name and st["tickers"] == 1
