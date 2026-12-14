from __future__ import annotations

import json

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.market import PriceCache, create_market_data_source, create_stream_router
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource
from app.market.stream import format_sse, price_events


def test_factory_selection():
    assert isinstance(create_market_data_source(PriceCache(), env={}), SimulatorDataSource)
    assert isinstance(
        create_market_data_source(PriceCache(), env={"MASSIVE_API_KEY": "   "}), SimulatorDataSource
    )
    src = create_market_data_source(
        PriceCache(), env={"MASSIVE_API_KEY": "abc", "MASSIVE_POLL_INTERVAL": "5"}
    )
    assert isinstance(src, MassiveDataSource) and src.poll_interval == 5


def test_factory_bad_values_fall_back():
    src = create_market_data_source(
        PriceCache(), env={"SIMULATOR_TICK_INTERVAL": "fast", "SIMULATOR_SEED": "x"}
    )
    assert src._tick_interval == 0.5


def test_factory_clamps_minimums():
    sim = create_market_data_source(PriceCache(), env={"SIMULATOR_TICK_INTERVAL": "0.001"})
    assert sim._tick_interval == 0.05
    mas = create_market_data_source(
        PriceCache(), env={"MASSIVE_API_KEY": "k", "MASSIVE_POLL_INTERVAL": "0"}
    )
    assert mas.poll_interval == 1.0


def test_factory_seed_makes_simulator_deterministic():
    a = create_market_data_source(PriceCache(), env={"SIMULATOR_SEED": "42"})
    b = create_market_data_source(PriceCache(), env={"SIMULATOR_SEED": "42"})
    a._sim.add_ticker("AAPL")
    b._sim.add_ticker("AAPL")
    assert a._sim.step() == b._sim.step()


def test_factory_reads_os_environ(monkeypatch):
    monkeypatch.setenv("MASSIVE_API_KEY", "k")
    assert isinstance(create_market_data_source(PriceCache()), MassiveDataSource)


def test_format_sse():
    assert format_sse({"a": 1}, event_id=3) == 'event: prices\nid: 3\ndata: {"a":1}\n\n'
    assert format_sse({}, event="x") == "event: x\ndata: {}\n\n"


async def test_price_events_frames():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    connected = {"n": 0}

    async def is_disconnected():
        connected["n"] += 1
        return connected["n"] > 4

    frames = []
    gen = price_events(cache, is_disconnected, push_interval=0.01, heartbeat_interval=0.02)
    async for frame in gen:
        frames.append(frame)
        if len(frames) == 2:
            cache.update("AAPL", 191.0)
    assert frames[0] == "retry: 3000\n\n"
    first = json.loads(frames[1].split("data: ", 1)[1])
    assert first["AAPL"]["price"] == 190.0
    second = json.loads(frames[2].split("data: ", 1)[1])
    assert second["AAPL"]["direction"] == "up" and second["AAPL"]["previous_price"] == 190.0
    assert any(f.startswith(": keep-alive") for f in frames[3:])


async def test_removed_ticker_leaves_next_frame():
    cache = PriceCache()
    cache.update("AAPL", 1.0)
    cache.update("MSFT", 2.0)
    n = {"c": 0}

    async def is_disconnected():
        n["c"] += 1
        return n["c"] > 3

    frames = []
    async for f in price_events(cache, is_disconnected, push_interval=0.01):
        frames.append(f)
        if len(frames) == 2:
            cache.remove("MSFT")
    last = json.loads(frames[-1].split("data: ", 1)[1])
    assert list(last) == ["AAPL"]


def test_stream_route_headers_and_first_frame():
    cache = PriceCache()
    cache.update("AAPL", 190.0)
    app = FastAPI()
    app.include_router(create_stream_router(lambda: cache))
    with TestClient(app) as client, client.stream("GET", "/api/stream/prices") as r:
        assert r.status_code == 200
        assert r.headers["content-type"].startswith("text/event-stream")
        assert r.headers["cache-control"] == "no-cache"
        lines = r.iter_lines()
        seen = []
        for line in lines:
            seen.append(line)
            if line.startswith("data: "):
                break
    assert "retry: 3000" in seen
    assert json.loads(seen[-1][6:])["AAPL"]["price"] == 190.0
