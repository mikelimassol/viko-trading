from __future__ import annotations

import asyncio
import subprocess
import sys

import numpy as np
import pytest

from app.market.cache import PriceCache
from app.market.seed_prices import (
    CROSS_GROUP_CORR,
    DEFAULT_TICKERS,
    TICKER_PARAMS,
    params_for,
    pair_correlation,
)
from app.market.simulator import TRADING_SECONDS_PER_YEAR, GBMSimulator, SimulatorDataSource

TECH_FIN = ["AAPL", "MSFT", "JPM"]


def log_returns(sim: GBMSimulator, steps: int) -> dict[str, np.ndarray]:
    tickers = sim.get_tickers()
    path = np.array([[p[t] for t in tickers] for p in (sim.step() for _ in range(steps))])
    rets = np.diff(np.log(path), axis=0)
    return {t: rets[:, i] for i, t in enumerate(tickers)}


def test_positive_prices_under_extreme_vol():
    sim = GBMSimulator(["AAPL"], seed=1, time_scale=1000)
    sim._sigma[:] = 2.0
    for _ in range(10_000):
        assert min(sim.step().values()) > 0


def test_gbm_statistics():
    sim = GBMSimulator(["AAPL"], seed=7, time_scale=1, event_probability=0.0)
    r = log_returns(sim, 50_000)["AAPL"]
    dt = 0.5 / TRADING_SECONDS_PER_YEAR
    mu, sigma = 0.08, 0.25
    assert r.std() == pytest.approx(sigma * np.sqrt(dt), rel=0.02)
    assert abs(r.mean() - (mu - sigma**2 / 2) * dt) < 3 * r.std() / np.sqrt(len(r))


def test_correlation():
    sim = GBMSimulator(TECH_FIN, seed=3, event_probability=0.0)
    r = log_returns(sim, 20_000)
    assert np.corrcoef(r["AAPL"], r["MSFT"])[0, 1] == pytest.approx(0.6, abs=0.05)
    assert np.corrcoef(r["AAPL"], r["JPM"])[0, 1] == pytest.approx(0.3, abs=0.05)


def test_events_always_and_never():
    always = GBMSimulator(["AAPL"], seed=1, time_scale=1e-9, event_probability=1.0)
    prev = always.get_price("AAPL")
    for _ in range(100):
        cur = always.step()["AAPL"]
        assert 0.0199 <= abs(cur / prev - 1) <= 0.0501
        prev = cur
    never = GBMSimulator(["AAPL"], seed=1, time_scale=1e-9, event_probability=0.0)
    for _ in range(100):
        assert never.step()["AAPL"] == pytest.approx(190.0, rel=1e-4)


def test_determinism():
    a = GBMSimulator(TECH_FIN, seed=99)
    b = GBMSimulator(TECH_FIN, seed=99)
    assert [a.step() for _ in range(50)] == [b.step() for _ in range(50)]


def test_different_seeds_differ():
    a = GBMSimulator(TECH_FIN, seed=1)
    b = GBMSimulator(TECH_FIN, seed=2)
    assert a.step() != b.step()


def test_add_remove_rebuilds_matrix():
    sim = GBMSimulator(TECH_FIN, seed=1)
    assert sim.correlation_shape == (3, 3)
    sim.step()
    msft = sim.get_price("MSFT")
    sim.remove_ticker("AAPL")
    assert sim.correlation_shape == (2, 2)
    assert sim.get_price("MSFT") == msft
    sim.add_ticker("PYPL")
    assert sim.correlation_shape == (3, 3)
    assert set(sim.step()) == {"MSFT", "JPM", "PYPL"}


def test_empty_simulator_steps_to_empty_dict():
    sim = GBMSimulator()
    assert sim.step() == {}
    assert sim.get_tickers() == []
    assert sim.correlation_shape == (0, 0)
    sim.add_ticker("AAPL")
    sim.remove_ticker("AAPL")
    assert sim.step() == {}


def test_add_existing_returns_current_price_and_remove_unknown_noop():
    sim = GBMSimulator(["AAPL"], seed=1)
    sim.step()
    assert sim.add_ticker("aapl") == sim.get_price("AAPL")
    sim.remove_ticker("ZZZ")
    assert sim.get_tickers() == ["AAPL"]
    assert sim.get_price("ZZZ") is None


def test_add_invalid_ticker_raises():
    with pytest.raises(ValueError):
        GBMSimulator().add_ticker("AAPL,MSFT")


def test_invalid_intervals_rejected():
    with pytest.raises(ValueError):
        GBMSimulator(tick_interval=0)
    with pytest.raises(ValueError):
        GBMSimulator(time_scale=-1)


def test_seed_prices_used_initially():
    sim = GBMSimulator(DEFAULT_TICKERS)
    for t in DEFAULT_TICKERS:
        assert sim.get_price(t) == TICKER_PARAMS[t].seed_price


def test_non_positive_definite_matrix_falls_back(monkeypatch):
    import app.market.simulator as mod

    monkeypatch.setattr(mod, "pair_correlation", lambda a, b: -0.55)
    sim = GBMSimulator(["AAPL", "MSFT", "JPM"], seed=1)
    assert len(sim.step()) == 3


def test_pair_correlation_rules():
    assert pair_correlation(params_for("AAPL"), params_for("MSFT")) == 0.6
    assert pair_correlation(params_for("JPM"), params_for("V")) == 0.5
    assert pair_correlation(params_for("AAPL"), params_for("JPM")) == CROSS_GROUP_CORR
    assert pair_correlation(params_for("PYPL"), params_for("XYZ")) == CROSS_GROUP_CORR


def test_unknown_ticker_seed_stable_across_processes():
    here = params_for("PYPL").seed_price
    code = "from app.market.seed_prices import params_for; print(params_for('PYPL').seed_price)"
    other = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert float(other.stdout) == here
    assert 20.0 <= here <= 400.0


# -- SimulatorDataSource ----------------------------------------------------
async def test_source_updates_cache_over_time():
    cache = PriceCache()
    src = SimulatorDataSource(cache, tick_interval=0.02, seed=5)
    await src.start(["AAPL", "NVDA"])
    v = cache.version
    await asyncio.sleep(0.15)
    await src.stop()
    assert cache.version > v
    assert src.status()["ticks"] >= 2 and src.status()["running"] is False
    assert cache.get("AAPL").source == "simulator"


async def test_add_ticker_seeds_cache_immediately():
    cache = PriceCache()
    src = SimulatorDataSource(cache, seed=1)
    await src.add_ticker("pypl")
    assert cache.get_price("PYPL") == params_for("PYPL").seed_price
