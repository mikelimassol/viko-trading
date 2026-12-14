"""Correlated GBM price simulator and its MarketDataSource wrapper."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Iterable
from datetime import datetime, timezone

import numpy as np

from app.market.cache import PriceCache
from app.market.interface import MarketDataSource
from app.market.models import normalize_ticker
from app.market.seed_prices import TickerParams, pair_correlation, params_for

logger = logging.getLogger(__name__)

TRADING_SECONDS_PER_YEAR = 252 * 6.5 * 3600  # 5,896,800
MIN_PRICE = 0.01


class GBMSimulator:
    """Correlated GBM price generator for a dynamic set of tickers.

    Pure and synchronous: no asyncio, no cache, deterministic for a given seed.
    """

    def __init__(
        self,
        tickers: Iterable[str] = (),
        *,
        tick_interval: float = 0.5,
        time_scale: float = 10.0,
        event_probability: float = 0.001,
        event_range: tuple[float, float] = (0.02, 0.05),
        seed: int | None = None,
    ) -> None:
        if tick_interval <= 0 or time_scale <= 0:
            raise ValueError("tick_interval and time_scale must be positive")
        self._rng = np.random.default_rng(seed)
        self._dt = tick_interval * time_scale / TRADING_SECONDS_PER_YEAR
        self._event_probability = event_probability
        self._event_range = event_range
        self._tickers: list[str] = []  # row order of every array below
        self._params: list[TickerParams] = []
        self._prices = np.empty(0)
        self._mu = np.empty(0)
        self._sigma = np.empty(0)
        self._chol = np.empty((0, 0))
        for t in tickers:
            self.add_ticker(t)

    # -- ticker management -------------------------------------------------
    def add_ticker(self, ticker: str) -> float:
        key = normalize_ticker(ticker)
        if key in self._tickers:
            return self.get_price(key)  # type: ignore[return-value]
        p = params_for(key)
        self._tickers.append(key)
        self._params.append(p)
        self._prices = np.append(self._prices, p.seed_price)
        self._mu = np.append(self._mu, p.drift)
        self._sigma = np.append(self._sigma, p.volatility)
        self._rebuild_correlation()
        return p.seed_price

    def remove_ticker(self, ticker: str) -> None:
        key = ticker.strip().upper()
        if key not in self._tickers:
            return
        i = self._tickers.index(key)
        del self._tickers[i]
        del self._params[i]
        self._prices = np.delete(self._prices, i)
        self._mu = np.delete(self._mu, i)
        self._sigma = np.delete(self._sigma, i)
        self._rebuild_correlation()

    def get_tickers(self) -> list[str]:
        return sorted(self._tickers)

    def get_price(self, ticker: str) -> float | None:
        key = ticker.strip().upper()
        if key not in self._tickers:
            return None
        return float(self._prices[self._tickers.index(key)])

    @property
    def correlation_shape(self) -> tuple[int, int]:
        return self._chol.shape  # type: ignore[return-value]

    # -- maths -------------------------------------------------------------
    def _correlation_matrix(self) -> np.ndarray:
        n = len(self._params)
        c = np.eye(n)
        for i in range(n):
            for j in range(i + 1, n):
                c[i, j] = c[j, i] = pair_correlation(self._params[i], self._params[j])
        return c

    def _rebuild_correlation(self) -> None:
        n = len(self._tickers)
        if n == 0:
            self._chol = np.empty((0, 0))
            return
        c = self._correlation_matrix()
        try:
            self._chol = np.linalg.cholesky(c)
        except np.linalg.LinAlgError:
            logger.warning("Correlation matrix not positive definite; shrinking toward I")
            self._chol = np.linalg.cholesky(0.9 * c + 0.1 * np.eye(n))

    def step(self) -> dict[str, float]:
        """Advance every ticker by one tick and return {ticker: new_price}."""
        n = len(self._tickers)
        if n == 0:
            return {}
        z = self._chol @ self._rng.standard_normal(n)
        drift = (self._mu - 0.5 * self._sigma**2) * self._dt
        diffusion = self._sigma * np.sqrt(self._dt) * z
        self._prices = self._prices * np.exp(drift + diffusion)

        hits = self._rng.random(n) < self._event_probability
        if hits.any():
            size = self._rng.uniform(*self._event_range, size=n)
            sign = self._rng.choice((-1.0, 1.0), size=n)
            shocked = self._prices * (1 + sign * size)
            for i in np.flatnonzero(hits):
                logger.debug("event %s %+.1f%%", self._tickers[i], sign[i] * size[i] * 100)
            self._prices = np.where(hits, shocked, self._prices)

        self._prices = np.maximum(self._prices, MIN_PRICE)
        return dict(zip(self._tickers, self._prices.tolist()))


class SimulatorDataSource(MarketDataSource):
    """MarketDataSource backed by GBMSimulator, ticking in an asyncio task."""

    name = "simulator"

    def __init__(
        self,
        cache: PriceCache,
        *,
        tick_interval: float = 0.5,
        time_scale: float = 10.0,
        event_probability: float = 0.001,
        seed: int | None = None,
    ) -> None:
        super().__init__(cache)
        self._sim = GBMSimulator(
            tick_interval=tick_interval,
            time_scale=time_scale,
            event_probability=event_probability,
            seed=seed,
        )
        self._tick_interval = tick_interval
        self._task: asyncio.Task | None = None
        self._ticks = 0

    async def start(self, tickers: list[str]) -> None:
        if self._task is not None:
            raise RuntimeError("Simulator already started")
        for t in tickers:
            await self.add_ticker(t)  # seeds the cache (contract C1)
        self._task = asyncio.create_task(self._run(), name="market-simulator")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def add_ticker(self, ticker: str) -> None:
        key = normalize_ticker(ticker)
        if key in self._sim.get_tickers():
            return
        price = self._sim.add_ticker(key)
        self._cache.update(key, price, source=self.name)

    async def remove_ticker(self, ticker: str) -> None:
        self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers()

    def status(self) -> dict:
        return {**super().status(), "running": self._task is not None, "ticks": self._ticks}

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        next_tick = loop.time()
        while True:
            try:
                now = datetime.now(timezone.utc)
                for ticker, price in self._sim.step().items():
                    self._cache.update(ticker, price, timestamp=now, source=self.name)
                self._ticks += 1
            except Exception:  # contract C5
                logger.exception("Simulator tick failed")
            next_tick += self._tick_interval
            delay = next_tick - loop.time()
            if delay < 0:  # fell behind (e.g. laptop slept): resync, don't burst
                next_tick = loop.time()
                delay = 0
            await asyncio.sleep(delay)
