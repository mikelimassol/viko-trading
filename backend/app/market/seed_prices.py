"""Seed prices, per-ticker GBM parameters and correlation groups."""

from __future__ import annotations

import zlib
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TickerParams:
    seed_price: float
    drift: float  # mu, annual
    volatility: float  # sigma, annual
    group: str | None  # correlation group


TICKER_PARAMS: dict[str, TickerParams] = {
    "AAPL": TickerParams(190.0, 0.08, 0.25, "tech"),
    "GOOGL": TickerParams(175.0, 0.08, 0.28, "tech"),
    "MSFT": TickerParams(420.0, 0.08, 0.24, "tech"),
    "AMZN": TickerParams(185.0, 0.09, 0.30, "tech"),
    "META": TickerParams(500.0, 0.10, 0.35, "tech"),
    "NVDA": TickerParams(130.0, 0.12, 0.50, "tech"),
    "NFLX": TickerParams(650.0, 0.09, 0.38, "tech"),
    "TSLA": TickerParams(250.0, 0.05, 0.60, "auto"),
    "JPM": TickerParams(200.0, 0.06, 0.20, "finance"),
    "V": TickerParams(280.0, 0.07, 0.18, "finance"),
}

DEFAULT_TICKERS: tuple[str, ...] = (
    "AAPL", "GOOGL", "MSFT", "AMZN", "TSLA", "NVDA", "META", "JPM", "V", "NFLX",
)

GROUP_CORR: dict[str, float] = {"tech": 0.6, "finance": 0.5}
DEFAULT_GROUP_CORR = 0.5
CROSS_GROUP_CORR = 0.3

DEFAULT_DRIFT = 0.07
DEFAULT_VOLATILITY = 0.30
UNKNOWN_PRICE_RANGE = (20.0, 400.0)


def params_for(ticker: str) -> TickerParams:
    """Curated params for known tickers; stable synthetic params otherwise."""
    key = ticker.strip().upper()
    if key in TICKER_PARAMS:
        return TICKER_PARAMS[key]
    lo, hi = UNKNOWN_PRICE_RANGE
    frac = zlib.crc32(key.encode()) / 0xFFFFFFFF  # stable across processes
    return TickerParams(round(lo + frac * (hi - lo), 2), DEFAULT_DRIFT, DEFAULT_VOLATILITY, None)


def pair_correlation(a: TickerParams, b: TickerParams) -> float:
    """Correlation between two *different* tickers."""
    if a.group is not None and a.group == b.group:
        return GROUP_CORR.get(a.group, DEFAULT_GROUP_CORR)
    return CROSS_GROUP_CORR
