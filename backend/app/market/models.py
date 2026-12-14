"""Immutable price observation passed from producers to consumers."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum

_TICKER_RE = re.compile(r"^[A-Z][A-Z0-9.\-]{0,9}$")


def normalize_ticker(ticker: str) -> str:
    """Return the canonical form of a ticker: stripped and uppercase.

    Raises:
        ValueError: if the result is not 1-10 chars of A-Z, 0-9, '.', '-'
            starting with a letter (e.g. "BRK.B", "RDS-A").
    """
    t = ticker.strip().upper()
    if not _TICKER_RE.fullmatch(t):
        raise ValueError(f"Invalid ticker symbol: {ticker!r}")
    return t


class Direction(StrEnum):
    """Direction of the latest price move, compared with the previous price."""

    UP = "up"
    DOWN = "down"
    FLAT = "flat"


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """One immutable price observation for one ticker."""

    ticker: str
    price: float
    previous_price: float
    timestamp: datetime
    source: str = field(default="simulator", compare=False)

    @property
    def change(self) -> float:
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> Direction:
        if self.price > self.previous_price:
            return Direction.UP
        if self.price < self.previous_price:
            return Direction.DOWN
        return Direction.FLAT

    def to_dict(self) -> dict:
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction.value,
            "timestamp": self.timestamp.isoformat(),
        }
