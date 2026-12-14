"""Thread-safe in-memory store of the latest price per ticker."""

from __future__ import annotations

import threading
from datetime import datetime, timezone

from app.market.models import PriceUpdate


class PriceCache:
    """Latest PriceUpdate per ticker plus a monotonically increasing version counter."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._prices: dict[str, PriceUpdate] = {}
        self._version = 0

    def update(
        self,
        ticker: str,
        price: float,
        timestamp: datetime | None = None,
        source: str = "simulator",
    ) -> PriceUpdate:
        """Record a new price and return the resulting PriceUpdate.

        previous_price comes from the existing entry (or equals price the first
        time a ticker is seen). price is rounded to 2 dp; version is bumped even
        when the price is unchanged (a FLAT update means "feed alive, no move").
        """
        if price <= 0:
            raise ValueError(f"Price must be positive, got {price} for {ticker}")
        key = ticker.strip().upper()
        ts = timestamp or datetime.now(timezone.utc)
        if ts.tzinfo is None:
            raise ValueError("timestamp must be timezone-aware")
        rounded = round(float(price), 2)
        with self._lock:
            prev = self._prices.get(key)
            upd = PriceUpdate(
                ticker=key,
                price=rounded,
                previous_price=prev.price if prev else rounded,
                timestamp=ts,
                source=source,
            )
            self._prices[key] = upd
            self._version += 1
            return upd

    def get(self, ticker: str) -> PriceUpdate | None:
        with self._lock:
            return self._prices.get(ticker.strip().upper())

    def get_price(self, ticker: str) -> float | None:
        upd = self.get(ticker)
        return upd.price if upd else None

    def get_all(self) -> dict[str, PriceUpdate]:
        """Shallow copy; safe to iterate while producers keep writing."""
        with self._lock:
            return dict(self._prices)

    def remove(self, ticker: str) -> None:
        with self._lock:
            if self._prices.pop(ticker.strip().upper(), None) is not None:
                self._version += 1

    @property
    def version(self) -> int:
        with self._lock:
            return self._version

    def __len__(self) -> int:
        with self._lock:
            return len(self._prices)

    def __contains__(self, ticker: object) -> bool:
        if not isinstance(ticker, str):
            return False
        with self._lock:
            return ticker.strip().upper() in self._prices
