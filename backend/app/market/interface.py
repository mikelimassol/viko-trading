"""Abstract base class every market data source implements."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Iterable

from app.market.cache import PriceCache


class MarketDataSource(ABC):
    """Produces prices for a dynamic set of tickers and writes them into a PriceCache.

    Lifecycle: construct (via the factory) -> await start(tickers) ->
    add_ticker/remove_ticker any number of times -> await stop().
    """

    #: "simulator" or "massive". Subclasses override with a class attribute.
    name: str = "abstract"

    def __init__(self, cache: PriceCache) -> None:
        self._cache = cache

    @property
    def cache(self) -> PriceCache:
        return self._cache

    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Seed the cache for `tickers`, then begin producing in a background task.

        Raises RuntimeError if already started.
        """

    @abstractmethod
    async def stop(self) -> None:
        """Cancel the background task and release resources. Idempotent; < 1 s."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Start tracking a ticker (no-op if already tracked)."""

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker and drop it from the cache (no-op if unknown)."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Currently tracked tickers, uppercase and sorted."""

    def status(self) -> dict:
        """Diagnostics for /api/health. Subclasses may add keys."""
        return {"source": self.name, "tickers": len(self.get_tickers())}

    async def sync_tickers(self, desired: Iterable[str]) -> None:
        """Make the tracked set equal `desired` (adds missing, removes extra)."""
        want = {t.strip().upper() for t in desired}
        have = set(self.get_tickers())
        for t in sorted(have - want):
            await self.remove_ticker(t)
        for t in sorted(want - have):
            await self.add_ticker(t)
