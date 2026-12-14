"""MarketDataSource that polls the Massive (ex-Polygon.io) REST API."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from datetime import date, datetime, timedelta, timezone
from enum import StrEnum
from typing import Any

from massive import RESTClient
from massive.exceptions import BadResponse
from urllib3.exceptions import MaxRetryError

from app.market.cache import PriceCache
from app.market.interface import MarketDataSource
from app.market.models import normalize_ticker

logger = logging.getLogger(__name__)

EOD_POLL_INTERVAL = 60.0
MAX_BACKOFF_INTERVAL = 60.0
EOD_MAX_LOOKBACK_DAYS = 7
EOD_REFETCH_SECONDS = 30 * 60  # the grouped response is ~11k rows; don't refetch every poll


class MassiveMode(StrEnum):
    SNAPSHOT = "snapshot"  # paid plans: filtered full-market snapshot
    EOD = "eod"  # free plan: grouped daily aggregates
    DISABLED = "disabled"  # bad API key: polling stopped, cache keeps last values


class ErrorKind(StrEnum):
    AUTH = "auth"  # 401: bad key
    NOT_ENTITLED = "not_entitled"  # 403 NOT_AUTHORIZED: plan lacks this data
    RATE_LIMITED = "rate_limited"  # 429
    OTHER = "other"


def classify_error(exc: BaseException) -> ErrorKind:
    """Map a client exception to an ErrorKind.

    BadResponse carries only the raw body (no status code), so we inspect text.
    429s are retried by urllib3 first and surface as MaxRetryError.
    """
    text = str(exc)
    if isinstance(exc, BadResponse):
        if "NOT_AUTHORIZED" in text or "not entitled" in text.lower():
            return ErrorKind.NOT_ENTITLED
        if "Unknown API Key" in text or "API Key" in text or "Unauthorized" in text:
            return ErrorKind.AUTH
        if "exceeded the maximum requests" in text:
            return ErrorKind.RATE_LIMITED
        return ErrorKind.OTHER
    if isinstance(exc, MaxRetryError) and "429" in text:
        return ErrorKind.RATE_LIMITED
    return ErrorKind.OTHER


def _ns_to_dt(ns: int | None) -> datetime | None:
    if not ns:
        return None
    return datetime.fromtimestamp(ns / 1e9, tz=timezone.utc)


def _ms_to_dt(ms: int | None) -> datetime | None:
    if not ms:
        return None
    return datetime.fromtimestamp(ms / 1e3, tz=timezone.utc)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def snapshot_price(snap: Any) -> tuple[float, datetime] | None:
    """Best price from a TickerSnapshot: lastTrade -> min -> day -> prevDay."""
    lt = snap.last_trade
    if lt is not None and lt.price:
        return lt.price, _ns_to_dt(lt.sip_timestamp) or _ns_to_dt(snap.updated) or _now()
    m = snap.min
    if m is not None and m.close:
        return m.close, _ms_to_dt(m.timestamp) or _ns_to_dt(snap.updated) or _now()
    for bar in (snap.day, snap.prev_day):
        if bar is not None and bar.close:
            return bar.close, _ns_to_dt(snap.updated) or _ms_to_dt(bar.timestamp) or _now()
    return None


class MassiveDataSource(MarketDataSource):
    """Polls Massive REST on an interval and writes prices into the cache."""

    name = "massive"

    def __init__(
        self,
        cache: PriceCache,
        *,
        api_key: str,
        poll_interval: float = 15.0,
        client: RESTClient | None = None,
        today: Any = date.today,  # injectable clock for EOD tests
    ) -> None:
        super().__init__(cache)
        self._client = client or RESTClient(
            api_key=api_key, connect_timeout=5.0, read_timeout=10.0, retries=2
        )
        self._base_interval = poll_interval
        self._interval = poll_interval
        self._tickers: set[str] = set()
        self._mode = MassiveMode.SNAPSHOT
        self._task: asyncio.Task | None = None
        self._today = today
        self._eod_closes: dict[str, float] = {}
        self._eod_date: date | None = None
        self._eod_fetched_at: datetime | None = None
        self._last_success: datetime | None = None
        self._last_error: str | None = None

    # -- lifecycle ---------------------------------------------------------
    async def start(self, tickers: list[str]) -> None:
        if self._task is not None:
            raise RuntimeError("Massive source already started")
        self._tickers = {normalize_ticker(t) for t in tickers}
        await self._poll_once()  # seeds cache and detects mode
        self._task = asyncio.create_task(self._run(), name="market-massive")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if task is None:
            return
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def add_ticker(self, ticker: str) -> None:
        key = normalize_ticker(ticker)
        if key in self._tickers:
            return
        self._tickers.add(key)
        if self._mode is MassiveMode.EOD:
            if key in self._eod_closes:
                self._write(key, self._eod_closes[key], self._eod_timestamp())
        elif self._mode is MassiveMode.SNAPSHOT:
            try:  # one-off fetch so the UI doesn't wait a whole poll interval
                snaps = await asyncio.to_thread(
                    self._client.get_snapshot_all, "stocks", tickers=[key]
                )
                self._apply_snapshots(snaps)
            except Exception as exc:  # next regular poll will retry
                logger.warning("One-off fetch for %s failed: %s", key, exc)

    async def remove_ticker(self, ticker: str) -> None:
        key = ticker.strip().upper()
        self._tickers.discard(key)
        self._cache.remove(key)

    def get_tickers(self) -> list[str]:
        return sorted(self._tickers)

    def status(self) -> dict:
        return {
            **super().status(),
            "mode": self._mode.value,
            "poll_interval": self._interval,
            "last_success": self._last_success.isoformat() if self._last_success else None,
            "last_error": self._last_error,
        }

    @property
    def mode(self) -> MassiveMode:
        return self._mode

    @property
    def poll_interval(self) -> float:
        return self._interval

    # -- polling -----------------------------------------------------------
    async def _run(self) -> None:
        while self._mode is not MassiveMode.DISABLED:
            await asyncio.sleep(self._interval)
            await self._poll_once()

    async def _poll_once(self) -> None:
        """One poll cycle. Never raises (contract C5)."""
        if not self._tickers and self._mode is MassiveMode.SNAPSHOT:
            return
        try:
            if self._mode is MassiveMode.SNAPSHOT:
                await self._poll_snapshot()
            elif self._mode is MassiveMode.EOD:
                await self._poll_eod()
            self._on_success()
        except Exception as exc:
            self._on_error(exc)

    async def _poll_snapshot(self) -> None:
        tickers = self.get_tickers()
        try:
            snaps = await asyncio.to_thread(self._client.get_snapshot_all, "stocks", tickers=tickers)
        except Exception as exc:
            if classify_error(exc) is ErrorKind.NOT_ENTITLED:
                logger.warning("Massive plan has no snapshot access; switching to end-of-day mode")
                self._mode = MassiveMode.EOD
                self._interval = max(self._base_interval, EOD_POLL_INTERVAL)
                await self._poll_eod()
                return
            raise
        self._apply_snapshots(snaps)

    async def _poll_eod(self) -> None:
        now = _now()
        fresh = (
            self._eod_fetched_at is not None
            and now - self._eod_fetched_at < timedelta(seconds=EOD_REFETCH_SECONDS)
        )
        if not fresh:
            day = self._today()
            for _ in range(EOD_MAX_LOOKBACK_DAYS):
                day -= timedelta(days=1)
                if self._eod_date is not None and day <= self._eod_date:
                    break  # nothing newer than what we already hold
                bars = await asyncio.to_thread(
                    self._client.get_grouped_daily_aggs, day.isoformat(), adjusted=True
                )
                if bars:
                    self._eod_closes = {b.ticker: b.close for b in bars if b.ticker and b.close}
                    self._eod_date = day
                    break
            self._eod_fetched_at = now
        ts = self._eod_timestamp()
        for t in self.get_tickers():
            if t in self._eod_closes:
                self._write(t, self._eod_closes[t], ts)

    def _eod_timestamp(self) -> datetime:
        d = self._eod_date or self._today()
        # Bars are named for the day they end (8 PM ET ~= 01:00 UTC next day); use 21:00 UTC.
        return datetime(d.year, d.month, d.day, 21, 0, tzinfo=timezone.utc)

    def _apply_snapshots(self, snaps: list[Any]) -> None:
        for snap in snaps:
            picked = snapshot_price(snap)
            if snap.ticker and picked:
                self._write(snap.ticker, *picked)

    def _write(self, ticker: str, price: float, ts: datetime) -> None:
        # Guard against a poll that was in flight when the ticker was removed.
        if ticker in self._tickers:
            self._cache.update(ticker, price, timestamp=ts, source=self.name)

    def _on_success(self) -> None:
        self._last_success = _now()
        self._last_error = None
        floor = EOD_POLL_INTERVAL if self._mode is MassiveMode.EOD else self._base_interval
        self._interval = max(floor, self._interval / 2)  # recover gradually after backoff

    def _on_error(self, exc: BaseException) -> None:
        kind = classify_error(exc)
        self._last_error = f"{kind.value}: {str(exc)[:200]}"
        if kind is ErrorKind.AUTH:
            logger.error("Massive rejected the API key; polling stopped. Body: %s", exc)
            self._mode = MassiveMode.DISABLED
        elif kind is ErrorKind.RATE_LIMITED:
            self._interval = min(self._interval * 2, MAX_BACKOFF_INTERVAL)
            logger.warning("Massive rate limit hit; poll interval now %.0fs", self._interval)
        else:
            logger.exception("Massive poll failed; keeping last prices", exc_info=exc)
