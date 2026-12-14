# Unified Market Data Interface

This is the single Python API that FinAlly's backend uses to get stock prices. The rest of the app (SSE streaming, portfolio valuation, trade execution, the LLM context builder) depends only on what this document defines. Nothing outside `app/market/` knows whether prices come from the Massive API or from the simulator.

- Massive API details: [`massive_api.md`](massive_api.md)
- Simulator design: [`marketsimulator.md`](marketsimulator.md)
- Project context: [`PLAN.md`](PLAN.md) §6

---

## 1. Design overview

```
                  create_market_data_source(cache)
                    │  reads MASSIVE_API_KEY
          ┌─────────┴──────────┐
          ▼                    ▼
 MassiveDataSource      SimulatorDataSource         ← producers (one active)
 (REST poller)          (GBM, ~500 ms ticks)
          │                    │
          └───────► PriceCache ◄┘                    ← single source of truth
                       │
      ┌────────────────┼──────────────────┐
      ▼                ▼                  ▼
 SSE /api/stream   portfolio & trades   LLM context       ← consumers
```

The design has three rules:

1. **Strategy pattern.** Both data sources implement the abstract base class `MarketDataSource`. The factory picks one at startup.
2. **Push into a cache, read from the cache.** Data sources never return prices to callers directly. They write `PriceUpdate`s into a shared `PriceCache`. Consumers only read the cache. This keeps the producer cadence (500 ms for the simulator, 15 s or more for Massive) separate from the consumer cadence (SSE pushes every 500 ms).
3. **The source owns its background task.** `start()` launches an asyncio task and `stop()` cancels it. Callers never drive ticks themselves.

---

## 2. Module layout

```
backend/app/market/
├── __init__.py        # public exports (see §7)
├── models.py          # PriceUpdate, Direction
├── cache.py           # PriceCache
├── interface.py       # MarketDataSource (ABC)
├── factory.py         # create_market_data_source()
├── massive_client.py  # MassiveDataSource
├── simulator.py       # GBMSimulator + SimulatorDataSource   (see marketsimulator.md)
├── seed_prices.py     # seed prices, per-ticker drift/vol, correlation groups
└── stream.py          # SSE router factory (consumer; reads PriceCache)
```

---

## 3. Data models (`models.py`)

```python
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum


class Direction(StrEnum):
    """Direction of the latest price move, compared with the previous price."""

    UP = "up"
    DOWN = "down"
    FLAT = "flat"


@dataclass(frozen=True, slots=True)
class PriceUpdate:
    """One immutable price observation for one ticker.

    Attributes:
        ticker: Uppercase symbol, e.g. "AAPL".
        price: Latest price in USD, rounded to 2 decimals.
        previous_price: Price before this update (equal to price for the first update).
        timestamp: When the price was observed (timezone-aware UTC).
        source: "simulator" or "massive"; for diagnostics only. Consumers must not branch on it.
    """

    ticker: str
    price: float
    previous_price: float
    timestamp: datetime
    source: str = field(default="simulator", compare=False)

    @property
    def change(self) -> float:
        """Absolute change from the previous price."""
        return round(self.price - self.previous_price, 4)

    @property
    def change_percent(self) -> float:
        """Percent change from the previous price (0.0 when previous_price is 0)."""
        if self.previous_price == 0:
            return 0.0
        return round((self.price - self.previous_price) / self.previous_price * 100, 4)

    @property
    def direction(self) -> Direction:
        """UP, DOWN or FLAT, compared with the previous price."""
        if self.price > self.previous_price:
            return Direction.UP
        if self.price < self.previous_price:
            return Direction.DOWN
        return Direction.FLAT

    def to_dict(self) -> dict:
        """JSON-ready dict, used as the SSE event payload."""
        return {
            "ticker": self.ticker,
            "price": self.price,
            "previous_price": self.previous_price,
            "change": self.change,
            "change_percent": self.change_percent,
            "direction": self.direction.value,
            "timestamp": self.timestamp.isoformat(),
        }
```

`previous_price` means *the previous observation*, not the previous day's close. This is the value the frontend's green or red flash compares against. Daily change percentages for the watchlist come from the frontend's first price seen in the session. A later ticket can add `day_open` if it is needed.

---

## 4. Price cache (`cache.py`)

A thread-safe in-memory store. It uses a `threading.Lock` because the Massive client runs in a worker thread through `asyncio.to_thread`.

```python
class PriceCache:
    """Latest PriceUpdate per ticker plus a monotonically increasing version counter."""

    def update(self, ticker: str, price: float, timestamp: datetime | None = None,
               source: str = "simulator") -> PriceUpdate:
        """Record a new price. previous_price is taken from the existing entry
        (or equals price on first sight). Rounds price to 2 dp, bumps version, returns the update."""

    def get(self, ticker: str) -> PriceUpdate | None: ...
    def get_price(self, ticker: str) -> float | None: ...
    def get_all(self) -> dict[str, PriceUpdate]:
        """Shallow copy; safe to iterate while producers keep writing."""
    def remove(self, ticker: str) -> None: ...

    @property
    def version(self) -> int:
        """Incremented on every update(); SSE loops compare it to skip idle pushes."""
```

Rules:

- Tickers are normalised with `ticker.strip().upper()` on every method.
- `update()` with the same price still bumps the version and produces a `FLAT` update. This is how a stale but alive feed is reported.
- The cache never evicts on its own. `remove()` is called by the data source when a ticker leaves the watchlist.

---

## 5. Abstract interface (`interface.py`)

```python
from abc import ABC, abstractmethod


class MarketDataSource(ABC):
    """Produces prices for a dynamic set of tickers and writes them into a PriceCache.

    Lifecycle: construct (via the factory), then await start(tickers), then
    add_ticker/remove_ticker any number of times, then await stop().
    """

    def __init__(self, cache: PriceCache) -> None:
        self._cache = cache

    @property
    @abstractmethod
    def name(self) -> str:
        """Short identifier: "simulator" or "massive". For logging and /api/health only."""

    @abstractmethod
    async def start(self, tickers: list[str]) -> None:
        """Begin producing prices for `tickers` in a background asyncio task.

        Must seed the cache with an initial price for every ticker it can resolve
        before returning, so consumers never see an empty cache after startup.
        Calling start() twice raises RuntimeError.
        """

    @abstractmethod
    async def stop(self) -> None:
        """Cancel the background task and release resources. Idempotent."""

    @abstractmethod
    async def add_ticker(self, ticker: str) -> None:
        """Start tracking a ticker. No-op if it is already tracked.

        Implementations should put a price in the cache promptly (the simulator
        does this immediately; Massive does it on the next poll, or immediately via
        a one-off fetch).
        """

    @abstractmethod
    async def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker and remove it from the cache. No-op if unknown."""

    @abstractmethod
    def get_tickers(self) -> list[str]:
        """Currently tracked tickers, uppercase and sorted."""
```

### Behavioural contract (both implementations must pass the same test suite)

| # | Contract |
|---|---|
| C1 | After `await start(["AAPL","MSFT"])` returns, `cache.get("AAPL")` is not `None`. (Massive: true if the API resolved the ticker.) |
| C2 | All tickers are stored uppercase, and `add_ticker("aapl")` tracks `"AAPL"`. |
| C3 | `add_ticker` on a tracked ticker and `remove_ticker` on an unknown ticker are silent no-ops. |
| C4 | After `remove_ticker("AAPL")`, `"AAPL"` is gone from both `get_tickers()` and the cache. |
| C5 | The background task never dies from a single failed tick or poll. It logs the error and continues. |
| C6 | `stop()` is idempotent and returns within 1 s, without waiting for the next poll. |
| C7 | Prices are positive floats with 2 decimals, and timestamps are UTC-aware. |
| C8 | Methods are safe to call from FastAPI request handlers while the background task runs. |

These live in `backend/tests/market/test_interface_contract.py` as one parametrised suite. The Massive variant runs against a mocked `RESTClient`.

---

## 6. Source selection (`factory.py`)

```python
import os
from collections.abc import Mapping

from app.market.cache import PriceCache
from app.market.interface import MarketDataSource


def create_market_data_source(
    cache: PriceCache,
    *,
    env: Mapping[str, str] | None = None,
) -> MarketDataSource:
    """Pick the market data source from the environment.

    - MASSIVE_API_KEY set and non-blank  -> MassiveDataSource
    - otherwise                          -> SimulatorDataSource

    Args:
        cache: Shared cache the source writes to.
        env: Environment mapping, injectable for tests (defaults to os.environ).
    """
    env = os.environ if env is None else env
    api_key = env.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        interval = float(env.get("MASSIVE_POLL_INTERVAL", "15"))
        return MassiveDataSource(cache, api_key=api_key, poll_interval=interval)
    return SimulatorDataSource(cache)
```

Selection rules:

| `MASSIVE_API_KEY` | Source | Notes |
|---|---|---|
| unset, `""` or whitespace only | `SimulatorDataSource` | Default. Needs no network. |
| any other value | `MassiveDataSource` | The key is not checked here. A bad key shows up as logged 401s at runtime (see §8). |

Optional settings:

| Variable | Default | Used by |
|---|---|---|
| `MASSIVE_POLL_INTERVAL` | `15` (seconds) | Massive. Keep it ≥ 15 on the free tier. |
| `SIMULATOR_TICK_INTERVAL` | `0.5` (seconds) | Simulator |
| `SIMULATOR_SEED` | unset (random) | Simulator. Set it for reproducible tests. |

The factory decides **once at startup**. The app does not switch sources at runtime. The one exception is that `MassiveDataSource` can switch *internally* from snapshot mode to EOD mode (see §8), and that change is invisible to the interface.

---

## 7. Public API (`app/market/__init__.py`)

```python
from app.market.cache import PriceCache
from app.market.factory import create_market_data_source
from app.market.interface import MarketDataSource
from app.market.models import Direction, PriceUpdate
from app.market.stream import create_stream_router

__all__ = [
    "Direction",
    "MarketDataSource",
    "PriceCache",
    "PriceUpdate",
    "create_market_data_source",
    "create_stream_router",
]
```

Code outside `app/market/` imports **only** these names. It must never import `MassiveDataSource` or `SimulatorDataSource` directly.

---

## 8. Massive implementation summary (`massive_client.py`)

The full API details are in `massive_api.md` §9. In outline:

```python
class MassiveDataSource(MarketDataSource):
    name = "massive"

    def __init__(self, cache: PriceCache, *, api_key: str, poll_interval: float = 15.0,
                 client: RESTClient | None = None) -> None: ...
```

- `start()` makes one blocking snapshot call to seed the cache and choose the mode:
  - **snapshot mode** (paid plans): every `poll_interval` seconds it calls `get_snapshot_all("stocks", tickers=self.get_tickers())`, run through `asyncio.to_thread`. Each price is `last_trade.price`, falling back to `min.close`, then `day.close`, then `prev_day.close`.
  - **EOD mode** (free plan; the snapshot call raised `BadResponse` containing `NOT_AUTHORIZED`): it calls `get_grouped_daily_aggs` for the latest trading day, looking back over weekends and holidays, at most once every 60 s.
- `add_ticker()` adds the symbol to the tracked set. In snapshot mode it also does a one-off fetch so the UI does not wait for the next poll. In EOD mode the symbol is filled from the last grouped response held in memory.
- Errors: a 401 is logged once and stops polling, so the cache keeps its last values. On a 429 the interval doubles, up to 60 s. Any other exception is logged and the loop continues (C5).
- Tickers that the API does not return are left out of the cache. The watchlist API shows them with `price: null`.

---

## 9. Usage examples

### 9.1 FastAPI lifespan wiring

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.market import PriceCache, create_market_data_source, create_stream_router
from app.repositories import watchlist as watchlist_repo


@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)
    # No request is in progress, so the lifespan opens its own session.
    # The entrypoint already ran `alembic upgrade head`, so tables and seed rows exist.
    async with app.state.session_factory() as session:
        tickers = await watchlist_repo.all_tickers(session=session)   # from PostgreSQL
    await source.start(tickers)
    app.state.price_cache = cache
    app.state.market_source = source
    try:
        yield
    finally:
        await source.stop()


app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(lambda: app.state.price_cache))
```

### 9.2 Reading prices (trade execution)

```python
def execute_buy(cache: PriceCache, ticker: str, quantity: float) -> float:
    price = cache.get_price(ticker)
    if price is None:
        raise TradeError(f"No price available for {ticker}")
    ...  # validate cash, write position and trade at `price`
```

### 9.3 Watchlist changes

```python
@router.post("/api/watchlist")
async def add_to_watchlist(
    body: AddTicker,
    request: Request,
    session: AsyncSession = Depends(get_session),   # request-scoped: commit after the route
):
    await watchlist_repo.add(session=session, ticker=body.ticker)
    await request.app.state.market_source.add_ticker(body.ticker)


@router.delete("/api/watchlist/{ticker}")
async def remove_from_watchlist(
    ticker: str,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    await watchlist_repo.remove(session=session, ticker=ticker)
    if not await positions_repo.holds(session=session, ticker=ticker):   # keep pricing held positions
        await request.app.state.market_source.remove_ticker(ticker)
```

The source tracks the **union of watchlist tickers and held positions**, so the portfolio can always be valued.

### 9.4 SSE consumer (sketch of `stream.py`)

```python
async def _events(cache: PriceCache) -> AsyncGenerator[str, None]:
    last_version = -1
    while True:
        if cache.version != last_version:
            last_version = cache.version
            payload = {t: u.to_dict() for t, u in cache.get_all().items()}
            yield f"data: {json.dumps(payload)}\n\n"
        await asyncio.sleep(0.5)
```

### 9.5 Tests: forcing a source

```python
source = create_market_data_source(PriceCache(), env={})                         # simulator
source = create_market_data_source(PriceCache(), env={"MASSIVE_API_KEY": "x"})   # massive
```

---

## 10. Non-goals

- Historical bars or charts: the frontend builds sparklines from the SSE stream (PLAN §2).
- WebSocket streaming from Massive: PLAN §6 chooses REST polling.
- Switching data source at runtime without a restart.
