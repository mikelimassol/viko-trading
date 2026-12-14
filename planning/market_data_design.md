# Market Data Backend: Detailed Design

This document is the implementation blueprint for FinAlly's market data subsystem: the unified API, the GBM simulator and the Massive (formerly Polygon.io) REST client. It turns the three planning docs into code that can be copied in directly:

| Doc | What it contributes |
|---|---|
| [`PLAN.md`](PLAN.md) §3, §6, §8, §12 | Requirements: SSE at ~500 ms, simulator by default, Massive when `MASSIVE_API_KEY` is set, one price cache |
| [`marketinterface.md`](marketinterface.md) | The `MarketDataSource` ABC, the `PriceCache`, the contract C1–C8, the factory |
| [`marketsimulator.md`](marketsimulator.md) | GBM maths, Cholesky correlation, shock events, seed parameters |
| [`massive_api.md`](massive_api.md) | Endpoints, plans, rate limits, the Python client's real behaviour |

**Status of the code below.** Every module and test in §4–§12 was built as a working package and run before this document was written: **37 tests pass** (contract suite on both sources, GBM statistics, correlation, Massive mode switching, backoff, SSE framing), and the FastAPI app in §9 was started with uvicorn and streamed prices over SSE. The code blocks here are those files, copied in unchanged.

---

## 1. Architecture

```
                      create_market_data_source(cache)          ← factory.py, reads env once
                        │ MASSIVE_API_KEY?
              ┌─────────┴──────────────┐
              ▼                        ▼
   SimulatorDataSource          MassiveDataSource               ← producers (exactly one runs)
   GBMSimulator, 2 Hz           REST poller: snapshot | eod | disabled
   asyncio task                 asyncio task + to_thread for the sync client
              │                        │
              └──────► PriceCache ◄────┘                         ← single source of truth
                       (lock, version counter)
                            │
      ┌───────────────┬─────┴────────┬──────────────────┐
      ▼               ▼              ▼                  ▼
 SSE /api/stream   trade execution  GET /api/watchlist  LLM context      ← consumers (read only)
 /prices (2 Hz)    get_price()      get()               get_all()
```

Three rules (from `marketinterface.md` §1), kept unchanged:

1. **Strategy pattern.** Both sources subclass `MarketDataSource`; nothing outside `app/market/` imports a concrete source.
2. **Producers write to the cache, consumers read from it.** Producer cadence (0.5 s simulator, ≥15 s Massive) is fully separate from consumer cadence (SSE every 0.5 s).
3. **The source owns its background task.** `start()` creates it, `stop()` cancels it.

### 1.1 Decisions this document adds or settles

The planning docs left a few points open or slightly inconsistent. This design settles them as follows:

| # | Topic | Decision | Why |
|---|---|---|---|
| D1 | `name` on the ABC | A plain class attribute (`name = "simulator"`) rather than an abstract property | Subclasses already set it as a class attribute in the planning sketches; an abstract property adds nothing. |
| D2 | Ticker validation | `normalize_ticker()` in `models.py`: strip, uppercase, regex `^[A-Z][A-Z0-9.\-]{0,9}$`, raise `ValueError` | One rule used by the API layer (→ 422) and both sources. Stops junk like `"AAPL,MSFT"` reaching the Massive `tickers=` param. |
| D3 | Which tickers are tracked | The **union of watchlist and open positions**, applied with a new `MarketDataSource.sync_tickers(desired)` helper | Removes the add/remove bookkeeping bugs in `marketinterface.md` §9.3 (e.g. selling the last share of an un-watched ticker left it tracked forever). |
| D4 | Health info | New non-abstract `status() -> dict` on the ABC; Massive adds `mode`, `poll_interval`, `last_success`, `last_error` | The free-plan EOD fallback and a bad key are otherwise invisible to the user. |
| D5 | 429 detection | `urllib3.exceptions.MaxRetryError` containing `429`, **not** `BadResponse` | The client puts 429 in urllib3's `status_forcelist`, so after its retries a 429 is raised by urllib3, never as `BadResponse` (checked in `massive/rest/base.py`). |
| D6 | 401 vs 403 | Classified from the response body text: `NOT_AUTHORIZED` → plan not entitled (switch to EOD); `API Key` → bad key (disable) | `BadResponse` carries only the body; there is no status code on it. |
| D7 | In-flight poll vs `remove_ticker` | Results are written only for tickers **still tracked at write time** | Otherwise a poll that started before a removal puts the removed ticker back into the cache. |
| D8 | EOD refetch | Grouped daily refetched at most every 30 min; the in-memory closes are re-written every 60 s | The grouped response is the whole market (~11k rows); refetching it every minute is wasteful and adds to the 5 req/min free-tier budget. |
| D9 | SSE payload | One `event: prices` frame holding **every** ticker, keyed by symbol, sent only when `cache.version` changes; `: keep-alive` comment every 15 s; `retry: 3000` | 10–50 tickers is ~2–8 KB per frame. A full snapshot means a reconnecting client is never out of date. |
| D10 | Simulator falling behind | If the loop is late (laptop sleep), resync `next_tick` instead of bursting catch-up ticks | Prevents hundreds of instant ticks after a resume. |
| D11 | Factory env parsing | Bad numbers are logged and replaced with defaults; `MASSIVE_POLL_INTERVAL` floor 1 s, `SIMULATOR_TICK_INTERVAL` floor 0.05 s | A typo in `.env` must not stop the container from starting. |

---

## 2. Module layout and dependencies

```
backend/
├── pyproject.toml
├── app/
│   ├── main.py                 # FastAPI app + lifespan (§9)
│   └── market/
│       ├── __init__.py         # public API (§4.7) – the ONLY import surface for other code
│       ├── models.py           # PriceUpdate, Direction, normalize_ticker      (§4.1)
│       ├── cache.py            # PriceCache                                    (§4.2)
│       ├── interface.py        # MarketDataSource ABC                          (§4.3)
│       ├── factory.py          # create_market_data_source()                   (§4.4)
│       ├── seed_prices.py      # TickerParams, seed table, correlation rules   (§5.2)
│       ├── simulator.py        # GBMSimulator + SimulatorDataSource            (§5)
│       ├── massive_client.py   # MassiveDataSource                             (§6)
│       └── stream.py           # SSE router                                    (§7)
├── market_data_demo.py         # terminal demo (§11)
└── tests/market/
    ├── fakes.py                # FakeRESTClient                                (§10.1)
    ├── test_interface_contract.py   # C1–C8 on BOTH sources                    (§10.2)
    ├── test_simulator.py                                                       (§10.3)
    ├── test_massive.py                                                         (§10.4)
    └── test_stream_factory.py                                                  (§10.5)
```

`pyproject.toml` (market-data relevant parts):

```toml
[project]
name = "finally-backend"
requires-python = ">=3.12"
dependencies = [
    "fastapi>=0.115",
    "uvicorn[standard]>=0.30",
    "numpy>=2.0",
    "massive>=2.14",        # official Massive client (sync, urllib3-based)
]

[dependency-groups]
dev = ["pytest>=8", "pytest-asyncio>=0.24", "httpx>=0.27", "rich>=13"]

[tool.pytest.ini_options]
asyncio_mode = "auto"
asyncio_default_fixture_loop_scope = "function"

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["app"]
```

```bash
cd backend
uv add fastapi "uvicorn[standard]" numpy massive
uv add --dev pytest pytest-asyncio httpx rich
```

Python 3.12 is required (`StrEnum`, `slots=True` dataclasses), matching the Docker base image in PLAN §11.

---

## 3. Configuration

| Variable | Default | Effect |
|---|---|---|
| `MASSIVE_API_KEY` | unset | Set and non-blank → Massive. Unset, empty or whitespace → simulator. |
| `MASSIVE_POLL_INTERVAL` | `15` | Seconds between snapshot polls (floor 1). Keep ≥15 on the free tier; 1–2 on Advanced. In EOD mode the effective interval is `max(this, 60)`. |
| `SIMULATOR_TICK_INTERVAL` | `0.5` | Seconds per simulator tick (floor 0.05). |
| `SIMULATOR_SEED` | unset | Integer → reproducible price paths (E2E tests). |

The source is chosen **once at startup**. Changing it needs a restart.

---

## 4. Unified API

### 4.1 `models.py`: `PriceUpdate`, `Direction`, `normalize_ticker`

```python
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
```

Notes:

- `previous_price` is the **previous observation**, not yesterday's close (as `marketinterface.md` §3 says). The frontend's daily change % is measured from the first price it sees in the session.
- `source` is excluded from equality (`compare=False`) and from `to_dict()`. Consumers must not branch on it.

Example:

```python
>>> from datetime import datetime, timezone
>>> u = PriceUpdate("AAPL", 191.31, 190.07, datetime.now(timezone.utc))
>>> u.change, u.change_percent, u.direction
(1.24, 0.6524, <Direction.UP: 'up'>)
>>> normalize_ticker(" brk.b ")
'BRK.B'
>>> normalize_ticker("AAPL,MSFT")
ValueError: Invalid ticker symbol: 'AAPL,MSFT'
```

### 4.2 `cache.py`: `PriceCache`

```python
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
```

Design points:

- **`threading.Lock`, not `asyncio.Lock`.** Every method is synchronous and fast, so it can be called from request handlers, from the event loop and from threads (`market_data_demo.py`, future sync code) without `await`.
- **`version`** goes up on every `update()` and on every `remove()` that actually removed something. The SSE loop compares it to its last-sent version, so a removed ticker disappears from the next frame.
- **Same price still bumps the version** and produces a `FLAT` update: this is how "feed alive, price unchanged" is reported (Massive polls, EOD mode).
- **Non-positive prices are rejected** at the cache boundary (contract C7) so a bad Massive row can never reach a trade.

Example:

```python
cache = PriceCache()
cache.update("aapl", 190.004)          # PriceUpdate(ticker='AAPL', price=190.0, previous_price=190.0, ...)
cache.update("AAPL", 190.5).direction  # Direction.UP
cache.get_price("AAPL")                # 190.5
"AAPL" in cache, len(cache)            # (True, 1)
cache.version                          # 2
```

### 4.3 `interface.py`: `MarketDataSource`

```python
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
```

The behavioural contract from `marketinterface.md` §5 is unchanged; §10.2 is the test suite that enforces it on both implementations:

| # | Contract |
|---|---|
| C1 | After `await start(["AAPL","MSFT"])` returns, both are in the cache (Massive: if the API returned them). `start()` twice raises `RuntimeError`. |
| C2 | Tickers are stored uppercase; `add_ticker("aapl")` tracks `"AAPL"`. |
| C3 | `add_ticker` on a tracked ticker and `remove_ticker` on an unknown one are silent no-ops. |
| C4 | After `remove_ticker`, the ticker is gone from `get_tickers()` **and** the cache, and stays gone. |
| C5 | A failed tick/poll is logged; the background task keeps running. |
| C6 | `stop()` is idempotent and returns in < 1 s. |
| C7 | Prices are positive, 2 dp; timestamps are UTC-aware. |
| C8 | Methods are safe to call from request handlers while the task runs. |

`sync_tickers()` (D3) is how the app keeps the tracked set equal to *watchlist ∪ positions*:

```python
await source.sync_tickers({"AAPL", "MSFT", "TSLA"})   # adds what is missing, removes the rest
```

### 4.4 `factory.py`: `create_market_data_source`

```python
"""Choose the market data source from the environment."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping

from app.market.cache import PriceCache
from app.market.interface import MarketDataSource
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource

logger = logging.getLogger(__name__)


def _float(env: Mapping[str, str], key: str, default: float, minimum: float) -> float:
    raw = env.get(key, "").strip()
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        logger.warning("Ignoring %s=%r (not a number); using %s", key, raw, default)
        return default
    if value < minimum:
        logger.warning("%s=%s is below the minimum %s; clamping", key, value, minimum)
        return minimum
    return value


def create_market_data_source(
    cache: PriceCache,
    *,
    env: Mapping[str, str] | None = None,
) -> MarketDataSource:
    """MASSIVE_API_KEY set and non-blank -> MassiveDataSource, else SimulatorDataSource."""
    env = os.environ if env is None else env
    api_key = env.get("MASSIVE_API_KEY", "").strip()
    if api_key:
        interval = _float(env, "MASSIVE_POLL_INTERVAL", 15.0, minimum=1.0)
        logger.info("Market data: Massive REST API (poll every %.0fs)", interval)
        return MassiveDataSource(cache, api_key=api_key, poll_interval=interval)

    tick = _float(env, "SIMULATOR_TICK_INTERVAL", 0.5, minimum=0.05)
    seed_raw = env.get("SIMULATOR_SEED", "").strip()
    seed = int(seed_raw) if seed_raw.lstrip("-").isdigit() else None
    logger.info("Market data: built-in simulator (tick %.2fs, seed=%s)", tick, seed)
    return SimulatorDataSource(cache, tick_interval=tick, seed=seed)
```

```python
create_market_data_source(cache, env={})                                   # SimulatorDataSource
create_market_data_source(cache, env={"MASSIVE_API_KEY": "  "})            # SimulatorDataSource
create_market_data_source(cache, env={"MASSIVE_API_KEY": "abc",
                                      "MASSIVE_POLL_INTERVAL": "5"})       # MassiveDataSource, 5 s
create_market_data_source(cache, env={"SIMULATOR_SEED": "42"})             # deterministic simulator
```

The key is not checked here (no network at construction time). A bad key shows up at `start()` as `status()["mode"] == "disabled"`.

### 4.5 Shared data flow per tick

```
producer tick/poll ─► cache.update(t, price, ts, source)  ─► version += 1
                                                               │
SSE loop (every 0.5 s): version changed? ──yes──► frame with get_all() ─► browser
                                         └─no──► every 15 s ": keep-alive"
```

### 4.6 Threading model

| Code | Runs on | Touches |
|---|---|---|
| `SimulatorDataSource._run`, `add/remove_ticker` | event loop | `GBMSimulator` arrays (no lock needed: `step()` never awaits), cache |
| `MassiveDataSource` HTTP calls | worker thread via `asyncio.to_thread` | **nothing shared** – they only return data |
| `MassiveDataSource._apply_snapshots` / `_write` | event loop (after the `await`) | cache, `_tickers` |
| FastAPI handlers | event loop | cache reads, source `add/remove/sync` |

All writes happen on the event loop, so cancelling the Massive task during an in-flight request (C6) just drops the result: the worker thread finishes its HTTP call and its return value is discarded.

### 4.7 `__init__.py`: the public surface

```python
from app.market.cache import PriceCache
from app.market.factory import create_market_data_source
from app.market.interface import MarketDataSource
from app.market.models import Direction, PriceUpdate, normalize_ticker
from app.market.seed_prices import DEFAULT_TICKERS
from app.market.stream import create_stream_router

__all__ = [
    "DEFAULT_TICKERS",
    "Direction",
    "MarketDataSource",
    "PriceCache",
    "PriceUpdate",
    "create_market_data_source",
    "create_stream_router",
    "normalize_ticker",
]
```

Everything outside `app/market/` imports only these names.

---

## 5. Simulator

### 5.1 Maths (summary of `marketsimulator.md` §1)

Exact log-normal GBM step, vectorised across tickers:

$$S_{t+\Delta t} = S_t \exp\Big(\big(\mu - \tfrac12\sigma^2\big)\Delta t + \sigma\sqrt{\Delta t}\,Z\Big),\qquad Z = L\varepsilon,\ \varepsilon\sim N(0,I),\ C = LL^\top$$

- `Δt = tick_interval × time_scale / 5,896,800` (trading seconds per year). Default `time_scale = 10`, so a 0.5 s tick on a $190, σ = 0.25 stock moves about 4–5¢: visible flashes, believable drift.
- Correlation `C`: 1 on the diagonal, 0.6 within `tech`, 0.5 within `finance` (or any other shared group), 0.3 otherwise. If Cholesky fails, `0.9·C + 0.1·I` is used and a warning logged.
- Shock events: per ticker per tick, probability 0.001, size uniform 2–5 %, random sign. With 10 tickers at 2 Hz that is about one every 50 s.
- Floor at $0.01; full precision kept internally, rounded only when written to the cache.

### 5.2 `seed_prices.py`

```python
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
```

```python
>>> params_for("AAPL")
TickerParams(seed_price=190.0, drift=0.08, volatility=0.25, group='tech')
>>> params_for("PYPL")                  # unknown → stable crc32-derived price, no group
TickerParams(seed_price=134.24, drift=0.07, volatility=0.3, group=None)
```

`crc32` (not `hash()`, which is salted per process) keeps `PYPL` at the same seed price across restarts; `test_unknown_ticker_seed_stable_across_processes` checks this in a separate interpreter.

### 5.3 `simulator.py`

```python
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
```

How the pieces fit:

- **`GBMSimulator`** is pure and synchronous: unit tests drive `step()` directly, with a seed, with no event loop.
- **`SimulatorDataSource.start()`** calls `add_ticker` for each symbol, which writes a seed price to the cache before the task starts (C1).
- **`_run()`** schedules against an absolute `next_tick` so the cadence stays at 2 Hz even if a tick takes a few ms; if it falls more than one tick behind it resyncs (D10).
- **`add_ticker`** writes the seed price to the cache at once, so a ticker added from the UI or the LLM has a price in the very next SSE frame.

Example (no FastAPI needed):

```python
import asyncio
from app.market import PriceCache
from app.market.simulator import SimulatorDataSource

async def main():
    cache = PriceCache()
    sim = SimulatorDataSource(cache, seed=42)
    await sim.start(["AAPL", "NVDA"])
    for _ in range(4):
        await asyncio.sleep(0.5)
        print({t: (u.price, u.direction.value) for t, u in cache.get_all().items()})
    await sim.stop()

asyncio.run(main())
```

---

## 6. Massive API client

### 6.1 Modes

```
                 start(): one snapshot call
                          │
         ┌────────────────┼──────────────────────────┐
     200 OK          BadResponse NOT_AUTHORIZED   BadResponse "Unknown API Key"
         │           (free plan, 403)              (401)
         ▼                ▼                              ▼
     SNAPSHOT  ───────►  EOD                         DISABLED
  every poll_interval   grouped daily, latest       no polling; cache keeps
  get_snapshot_all      trading day; check every     whatever it had; status()
  (1 request)           60 s, refetch ≤ every 30 min  shows last_error
```

A `NOT_AUTHORIZED` at any later poll also switches SNAPSHOT → EOD (for example a plan downgrade). Nothing switches back without a restart.

| Mode | Requests | Price | Timestamp |
|---|---|---|---|
| SNAPSHOT | 1 per poll for all tickers | `lastTrade.p` → `min.c` → `day.c` → `prevDay.c` | trade SIP time → minute bar time → `updated` → now |
| EOD | 1 per 30 min (+ look-back over weekends/holidays) | `close` from grouped daily | 21:00 UTC on the bar's date |

### 6.2 Error handling

| Raised by client | Classified as | Action |
|---|---|---|
| `BadResponse` containing `NOT_AUTHORIZED` | `NOT_ENTITLED` | Switch to EOD mode and fetch EOD at once |
| `BadResponse` containing `Unknown API Key` / `API Key` | `AUTH` | Log once, set `DISABLED`, loop exits |
| `MaxRetryError` with `429` (after urllib3's own 2 retries) | `RATE_LIMITED` | Double interval, cap 60 s; halve back towards base after each success |
| anything else (timeouts, 5xx after retries, `ConnectionError`, parse errors) | `OTHER` | Log with traceback; keep last prices; retry next cycle |

Tickers the API does not return (unknown or delisted) are simply absent from the cache. `GET /api/watchlist` shows them with `"price": null`, and a trade on them is rejected with "No price available".

### 6.3 `massive_client.py`

```python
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


def _now() -> datetime:
    return datetime.now(timezone.utc)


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
```

Implementation notes:

- **Client construction.** `connect_timeout=5`, `read_timeout=10`, `retries=2`. The worst case for one blocked startup call is about 30 s; it happens once and the app still starts if it fails (the error is caught in `_poll_once`).
- **Startup call budget on the free plan:** 1 snapshot (fails with 403) + up to 4 grouped calls over a long weekend = 5, inside the 5/min limit. After that it is at most a couple of calls per 30 min.
- **The `tickers` list is copied** (`self.get_tickers()` returns a new sorted list) before going to the thread, so adds/removes during the request are safe.
- **`today` is injectable** so EOD look-back is testable without freezing the clock.
- **The key never appears in URLs or logs**: the client sends it as `Authorization: Bearer`, and `status()` does not include it.

Standalone example against the real API (needs a key):

```python
import asyncio, os
from app.market import PriceCache
from app.market.massive_client import MassiveDataSource

async def main():
    cache = PriceCache()
    src = MassiveDataSource(cache, api_key=os.environ["MASSIVE_API_KEY"], poll_interval=15)
    await src.start(["AAPL", "MSFT", "NVDA"])
    print(src.status())                    # {'source': 'massive', 'mode': 'snapshot' | 'eod', ...}
    for t, u in cache.get_all().items():
        print(t, u.price, u.timestamp.isoformat())
    await src.stop()

asyncio.run(main())
```

---

## 7. SSE streaming (`stream.py`)

```python
"""SSE endpoint that pushes the PriceCache to browsers."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncGenerator, Callable

from fastapi import APIRouter, Request
from fastapi.responses import StreamingResponse

from app.market.cache import PriceCache

PUSH_INTERVAL = 0.5
HEARTBEAT_INTERVAL = 15.0
RETRY_MS = 3000


def format_sse(data: dict, event: str = "prices", event_id: int | None = None) -> str:
    lines = [f"event: {event}"]
    if event_id is not None:
        lines.append(f"id: {event_id}")
    lines.append(f"data: {json.dumps(data, separators=(',', ':'))}")
    return "\n".join(lines) + "\n\n"


async def price_events(
    cache: PriceCache,
    is_disconnected: Callable[[], object],
    *,
    push_interval: float = PUSH_INTERVAL,
    heartbeat_interval: float = HEARTBEAT_INTERVAL,
) -> AsyncGenerator[str, None]:
    """Yield SSE frames: a full snapshot whenever the cache version changes,
    and a comment heartbeat when nothing has changed for a while."""
    yield f"retry: {RETRY_MS}\n\n"
    last_version = -1
    idle = 0.0
    while True:
        if await is_disconnected():  # type: ignore[misc]
            return
        version = cache.version
        if version != last_version:
            last_version = version
            idle = 0.0
            payload = {t: u.to_dict() for t, u in sorted(cache.get_all().items())}
            yield format_sse(payload, event_id=version)
        elif idle >= heartbeat_interval:
            idle = 0.0
            yield ": keep-alive\n\n"
        await asyncio.sleep(push_interval)
        idle += push_interval


def create_stream_router(get_cache: Callable[[], PriceCache]) -> APIRouter:
    router = APIRouter()

    @router.get("/api/stream/prices")
    async def stream_prices(request: Request) -> StreamingResponse:
        return StreamingResponse(
            price_events(get_cache(), request.is_disconnected),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",  # disable proxy buffering (nginx, App Runner)
            },
        )

    return router
```

### 7.1 Wire format

```
retry: 3000

event: prices
id: 21
data: {"AAPL":{"ticker":"AAPL","price":189.98,"previous_price":190.0,"change":-0.02,"change_percent":-0.0105,"direction":"down","timestamp":"2026-12-14T11:13:16.375618+00:00"},"AMZN":{...},...}

event: prices
id: 32
data: {...}

: keep-alive
```

(Captured from the running app; payload trimmed.)

- One frame per change in `cache.version`, at most every 0.5 s. With the simulator that is every 0.5 s; with Massive it is once per poll plus keep-alives.
- The `id` is the cache version. It is informational only: every frame is a full snapshot, so `Last-Event-ID` resumption is not needed.
- `X-Accel-Buffering: no` stops reverse proxies (App Runner, nginx) from buffering the stream.
- The generator checks `request.is_disconnected()` every loop, so closed tabs release their generator within 0.5 s.

### 7.2 Frontend contract (for the Frontend Engineer)

```ts
// types/market.ts
export type Direction = "up" | "down" | "flat";

export interface PriceUpdate {
  ticker: string;
  price: number;
  previous_price: number;
  change: number;
  change_percent: number;
  direction: Direction;
  timestamp: string; // ISO 8601, UTC
}

export type PricesEvent = Record<string, PriceUpdate>;
```

```ts
// hooks/usePriceStream.ts (sketch)
const es = new EventSource("/api/stream/prices");
es.addEventListener("prices", (e) => {
  const prices: PricesEvent = JSON.parse((e as MessageEvent).data);
  for (const u of Object.values(prices)) {
    const last = lastSeen.get(u.ticker);
    if (last !== undefined && u.price !== last) flash(u.ticker, u.price > last ? "up" : "down");
    lastSeen.set(u.ticker, u.price);
    appendSparklinePoint(u.ticker, u.timestamp, u.price);
  }
  // tickers missing from the frame were removed: drop them from local state
});
es.onopen = () => setStatus("connected");
es.onerror = () => setStatus(es.readyState === EventSource.CLOSED ? "disconnected" : "reconnecting");
```

Flash against the **last price the client saw**, not `previous_price`: SSE samples the cache every 0.5 s, so if two producer ticks land between two frames, `previous_price` is the intermediate tick the browser never got.

---

## 8. Ticker lifecycle: watchlist ∪ positions

The tracked set must always cover every watched ticker **and** every held position, so the portfolio can be valued after a ticker leaves the watchlist (`marketinterface.md` §9.3). Rather than ad hoc add/remove calls in each route, every mutation ends with one reconcile:

```python
# app/services/market_sync.py
from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories import positions as positions_repo
from app.repositories import watchlist as watchlist_repo


async def resync_market_tickers(request: Request, session: AsyncSession) -> None:
    """Make the market source track exactly watchlist ∪ open positions."""
    watch = await watchlist_repo.all_tickers(session=session)            # from PostgreSQL
    held = await positions_repo.tickers_with_quantity(session=session)   # quantity > 0
    await request.app.state.market_source.sync_tickers(set(watch) | set(held))
```

Call it after: watchlist add, watchlist remove, any trade (a sell can close the last position in an un-watched ticker; a buy via the LLM can open one), and the LLM's watchlist changes. It costs two small queries and runs inside the route's request-scoped session (PLAN §7), so it sees the route's own uncommitted writes.

---

## 9. FastAPI integration

### 9.1 Lifespan, SSE router, health

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel

from app.market import DEFAULT_TICKERS, PriceCache, create_market_data_source, create_stream_router, normalize_ticker


@asynccontextmanager
async def lifespan(app: FastAPI):
    cache = PriceCache()
    source = create_market_data_source(cache)
    await source.start(list(DEFAULT_TICKERS))
    app.state.price_cache = cache
    app.state.market_source = source
    try:
        yield
    finally:
        await source.stop()


app = FastAPI(lifespan=lifespan)
app.include_router(create_stream_router(lambda: app.state.price_cache))


class AddTicker(BaseModel):
    ticker: str


@app.post("/api/watchlist", status_code=201)
async def add(body: AddTicker, request: Request):
    try:
        t = normalize_ticker(body.ticker)
    except ValueError as e:
        raise HTTPException(422, str(e))
    await request.app.state.market_source.add_ticker(t)
    u = request.app.state.price_cache.get(t)
    return {"ticker": t, "price": u.price if u else None}


@app.get("/api/health")
async def health(request: Request):
    return {"status": "ok", "market": request.app.state.market_source.status()}
```

In the full app, `DEFAULT_TICKERS` is replaced by `watchlist ∪ positions` read from PostgreSQL (the entrypoint has already run `alembic upgrade head`, so the tables and seed rows exist). The lifespan opens its own session for this, because no request is in progress:

```python
    async with app.state.session_factory() as session:
        tickers = set(await watchlist_repo.all_tickers(session=session))
        tickers |= set(await positions_repo.tickers_with_quantity(session=session))
    await source.start(sorted(tickers))
```

`/api/watchlist` writes to the database before calling `resync_market_tickers` (§8). Checked live against this exact file (simulator only, before the database existed):

```text
$ curl -s localhost:8000/api/health
{"status":"ok","market":{"source":"simulator","tickers":10,"running":true,"ticks":1}}

$ curl -s -XPOST localhost:8000/api/watchlist -H 'content-type: application/json' -d '{"ticker":"pypl"}'
{"ticker":"PYPL","price":134.24}
```

With Massive, `/api/health` looks like:

```json
{"status": "ok", "market": {"source": "massive", "tickers": 10, "mode": "eod",
  "poll_interval": 60.0, "last_success": "2026-12-14T11:20:03+00:00", "last_error": null}}
```

### 9.2 Watchlist routes

```python
# app/api/watchlist.py
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session                       # request-scoped: commit after the route, rollback on error
from app.market import normalize_ticker
from app.repositories import watchlist as watchlist_repo
from app.services.market_sync import resync_market_tickers

router = APIRouter(prefix="/api/watchlist")


class AddTicker(BaseModel):
    ticker: str


@router.get("")
async def get_watchlist(request: Request, session: AsyncSession = Depends(get_session)):
    cache = request.app.state.price_cache
    rows = []
    for t in await watchlist_repo.all_tickers(session=session):
        u = cache.get(t)
        rows.append({"ticker": t, **(u.to_dict() if u else {"price": None})})
    return rows


@router.post("", status_code=201)
async def add_ticker(
    body: AddTicker,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    try:
        ticker = normalize_ticker(body.ticker)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    await watchlist_repo.add(session=session, ticker=ticker)   # idempotent (UNIQUE user_id, ticker)
    await resync_market_tickers(request=request, session=session)
    u = request.app.state.price_cache.get(ticker)
    return {"ticker": ticker, "price": u.price if u else None}


@router.delete("/{ticker}", status_code=204)
async def remove_ticker(
    ticker: str,
    request: Request,
    session: AsyncSession = Depends(get_session),
):
    await watchlist_repo.remove(session=session, ticker=ticker.strip().upper())
    await resync_market_tickers(request=request, session=session)   # keeps it if a position is still held
```

### 9.3 Trade execution: reading a price

```python
class TradeError(Exception): ...


def fill_price(cache: PriceCache, ticker: str) -> float:
    """Price a market order fills at. Same call for manual and LLM trades."""
    price = cache.get_price(ticker)
    if price is None:
        raise TradeError(f"No price available for {ticker.upper()}; add it to the watchlist first")
    return price
```

A buy of a ticker that is not tracked fails with a clear message (the LLM relays it). Alternatively the trade route may `await source.add_ticker(t)` first: the simulator then fills at once, Massive after its one-off fetch.

### 9.4 LLM context

```python
def market_context(cache: PriceCache, tickers: list[str]) -> str:
    lines = []
    for t in tickers:
        u = cache.get(t)
        lines.append(f"{t}: {u.price:.2f} ({u.direction.value})" if u else f"{t}: no price")
    return "\n".join(lines)
```

---

## 10. Tests

Run with `cd backend && uv run pytest tests/market -q` → `37 passed in ~4 s`.

### 10.1 `fakes.py`: a fake `RESTClient`

The Massive source takes `client=` in its constructor, so tests never patch modules or touch the network.

```python
"""Fake Massive RESTClient for tests (no network)."""

from __future__ import annotations

from types import SimpleNamespace as NS

from massive.exceptions import BadResponse

NOT_AUTHORIZED = (
    '{"status":"NOT_AUTHORIZED","request_id":"x",'
    '"message":"You are not entitled to this data. Please upgrade your plan."}'
)
UNKNOWN_KEY = '{"status":"ERROR","request_id":"x","error":"Unknown API Key"}'


def snap(ticker: str, price: float, updated_ns: int = 1_765_468_800_000_000_000) -> NS:
    return NS(
        ticker=ticker,
        updated=updated_ns,
        last_trade=NS(price=price, sip_timestamp=updated_ns),
        min=None,
        day=None,
        prev_day=None,
    )


class FakeRESTClient:
    def __init__(self, prices: dict[str, float] | None = None, *, snapshot_error: str | None = None,
                 grouped: dict[str, dict[str, float]] | None = None) -> None:
        self.prices = dict(prices or {})
        self.snapshot_error = snapshot_error
        self.grouped = grouped or {}  # "YYYY-MM-DD" -> {ticker: close}
        self.snapshot_calls: list[list[str]] = []
        self.grouped_calls: list[str] = []
        self.fail_next: BaseException | None = None

    def get_snapshot_all(self, market_type: str, tickers: list[str] | None = None, **_):
        self.snapshot_calls.append(list(tickers or []))
        if self.fail_next is not None:
            exc, self.fail_next = self.fail_next, None
            raise exc
        if self.snapshot_error:
            raise BadResponse(self.snapshot_error)
        return [snap(t, self.prices[t]) for t in tickers or [] if t in self.prices]

    def get_grouped_daily_aggs(self, date: str, adjusted: bool | None = None, **_):
        self.grouped_calls.append(date)
        return [NS(ticker=t, close=c) for t, c in self.grouped.get(date, {}).items()]
```

### 10.2 `test_interface_contract.py`: one suite, both sources

```python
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
```

### 10.3 `test_simulator.py`

```python
from __future__ import annotations

import subprocess
import sys

import numpy as np
import pytest

from app.market.seed_prices import params_for
from app.market.simulator import GBMSimulator, TRADING_SECONDS_PER_YEAR

TECH_FIN = ["AAPL", "MSFT", "JPM"]


def log_returns(sim: GBMSimulator, steps: int) -> dict[str, np.ndarray]:
    tickers = sim.get_tickers()
    path = np.array([[p[t] for t in tickers] for p in (sim.step() for _ in range(steps))])
    rets = np.diff(np.log(path), axis=0)
    return {t: rets[:, i] for i, t in enumerate(tickers)}


def test_positive_prices_under_extreme_vol(monkeypatch):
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


def test_unknown_ticker_seed_stable_across_processes():
    here = params_for("PYPL").seed_price
    code = "from app.market.seed_prices import params_for; print(params_for('PYPL').seed_price)"
    other = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)
    assert float(other.stdout) == here
    assert 20.0 <= here <= 400.0
```

### 10.4 `test_massive.py`

```python
from __future__ import annotations

import asyncio
from datetime import date
from types import SimpleNamespace as NS

from massive.exceptions import BadResponse
from urllib3.exceptions import MaxRetryError, ResponseError

from app.market.cache import PriceCache
from app.market.massive_client import (
    ErrorKind,
    MassiveDataSource,
    MassiveMode,
    classify_error,
    snapshot_price,
)
from tests.market.fakes import NOT_AUTHORIZED, UNKNOWN_KEY, FakeRESTClient

MONDAY = date(2026, 12, 14)


def test_snapshot_price_fallbacks():
    bar = lambda c: NS(close=c, timestamp=1_765_400_400_000)  # noqa: E731
    base = dict(ticker="AAPL", updated=None, last_trade=None, min=None, day=None, prev_day=None)
    assert snapshot_price(NS(**{**base, "prev_day": bar(190.07)}))[0] == 190.07
    assert snapshot_price(NS(**{**base, "prev_day": bar(190.07), "day": bar(191.0)}))[0] == 191.0
    m = NS(close=191.3, timestamp=1_765_468_740_000)
    assert snapshot_price(NS(**{**base, "day": bar(191.0), "min": m}))[0] == 191.3
    lt = NS(price=191.31, sip_timestamp=1_765_468_799_123_456_789)
    price, ts = snapshot_price(NS(**{**base, "min": m, "last_trade": lt}))
    assert price == 191.31 and ts.tzinfo is not None and ts.year == 2025
    # after the daily reset day/min are zeros
    assert snapshot_price(NS(**{**base, "day": bar(0), "prev_day": bar(190.07)}))[0] == 190.07
    assert snapshot_price(NS(**base)) is None


def test_classify_error():
    assert classify_error(BadResponse(NOT_AUTHORIZED)) is ErrorKind.NOT_ENTITLED
    assert classify_error(BadResponse(UNKNOWN_KEY)) is ErrorKind.AUTH
    e429 = MaxRetryError(None, "/v2/snapshot", ResponseError("too many 429 error responses"))
    assert classify_error(e429) is ErrorKind.RATE_LIMITED
    assert classify_error(ConnectionError("x")) is ErrorKind.OTHER


async def test_snapshot_mode_polls_all_tickers_in_one_call():
    client = FakeRESTClient({"AAPL": 191.31, "MSFT": 420.5})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=0.05, client=client)
    await src.start(["aapl", "MSFT", "NOPE"])
    assert src.mode is MassiveMode.SNAPSHOT
    assert client.snapshot_calls[0] == ["AAPL", "MSFT", "NOPE"]
    assert src.cache.get_price("AAPL") == 191.31
    assert src.cache.get("NOPE") is None  # unknown tickers are simply absent
    await src.stop()


async def test_falls_back_to_eod_on_free_plan():
    client = FakeRESTClient(
        snapshot_error=NOT_AUTHORIZED,
        grouped={"2026-12-12": {}, "2026-12-11": {"AAPL": 190.07, "MSFT": 418.0, "IBM": 250.0}},
    )
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=15, client=client,
                            today=lambda: MONDAY)
    await src.start(["AAPL", "MSFT"])
    assert src.mode is MassiveMode.EOD
    assert src.poll_interval == 60
    assert client.grouped_calls == ["2026-12-13", "2026-12-12", "2026-12-11"]  # Sun, Sat, Fri
    assert src.cache.get_price("AAPL") == 190.07
    await src.add_ticker("IBM")  # filled from memory, no new request
    assert src.cache.get_price("IBM") == 250.0
    assert len(client.grouped_calls) == 3
    await src.stop()


async def test_bad_key_disables_polling_but_keeps_app_alive():
    client = FakeRESTClient(snapshot_error=UNKNOWN_KEY)
    src = MassiveDataSource(PriceCache(), api_key="bad", poll_interval=0.01, client=client)
    await src.start(["AAPL"])
    assert src.mode is MassiveMode.DISABLED
    await asyncio.sleep(0.05)
    assert len(client.snapshot_calls) == 1
    assert src.status()["last_error"].startswith("auth")
    await src.stop()


async def test_rate_limit_backoff_and_recovery():
    client = FakeRESTClient({"AAPL": 1.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=15, client=client)
    src._tickers = {"AAPL"}
    for expected in (30, 60, 60):
        client.fail_next = MaxRetryError(None, "/", ResponseError("too many 429 error responses"))
        await src._poll_once()
        assert src.poll_interval == expected
    await src._poll_once()
    assert src.poll_interval == 30
    await src._poll_once()
    assert src.poll_interval == 15


async def test_removed_ticker_not_resurrected_by_inflight_poll():
    client = FakeRESTClient({"AAPL": 1.0, "MSFT": 2.0})
    src = MassiveDataSource(PriceCache(), api_key="k", poll_interval=15, client=client)
    src._tickers = {"AAPL", "MSFT"}
    snaps = client.get_snapshot_all("stocks", tickers=["AAPL", "MSFT"])
    await src.remove_ticker("MSFT")  # removed while the "request" was in flight
    src._apply_snapshots(snaps)
    assert src.cache.get("MSFT") is None
```

### 10.5 `test_stream_factory.py`

```python
from __future__ import annotations

import json

from app.market import PriceCache, create_market_data_source
from app.market.massive_client import MassiveDataSource
from app.market.simulator import SimulatorDataSource
from app.market.stream import price_events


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
```

### 10.6 E2E hooks

- Run the container with `SIMULATOR_SEED=1` so price paths are repeatable.
- Playwright: wait for the first `prices` event (`page.waitForResponse('/api/stream/prices')` does not work for streams; instead wait until a watchlist row shows a numeric price).
- SSE resilience test: stop and restart the container; the connection dot goes yellow, then green, and prices resume (EventSource retries every 3 s per `retry: 3000`).

---

## 11. Terminal demo (`backend/market_data_demo.py`)

For checking the feed without the frontend, using `rich` (dev dependency):

```python
"""Live terminal view of the market data feed. `uv run market_data_demo.py`"""

import asyncio

from rich.live import Live
from rich.table import Table

from app.market import DEFAULT_TICKERS, PriceCache, create_market_data_source

ARROWS = {"up": "[green]▲[/]", "down": "[red]▼[/]", "flat": "[dim]•[/]"}


def render(cache: PriceCache, first: dict[str, float], source) -> Table:
    table = Table(title=f"FinAlly market data – {source.status()}")
    for col in ("Ticker", "Price", "", "Session %"):
        table.add_column(col, justify="right")
    for t, u in sorted(cache.get_all().items()):
        first.setdefault(t, u.price)
        pct = (u.price / first[t] - 1) * 100
        colour = "green" if pct >= 0 else "red"
        table.add_row(t, f"{u.price:,.2f}", ARROWS[u.direction.value], f"[{colour}]{pct:+.2f}%[/]")
    return table


async def main(seconds: int = 60) -> None:
    cache = PriceCache()
    source = create_market_data_source(cache)
    await source.start(list(DEFAULT_TICKERS))
    first: dict[str, float] = {}
    try:
        with Live(render(cache, first, source), refresh_per_second=4) as live:
            for _ in range(seconds * 4):
                await asyncio.sleep(0.25)
                live.update(render(cache, first, source))
    finally:
        await source.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
```

---

## 12. Implementation checklist

1. `uv init backend`, add the dependencies in §2.
2. Create `app/market/` with the files in §4–§7, in this order: `models` → `cache` → `interface` → `seed_prices` → `simulator` → `massive_client` → `factory` → `stream` → `__init__`.
3. Add `tests/market/` (§10); `uv run pytest tests/market` must be green before going further.
4. Wire the lifespan, SSE router and `/api/health` (§9.1). Run `uv run uvicorn app.main:app` and `curl -N localhost:8000/api/stream/prices`.
5. When the DB layer exists (Alembic migrations and repositories, PLAN §7): start the source with `watchlist ∪ positions` read in the lifespan's own session, add `resync_market_tickers` (§8), and the watchlist routes (§9.2) using the request-scoped session.
6. Trade execution uses `fill_price()` (§9.3); the LLM context uses `market_context()` (§9.4).
7. With a real key: run the §6.3 example once on the free plan (expect `mode: eod`) and once on a paid plan if available (expect `mode: snapshot`).

## 13. Out of scope

- Historical bars / chart back-fill (`list_aggs` could seed charts later; `massive_api.md` §4.8).
- Massive WebSocket streaming (PLAN §6 chooses REST polling).
- Switching data source at runtime, or back from EOD to snapshot without a restart.
- Per-user ticker sets: the cache is global, which already fits a future multi-user model (PLAN §6).
