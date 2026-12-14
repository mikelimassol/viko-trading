# Market Simulator Design

The simulator is FinAlly's default market data source. It runs whenever `MASSIVE_API_KEY` is unset or blank. It produces realistic, continuously moving stock prices in-process, with no network access and no API key.

It implements the `MarketDataSource` interface from [`marketinterface.md`](marketinterface.md) exactly, and writes into the same `PriceCache`. SSE streaming, trading and the LLM context cannot tell it apart from the Massive source.

Requirements come from [`PLAN.md`](PLAN.md) §6:

- geometric Brownian motion (GBM) with configurable drift and volatility per ticker
- updates about every 500 ms
- correlated moves across tickers (tech stocks move together)
- occasional sudden 2–5% "event" moves
- realistic seed prices
- an in-process background task with no external dependencies

---

## 1. Price model

### 1.1 Geometric Brownian motion

Each ticker's price follows

$$dS = \mu S\,dt + \sigma S\,dW$$

and is stepped with the exact log-normal solution, which keeps prices positive:

$$S_{t+\Delta t} = S_t \cdot \exp\!\Big(\big(\mu - \tfrac{1}{2}\sigma^2\big)\Delta t + \sigma\sqrt{\Delta t}\;Z\Big)$$

| Symbol | Meaning | Unit |
|---|---|---|
| `μ` (drift) | expected annual return, e.g. `0.08` | per year |
| `σ` (volatility) | annualised volatility, e.g. `0.25` | per √year |
| `Δt` | simulated time per tick, in years | years |
| `Z` | correlated standard normal draw (§1.2) | – |

**Time step.** Market time is measured in trading years: 252 days × 6.5 h = 5,896,800 trading seconds.

```
Δt = tick_interval_seconds × time_scale / 5_896_800
```

With `time_scale = 1`, a 0.5 s tick on a $190 stock with σ = 0.25 moves it by about 1.4¢ on average. That is realistic, but too quiet for a demo. **The default `time_scale` is `10`.** Each real second then simulates 10 trading seconds, so a typical tick moves about 4–5¢ and green and red flashes show clearly on most ticks. One real hour then covers about 1.5 trading days of volatility. Drift stays negligible at this scale, which is fine.

### 1.2 Correlated moves (Cholesky)

Each tick draws a vector of independent normals `ε ~ N(0, I)` and correlates it with the Cholesky factor `L` of the correlation matrix `C`, where `C = L Lᵀ`:

```
Z = L @ ε
```

`C` is built from **sector groups**:

| Pair | Correlation |
|---|---|
| Same ticker | 1.0 |
| Both in `tech` | 0.6 |
| Both in `finance` | 0.5 |
| Both in some other shared group | 0.5 |
| Different groups, or either ungrouped | 0.3 (`CROSS_GROUP_CORR`) |

A matrix of this block shape, with within-group correlation at least as large as cross-group correlation and all values in [0, 1), is positive definite. As a safety net, if `np.linalg.cholesky` raises `LinAlgError`, the simulator falls back to `C' = 0.9·C + 0.1·I` and logs a warning.

`L` is rebuilt only when the ticker set changes (`add_ticker` or `remove_ticker`), never on each tick.

### 1.3 Random shock events

For drama, each ticker has a small per-tick chance of a sudden jump that is applied on top of the GBM step:

```
with probability p_event (default 0.001 per ticker per tick):
    shock = uniform(0.02, 0.05) × random sign
    S ← S × (1 + shock)
```

With 10 tickers at 2 ticks a second, that is about one event every 50 s across the board. Events are independent and not correlated. They are logged at DEBUG level as `"event AAPL +3.4%"` so the demo script can show them.

### 1.4 Guard rails

- The price is floored at `$0.01`. This can only happen with absurd parameters.
- Values are rounded to 2 decimals when written to the cache. The simulator keeps full precision internally, so rounding does not compound.

---

## 2. Seed data (`seed_prices.py`)

```python
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class TickerParams:
    """GBM parameters for one ticker."""

    seed_price: float
    drift: float        # μ, annual
    volatility: float   # σ, annual
    group: str | None   # correlation group, e.g. "tech"


TICKER_PARAMS: dict[str, TickerParams] = {
    "AAPL":  TickerParams(190.0, 0.08, 0.25, "tech"),
    "GOOGL": TickerParams(175.0, 0.08, 0.28, "tech"),
    "MSFT":  TickerParams(420.0, 0.08, 0.24, "tech"),
    "AMZN":  TickerParams(185.0, 0.09, 0.30, "tech"),
    "META":  TickerParams(500.0, 0.10, 0.35, "tech"),
    "NVDA":  TickerParams(130.0, 0.12, 0.50, "tech"),
    "NFLX":  TickerParams(650.0, 0.09, 0.38, "tech"),
    "TSLA":  TickerParams(250.0, 0.05, 0.60, "auto"),
    "JPM":   TickerParams(200.0, 0.06, 0.20, "finance"),
    "V":     TickerParams(280.0, 0.07, 0.18, "finance"),
}

GROUP_CORR: dict[str, float] = {"tech": 0.6, "finance": 0.5}
DEFAULT_GROUP_CORR = 0.5
CROSS_GROUP_CORR = 0.3

DEFAULT_DRIFT = 0.07
DEFAULT_VOLATILITY = 0.30


def params_for(ticker: str) -> TickerParams:
    """Known tickers get curated params. Unknown tickers get a seed price that is
    deterministic per symbol (stable across restarts), in the range $20 to $400, plus
    default drift and volatility and no group."""
```

For unknown tickers, `params_for` derives the seed price from a stable hash (`zlib.crc32(ticker.encode())`, **not** the built-in `hash()`, which is randomised per process). As a result, a ticker the user adds, such as `PYPL`, starts at the same price on every restart.

---

## 3. Code structure (`simulator.py`)

There are two classes, one for the maths and one for the I/O:

```
GBMSimulator            pure, synchronous, deterministic given a seed. No asyncio, no cache.
      ▲
      │ owns
SimulatorDataSource     MarketDataSource implementation: asyncio loop + PriceCache writes
```

This split means the maths can be unit-tested without event loops or clocks.

### 3.1 `GBMSimulator`

```python
import numpy as np


class GBMSimulator:
    """Correlated GBM price generator for a dynamic set of tickers."""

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
        self._rng = np.random.default_rng(seed)
        self._dt = tick_interval * time_scale / TRADING_SECONDS_PER_YEAR
        self._tickers: list[str] = []          # fixed order = matrix row order
        self._prices: np.ndarray               # current prices, float64
        self._mu: np.ndarray                   # drift per ticker
        self._sigma: np.ndarray                # volatility per ticker
        self._chol: np.ndarray                 # Cholesky factor L
        for t in tickers:
            self.add_ticker(t)

    def add_ticker(self, ticker: str) -> float:
        """Track a ticker (uppercased), starting at its seed price; rebuild L. Returns the start price.
        No-op returning the current price if it is already tracked."""

    def remove_ticker(self, ticker: str) -> None:
        """Stop tracking a ticker; rebuild L. No-op if unknown."""

    def get_tickers(self) -> list[str]:
        """Tracked tickers, sorted."""

    def get_price(self, ticker: str) -> float | None: ...

    def step(self) -> dict[str, float]:
        """Advance every ticker by one tick and return {ticker: new_price}."""
```

The core of `step()` is vectorised across all tickers:

```python
def step(self) -> dict[str, float]:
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
        self._prices = np.where(hits, self._prices * (1 + sign * size), self._prices)

    self._prices = np.maximum(self._prices, 0.01)
    return dict(zip(self._tickers, self._prices.tolist()))
```

`_rebuild_correlation()` builds `C` from each ticker's `group` (§1.2) and stores `np.linalg.cholesky(C)`. With about 10–50 tickers this costs microseconds.

### 3.2 `SimulatorDataSource`

```python
class SimulatorDataSource(MarketDataSource):
    """MarketDataSource backed by GBMSimulator, ticking in an asyncio task."""

    name = "simulator"

    def __init__(self, cache: PriceCache, *, tick_interval: float = 0.5,
                 time_scale: float = 10.0, seed: int | None = None) -> None:
        super().__init__(cache)
        self._sim = GBMSimulator(tick_interval=tick_interval, time_scale=time_scale, seed=seed)
        self._tick_interval = tick_interval
        self._task: asyncio.Task | None = None

    async def start(self, tickers: list[str]) -> None:
        if self._task is not None:
            raise RuntimeError("Simulator already started")
        for t in tickers:
            price = self._sim.add_ticker(t)
            self._cache.update(t, price, source=self.name)     # seed cache (contract C1)
        self._task = asyncio.create_task(self._run(), name="market-simulator")

    async def stop(self) -> None:
        if self._task is None:
            return
        self._task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await self._task
        self._task = None

    async def add_ticker(self, ticker: str) -> None:
        price = self._sim.add_ticker(ticker)
        self._cache.update(ticker, price, source=self.name)     # visible immediately

    async def remove_ticker(self, ticker: str) -> None:
        self._sim.remove_ticker(ticker)
        self._cache.remove(ticker)

    def get_tickers(self) -> list[str]:
        return self._sim.get_tickers()

    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        next_tick = loop.time()
        while True:
            try:
                now = datetime.now(timezone.utc)
                for ticker, price in self._sim.step().items():
                    self._cache.update(ticker, price, timestamp=now, source=self.name)
            except Exception:                                   # contract C5
                logger.exception("Simulator tick failed")
            next_tick += self._tick_interval
            await asyncio.sleep(max(0.0, next_tick - loop.time()))
```

Notes:

- **Scheduling without drift.** The loop sleeps until `next_tick` rather than for a fixed `tick_interval`, so the cadence stays at 2 Hz even if a tick takes a few milliseconds.
- **Concurrency.** `add_ticker` and `remove_ticker` run on the same event loop as `_run`, and `step()` never awaits, so the simulator's arrays are never changed mid-step. No lock is needed inside `GBMSimulator`. `PriceCache` has its own lock for the Massive thread case.
- **Cancellation.** `stop()` cancels the task while it sleeps, so it returns almost at once (contract C6).
- **Configuration** comes from the factory (`SIMULATOR_TICK_INTERVAL`, `SIMULATOR_SEED`; see `marketinterface.md` §6). `time_scale` is a constructor argument only and has no environment variable.

---

## 4. Update flow over time

```
t=0       start(["AAPL", ...])
          ├─ GBMSimulator.add_ticker() ×N  → seed prices, build L
          ├─ cache.update() ×N             → consumers see prices immediately
          └─ create_task(_run)

every 0.5 s  _run
          ├─ step(): ε → Z = Lε → GBM step → maybe shocks → floor
          └─ cache.update(t, price) per ticker → version++ → SSE pushes on next poll

any time  add_ticker("PYPL")   → params_for → seed price → rebuild L → cache.update
          remove_ticker("V")   → drop row/col → rebuild L → cache.remove

shutdown  stop() → cancel task → await → done
```

---

## 5. Testing plan (`backend/tests/market/`)

| Test | What it checks |
|---|---|
| `test_gbm_positive_prices` | 10,000 steps with σ = 2.0 never produce a price ≤ 0. |
| `test_gbm_statistics` | With a fixed seed, no events, `time_scale=1` and many steps, the mean and std of log returns match `(μ-σ²/2)Δt` and `σ√Δt` within tolerance. |
| `test_correlation` | The empirical correlation of log returns for AAPL and MSFT is about 0.6, and for AAPL and JPM about 0.3 (±0.05 over 20k steps). |
| `test_events` | `event_probability=1.0` gives every step a jump of 2–5%. `0.0` gives none. |
| `test_determinism` | The same seed gives identical price paths. |
| `test_add_remove_rebuilds_matrix` | The Cholesky shape tracks the ticker count. Removing a ticker keeps the other prices. |
| `test_unknown_ticker_seed_stable` | `params_for("PYPL")` returns the same price across calls and processes. |
| `test_source_contract` | The shared `MarketDataSource` contract suite (C1–C8 in `marketinterface.md` §5). |
| `test_source_ticks` | After `start()` and a 1.2 s sleep, the cache version has grown by at least 2×N. `stop()` returns in under 1 s. |

---

## 6. Dependencies

- `numpy` for the vectorised step, Cholesky and RNG. It is the only third-party dependency.
- Standard library: `asyncio`, `contextlib`, `dataclasses`, `datetime`, `logging`, `zlib`.
