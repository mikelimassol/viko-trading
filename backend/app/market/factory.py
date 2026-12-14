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
