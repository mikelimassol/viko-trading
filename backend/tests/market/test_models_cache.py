from __future__ import annotations

from datetime import datetime, timezone

import pytest

from app.market.cache import PriceCache
from app.market.interface import MarketDataSource
from app.market.models import Direction, PriceUpdate, normalize_ticker

NOW = datetime(2026, 12, 14, tzinfo=timezone.utc)


@pytest.mark.parametrize("raw,expected", [(" aapl ", "AAPL"), ("brk.b", "BRK.B"), ("RDS-A", "RDS-A"), ("V", "V")])
def test_normalize_ticker_ok(raw, expected):
    assert normalize_ticker(raw) == expected


@pytest.mark.parametrize("raw", ["", "  ", "AAPL,MSFT", "1ABC", "TOOLONGTICKER", "A B", "A/B", ".A"])
def test_normalize_ticker_rejects(raw):
    with pytest.raises(ValueError):
        normalize_ticker(raw)


def test_price_update_derived_fields():
    u = PriceUpdate("AAPL", 191.31, 190.07, NOW)
    assert u.change == 1.24 and u.change_percent == 0.6524 and u.direction is Direction.UP
    assert PriceUpdate("A", 1.0, 2.0, NOW).direction is Direction.DOWN
    assert PriceUpdate("A", 1.0, 1.0, NOW).direction is Direction.FLAT
    assert PriceUpdate("A", 1.0, 0.0, NOW).change_percent == 0.0


def test_price_update_to_dict_and_equality():
    u = PriceUpdate("AAPL", 2.0, 1.0, NOW, source="massive")
    d = u.to_dict()
    assert d == {
        "ticker": "AAPL", "price": 2.0, "previous_price": 1.0, "change": 1.0,
        "change_percent": 100.0, "direction": "up", "timestamp": NOW.isoformat(),
    }
    assert u == PriceUpdate("AAPL", 2.0, 1.0, NOW, source="simulator")  # source ignored
    with pytest.raises(AttributeError):
        u.price = 3.0  # frozen


def test_cache_update_and_previous_price():
    c = PriceCache()
    first = c.update("aapl", 190.004)
    assert first.price == 190.0 and first.previous_price == 190.0
    second = c.update("AAPL", 190.5)
    assert second.previous_price == 190.0 and second.direction is Direction.UP
    assert c.get_price("AAPL") == 190.5 and c.get_price("NOPE") is None
    assert "aapl" in c and 5 not in c and len(c) == 1


def test_cache_version_semantics():
    c = PriceCache()
    assert c.version == 0
    c.update("A", 1.0)
    c.update("A", 1.0)  # flat still bumps
    assert c.version == 2
    c.remove("ZZ")  # unknown: no bump
    assert c.version == 2
    c.remove("a")
    assert c.version == 3 and "A" not in c


def test_cache_validation():
    c = PriceCache()
    for bad in (0, -1.0):
        with pytest.raises(ValueError):
            c.update("A", bad)
    with pytest.raises(ValueError):
        c.update("A", 1.0, timestamp=datetime(2026, 1, 1))  # naive


def test_cache_get_all_is_a_copy():
    c = PriceCache()
    c.update("A", 1.0)
    snap = c.get_all()
    c.update("B", 2.0)
    assert set(snap) == {"A"}


def test_cache_thread_safety():
    import threading

    c = PriceCache()

    def work(i):
        for k in range(500):
            c.update(f"T{i}", 1.0 + k)

    ts = [threading.Thread(target=work, args=(i,)) for i in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert c.version == 4000 and len(c) == 8


def test_abstract_interface_cannot_be_instantiated():
    with pytest.raises(TypeError):
        MarketDataSource(PriceCache())  # type: ignore[abstract]
