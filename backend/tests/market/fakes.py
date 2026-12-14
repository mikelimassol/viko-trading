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
