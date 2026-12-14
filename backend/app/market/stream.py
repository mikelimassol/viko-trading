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
