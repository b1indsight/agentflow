"""Replayable owner-console SSE, woken by committed application events."""

import asyncio
import json
from collections.abc import AsyncGenerator
from contextlib import aclosing
from time import time

import anyio

from app.communication.flow_events import FlowEventStream

KEEP_ALIVE_SECONDS = 15


async def _frames(stream: FlowEventStream, last_id: str | None) -> AsyncGenerator[str]:
    async for identity, event in stream.after(last_id):
        if event is None:
            yield f"id: {identity}\nevent: ready\ndata: {{}}\n\n"
            continue
        data = {"flow_id": event.flow_id, "payload": event.payload}
        yield f"id: {identity}\nevent: {event.event_type}\ndata: {json.dumps(data)}\n\n"


async def flow_events(stream: FlowEventStream, expires_at: int,
                      last_id: str | None) -> AsyncGenerator[str]:
    """Keep heartbeats and credential expiry independent of idle, busy or replaying readers."""
    loop = asyncio.get_running_loop()
    heartbeat = loop.time() + KEEP_ALIVE_SECONDS
    async with aclosing(_frames(stream, last_id)) as frames:
        pending = asyncio.ensure_future(anext(frames))
        try:
            while (remaining := expires_at - time()) > 0:
                if loop.time() >= heartbeat:
                    heartbeat = loop.time() + KEEP_ALIVE_SECONDS
                    yield ": keep-alive\n\n"
                elif pending.done():
                    yield pending.result()
                    pending = asyncio.ensure_future(anext(frames))
                else:
                    await asyncio.wait({pending}, timeout=min(heartbeat - loop.time(), remaining))
        finally:
            # Starlette cancels the response on disconnect. Drain the active read
            # before closing its generator, even inside that cancelled scope.
            with anyio.CancelScope(shield=True):
                pending.cancel()
                await asyncio.gather(pending, return_exceptions=True)
