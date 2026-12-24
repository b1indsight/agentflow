"""Shared history identifiers, attachment metadata and cancellation handling."""

import asyncio
import re
from collections.abc import Awaitable
from dataclasses import dataclass
from threading import Event

from app.contracts.conversation import ConversationFailure


async def settle_history[T](work: Awaitable[T], *, abort: Event | None = None) -> T:
    """Keep the session lock and staging files alive until the owned work stops."""
    task = asyncio.ensure_future(work)
    cancelled = False
    try:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
                if abort is not None:
                    abort.set()
        return task.result()
    finally:
        if cancelled:
            raise asyncio.CancelledError


def import_key(offset: int) -> str:
    """Within a session, one verified rollout owns each native byte offset."""
    return f"file:{offset}"


def import_offset(key: str) -> int:
    """Accept compact keys and previously stored file-digest keys without rewriting exports."""
    match = re.fullmatch(r"file:(?:[0-9a-f]{64}:)?([1-9][0-9]*)", key)
    if not match:
        raise ConversationFailure("history_unavailable")
    return int(match[1])


@dataclass(frozen=True)
class Attachment:
    handle: str
    name: str
    media_type: str
    link: str
