"""Bounded, transaction-fenced receipt consumption for independent Controller queues."""

import asyncio
from collections.abc import Callable
from contextlib import suppress
from typing import Protocol

from loguru import logger
from pydantic import ValidationError

from app.persistence.database import Database
from app.persistence.flows import FlowQuotaError

type Callbacks = list[Callable[[], None]]


class Receipt(Protocol):
    @property
    def attempts(self) -> int: ...


def consume[T: Receipt](
    db: Database, claim: Callable[[], T | None], apply: Callable[[Database, T, Callbacks], bool],
    fail: Callable[[T, str, bool], None], *, limit: int, loop: asyncio.AbstractEventLoop | None = None,
) -> int:
    """The handler locks the claim and acknowledges it with its business writes."""
    handled = 0
    for _ in range(50):
        item = claim()
        if item is None:
            break
        if item.attempts > limit:
            fail(item, "AttemptsExhausted", True)
            continue
        callbacks: Callbacks = []
        try:
            with db.transaction() as tx:
                tx.exec("SET LOCAL statement_timeout = '2s'")
                if not apply(tx, item, callbacks):
                    continue
        except Exception as error:  # noqa: BLE001 -- persist a sanitized failure per receipt
            permanent = isinstance(error, (KeyError, TypeError, ValueError, ValidationError, FlowQuotaError))
            fail(item, type(error).__name__, permanent or item.attempts >= limit)
            logger.warning("receipt processing failed: reason={}", type(error).__name__)
            continue
        handled += 1
        for callback in callbacks:
            try:
                if loop is None:
                    callback()
                else:
                    loop.call_soon_threadsafe(callback)
            except Exception:  # noqa: BLE001 -- periodic sweeps recover committed facts
                logger.warning("post-commit receipt callback failed")
    return handled


async def cycle(wakeup: asyncio.Event, sweep: Callable[[], object]) -> None:
    """Keep the database open during shutdown and recover missed wakeups by polling."""
    work = asyncio.create_task(asyncio.to_thread(sweep))
    try:
        await asyncio.shield(work)
    except asyncio.CancelledError:
        await work
        raise
    except Exception:  # noqa: BLE001 -- durable receipts survive database outages
        logger.exception("receipt sweep unavailable")
    with suppress(TimeoutError):
        await asyncio.wait_for(wakeup.wait(), timeout=1)
