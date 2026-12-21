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
        if process_receipt(db, item, apply, fail, limit=limit, loop=loop):
            handled += 1
    return handled


def fail_receipt[T: Receipt](
    item: T, code: str, permanent: bool, *, limit: int, fail: Callable[[T, str, bool], None],
) -> None:
    """Resolve retry exhaustion before the writer persists the final disposition."""
    fail(item, code, permanent or item.attempts >= limit)


def process_receipt[T: Receipt](
    db: Database, item: T, apply: Callable[[Database, T, Callbacks], bool],
    fail: Callable[[T, str, bool], None], *, limit: int, loop: asyncio.AbstractEventLoop | None = None,
) -> bool:
    """Commit a claimed receipt and its business writes together, after any remote checks."""
    if item.attempts > limit:
        fail(item, "AttemptsExhausted", True)
        return False
    callbacks: Callbacks = []
    try:
        with db.transaction() as tx:
            tx.exec("SET LOCAL statement_timeout = '2s'")
            if not apply(tx, item, callbacks):
                return False
    except Exception as error:  # noqa: BLE001 -- persist a sanitized failure per receipt
        permanent = isinstance(error, (KeyError, TypeError, ValueError, ValidationError, FlowQuotaError))
        fail_receipt(item, type(error).__name__, permanent, limit=limit, fail=fail)
        logger.warning("receipt processing failed: reason={}", type(error).__name__)
        return False
    for callback in callbacks:
        try:
            if loop is None:
                callback()
            else:
                loop.call_soon_threadsafe(callback)
        except Exception:  # noqa: BLE001 -- periodic sweeps recover committed facts
            logger.warning("post-commit receipt callback failed")
    return True


async def database_work[**P, T](operation: Callable[P, T], *args: P.args, **kwargs: P.kwargs) -> T:
    """Join in-flight database work before cancellation can close the pool."""
    work = asyncio.create_task(asyncio.to_thread(operation, *args, **kwargs))
    try:
        return await asyncio.shield(work)
    except asyncio.CancelledError:
        await asyncio.gather(work, return_exceptions=True)
        raise


async def cycle(wakeup: asyncio.Event, sweep: Callable[[], object]) -> None:
    """Keep the database open during shutdown and recover missed wakeups by polling."""
    try:
        await database_work(sweep)
    except Exception:  # noqa: BLE001 -- durable receipts survive database outages
        logger.exception("receipt sweep unavailable")
    with suppress(TimeoutError):
        await asyncio.wait_for(wakeup.wait(), timeout=1)
