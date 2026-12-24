import asyncio

import pytest

from tests.async_helpers import managed_tasks, wait_signal


async def test_wait_signal_propagates_early_failure_and_cleans_up_missing_signal():
    signal = asyncio.Event()

    async def fail():
        raise RuntimeError("dial failed")

    async with managed_tasks(fail()) as (failed,):
        with pytest.raises(RuntimeError, match="dial failed"):
            await wait_signal(signal, failed)
    async with managed_tasks(asyncio.Event().wait()) as (blocked,):
        with pytest.raises(TimeoutError, match="waiting for signal"):
            await wait_signal(signal, blocked, timeout=0.01)
    assert blocked.cancelled()
