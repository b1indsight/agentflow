import asyncio

from app.communication.tasks import ConnectionTaskPool


async def test_completed_work_keeps_key_and_capacity_until_driver_collects_it():
    # A second request can arrive between a signer finishing and before_wait delivering it.
    wake = asyncio.Event()
    pool = ConnectionTaskPool[int](wake.set, limit=2)

    async def sign():
        return 7

    def unexpected():
        raise AssertionError("busy requests must not invoke the factory")

    assert pool.try_start(lambda: None, key=7) == "declined"
    assert pool.try_start(sign, key=7) == "started"
    await asyncio.wait_for(wake.wait(), 1)
    assert pool.try_start(unexpected, key=7) == "busy"
    assert pool.try_start(sign, key=8) == "started"
    assert pool.try_start(unexpected, key=9) == "busy"
    assert list(pool.completed()) == [7]
    assert pool.try_start(sign, key=7) == "started"
    await pool.aclose()
    assert not list(pool.completed())


async def test_close_waits_for_cancelled_work_to_finish_cleanup():
    # A reconnect must not overtake an old read still releasing its resources.
    started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    pool = ConnectionTaskPool[None](asyncio.Event().set, limit=1)

    async def read():
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()

    async with asyncio.timeout(2):
        assert pool.try_start(read) == "started"
        await started.wait()
        closing = asyncio.create_task(pool.aclose())
        await cleaning.wait()
        try:
            assert not closing.done()
        finally:
            release.set()
            await closing
        assert not list(pool.completed())
