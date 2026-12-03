import asyncio

from app.contracts.protocol import MAX_PAYLOAD_ITEMS
from app.controler.workers.operations import JobOperations


async def test_pending_tool_orders_its_job_without_holding_a_sibling():
    # A slow tool and a later stop receipt belong to the same job. A sibling job
    # can finish while they are pending, even if the connection is then replaced.
    operations = JobOperations(lambda: None)
    release = asyncio.Event()
    sibling_done = asyncio.Event()
    cancelled = asyncio.Event()
    receipts = []

    async def tool():
        try:
            await release.wait()
        finally:
            cancelled.set()

    async def stop_receipt():
        receipts.append("stopped")

    async def sibling():
        sibling_done.set()

    assert operations.try_tool(1, tool)
    await operations.after(1, stop_receipt)
    await operations.submit(2, sibling)
    try:
        await asyncio.wait_for(sibling_done.wait(), 1)
        assert not receipts
    finally:
        await operations.aclose()
    assert cancelled.is_set() and not receipts


async def test_tool_burst_leaves_room_for_the_same_jobs_terminal():
    # A full tool queue must still accept the job's terminal message immediately
    # so the driver can handle history while those tools finish.
    operations = JobOperations(lambda: None)
    release = asyncio.Event()
    finished = asyncio.Event()

    async def terminal():
        finished.set()

    try:
        for _ in range(MAX_PAYLOAD_ITEMS):
            assert operations.try_tool(1, release.wait)
        assert not operations.try_tool(1, release.wait)
        await asyncio.wait_for(operations.submit(1, terminal), 1)
        assert not finished.is_set()
        release.set()
        await asyncio.wait_for(operations.drain(), 1)
        assert finished.is_set()
    finally:
        await operations.aclose()
