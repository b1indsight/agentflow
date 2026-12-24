"""Durable fixed-delay scheduling across Controller restarts."""

import asyncio
import threading
from contextlib import asynccontextmanager, closing
from datetime import UTC, datetime, timedelta

import pytest

from app.controler.scheduler import TaskScheduler
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.persistence.database import Database, require_current_schema, schema_relations
from app.persistence.schedules import ScheduleStore
from tests.test_cancel_drain import queued_initial


@pytest.mark.isolated_schema
async def test_restart_coalesces_missed_runs_and_retries_only_checkpoint(postgresql_url, monkeypatch):
    start = datetime(2026, 1, 1, 12, tzinfo=UTC)
    with closing(Database(postgresql_url)) as db:
        db.init_db()
        db.exec("DROP TABLE task_schedules")
        with db.connection() as conn, pytest.raises(ValueError, match="task_schedules"):
            require_current_schema(conn, schema_relations(conn))
        db.init_db()
        assert ScheduleStore(db).load("expiry", start + timedelta(seconds=5)) == start + timedelta(seconds=5)

    now = start + timedelta(seconds=3)
    monkeypatch.setattr("app.controler.scheduler.utcnow", lambda: now)
    waits = asyncio.Queue()
    resume = asyncio.Event()
    calls = []

    async def wait(seconds):
        await waits.put(seconds)
        await resume.wait()
        resume.clear()

    async def recover():
        nonlocal now
        calls.append(now)
        now = start + timedelta(seconds=30)
        raise RuntimeError("handler failed")

    monkeypatch.setattr("app.controler.scheduler.sleep", wait)
    with closing(Database(postgresql_url)) as db:
        db.init_db()
        store = ScheduleStore(db)
        save = store.save
        attempts = []

        def save_after_outage(name, deadline):
            attempts.append(deadline)
            if len(attempts) == 1:
                raise OSError("database unavailable")
            save(name, deadline)

        monkeypatch.setattr(store, "save", save_after_outage)

        @asynccontextmanager
        async def running():
            scheduler = TaskScheduler(store)
            scheduler.register("expiry", interval=5, handler=recover)
            task = asyncio.create_task(scheduler.run())
            try:
                async with asyncio.timeout(5):
                    yield
            finally:
                task.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await task

        async with running():
            assert await waits.get() == 2
            assert not calls

        now = start + timedelta(seconds=22)
        async with running():
            assert await waits.get() == 5
            now += timedelta(seconds=2)
            resume.set()
            assert await waits.get() == 3
            assert calls == [start + timedelta(seconds=22)]
            assert attempts == [start + timedelta(seconds=35)] * 2
            assert store.load("expiry", start) == attempts[0]


async def test_shutdown_joins_blocked_sweep_while_other_tasks_run(server_runtime, monkeypatch):
    runtime = server_runtime(settings={"worker_sweep_interval": 0.001})
    loop = asyncio.get_running_loop()
    entered, other = asyncio.Event(), asyncio.Event()
    release = threading.Event()
    calls = []

    def sweep():
        calls.append("entered")
        loop.call_soon_threadsafe(entered.set)
        release.wait(5)
        calls.append("finished")
        return 0, 0

    async def fast():
        await entered.wait()
        other.set()

    monkeypatch.setattr(runtime.assignments, "sweep_expired_assignments", sweep)
    scheduler = runtime.scheduler
    scheduler.register("fast", interval=0.001, handler=fast)
    with pytest.raises(ValueError, match="duplicate"):
        scheduler.register("fast", interval=1, handler=fast)
    runtime._tasks = [asyncio.create_task(scheduler.run())]
    try:
        await asyncio.wait_for(other.wait(), 2)
        with pytest.raises(RuntimeError, match="started"):
            await scheduler.run()
        shutdown = asyncio.create_task(runtime.shutdown())
        await asyncio.sleep(0.02)
        assert not shutdown.done()
        assert calls == ["entered"]
    finally:
        release.set()
    await shutdown
    assert calls == ["entered", "finished"]


async def test_replay_after_assignment_commit_does_not_double_count(store, server_runtime):
    _, job = queued_initial(store)
    assert JobSchedulingService(store.database).assign_job("w", "token", "epoch")
    assert store.assignments.authorize_dispatch(job.id, "w", "token", "epoch")
    store.workers.worker_disconnected("w", "lost ACK", "epoch")
    runtime = server_runtime(clock=lambda: job.created_at + timedelta(days=1))
    for _ in range(2):
        await runtime._recover_assignments()
        assert runtime.metrics.registry.get_sample_value(
            "agentflow_lease_expiry_transitions_total", {"outcome": "failed"},
        ) == 1
