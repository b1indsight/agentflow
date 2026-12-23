"""Durable source recovery and lazy Worker history on real PostgreSQL."""

import asyncio
from queue import Queue
from threading import Event
from unittest.mock import AsyncMock, Mock

import psycopg
import pytest

from app.controler.console.sync import ConsoleSynchronizer
from app.controler.workers.conversation import ConversationService
from app.controler.workflow.service import FlowReadOnly
from app.domain.models import DeliveryState, JobKind
from app.github import GitHubApp
from app.persistence.activity import ActivityStore
from app.persistence.console_sync import ConsoleSyncStore, SyncClaim
from app.persistence.store import Store
from tests.flow_fixtures import enqueue_job, sql_all, sql_one
from tests.workspace_fixtures import register_worker


async def test_history_only_reconnect_preserves_publication_and_cannot_read_worker(store, activity, issue_flow, service):
    # Released bindings remain historical facts; reconnect must not wake their old source scans.
    register_worker(store, "w", repo=issue_flow.repo, epoch="old")
    enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert store.assignments.assign_job("w", "token", "old")
    service.cancel(issue_flow)
    assert store.flows.get_flow_execution(issue_flow.id).released_at is not None
    sync = ConsoleSyncStore(store.database)
    claim = sync.claim()
    assert claim is not None and claim.source == "github"
    before = activity.history(issue_flow.id, issue_flow.required_attempt_id)
    with store.connection() as c:
        c.execute("UPDATE flows SET history_only=true,is_issue_owner=false WHERE id=%s", (issue_flow.id,))
        c.execute("UPDATE console_sync SET pending=false,dirty=false")
    register_worker(store, "w", repo=issue_flow.repo, epoch="again")
    assert sync.claim() is None
    assert not sync.finish(claim, [], cursor="late", more=False, limitations=[])
    broker = AsyncMock()
    with pytest.raises(FlowReadOnly):
        await ConversationService(broker, database=store.database).read(issue_flow.id, None, 10)
    broker.query.assert_not_awaited()
    assert not sql_one(store, "SELECT 1 FROM console_sync WHERE pending OR dirty")
    assert activity.history(issue_flow.id, issue_flow.required_attempt_id) == before


async def test_direct_task_registers_only_remote_sources_without_worker_scan(store):
    # Before PR creation there is no GitHub target; local state and worker history are independent.
    flow = store.flows.create_flow("owner/repo", None, 42, task_content="Direct")
    github = Mock(spec=GitHubApp)
    sync = ConsoleSynchronizer(github, database=store.database)
    remote = sync.store.claim()
    assert remote and remote.source == "github" and remote.issue_number is None
    await sync.sync(remote)
    assert sync.store.claim() is None
    assert ActivityStore(store.database).history(flow.id, flow.required_attempt_id)
    names = {row["source"] for row in sql_all(store, "SELECT source FROM console_sync")}
    assert names == {"github"}

    delivery = store.attempts.bind_delivery(flow.required_attempt_id, flow.initial_branch)
    delivery.pr_number, delivery.state = 17, DeliveryState.OPEN
    store.attempts.update_delivery(delivery)
    remote = sync.store.claim()
    assert remote and remote.source == "github" and remote.pr_number == 17
    await sync.sync(remote)
    names = {row["source"] for row in sql_all(store, "SELECT source FROM console_sync")}
    assert "pr.comments" in names and "pr.review_threads" in names
    assert not any(name.startswith("issue.") for name in names)
    github.installation.assert_not_called()


async def test_queued_historical_ci_is_retired_without_github_reads(store, issue_flow):
    # Old deployments may leave several leased SHA jobs for the same PR in one batch.
    delivery = store.attempts.bind_delivery(issue_flow.required_attempt_id, issue_flow.initial_branch)
    delivery.pr_number, delivery.state, delivery.head_sha = 17, DeliveryState.OPEN, "c" * 40
    store.attempts.update_delivery(delivery)
    with store.connection() as connection:
        connection.execute("UPDATE console_sync SET pending=FALSE")
        connection.execute("INSERT INTO console_sync(flow_id,source) SELECT %s,unnest(%s::text[])", (
            issue_flow.id, ["commit.check_runs:" + "a" * 40, "commit.check_runs:" + "b" * 40,
                      "commit.statuses:" + "a" * 40],
        ))
    github = Mock(spec=GitHubApp)
    sync = ConsoleSynchronizer(github, database=store.database)
    claims = [sync.store.claim() for _ in range(3)]
    for claim in claims:
        assert claim is not None
        await sync.sync(claim)

    github.installation.assert_not_called()
    rows = sql_all(store, "SELECT source,dirty FROM console_sync WHERE pending ORDER BY source")
    assert rows == [{"source": "pr.check_runs", "dirty": False}, {"source": "pr.statuses", "dirty": False}]


async def test_shutdown_during_failed_batch_waits_for_real_database_threads(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Failure starts cancellation cleanup; shutdown must not cancel that drain again.
    store.flows.create_flow("owner/repo", 7, 42)
    sync = ConsoleSynchronizer(Mock(), database=store._db)
    claim = sync.store.claim()
    assert claim is not None
    monkeypatch.setattr(sync.store, "claim", Mock(return_value=claim))
    loop = asyncio.get_running_loop()
    entered: Queue[bool] = Queue()
    started, release = asyncio.Event(), Event()
    siblings: list[asyncio.Task[None]] = []
    drained: list[bool] = []
    finished: list[Event] = []
    first = True

    def blocking(done: Event) -> None:
        try:
            with store.connection() as connection:
                connection.execute("SELECT 1")
                entered.put(True)
                if entered.qsize() == 3:
                    loop.call_soon_threadsafe(started.set)
                assert release.wait(10)
        finally:
            done.set()

    async def source(claim: SyncClaim) -> None:
        nonlocal first
        if first:
            first = False
            await started.wait()
            raise psycopg.DatabaseError("page failed")
        task = asyncio.current_task()
        assert task is not None
        siblings.append(task)
        done = Event()
        finished.append(done)
        try:
            await sync.db(lambda: blocking(done))
        finally:
            drained.append(done.is_set())

    monkeypatch.setattr(sync, "sync", source)
    run = asyncio.create_task(sync.run())
    try:
        async with asyncio.timeout(3):
            await started.wait()
            while not all(task.cancelling() for task in siblings):
                await asyncio.sleep(0)
            # Let the already-cancelled children enter db()'s thread drain first.
            await asyncio.sleep(0)
            for _ in range(2):
                run.cancel()
                await asyncio.sleep(0)
            # A source timeout can also cancel a child already draining its thread.
            for task in siblings:
                task.cancel()
            await asyncio.sleep(0)
            assert not run.done()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await run
        assert drained == [True, True, True]
    finally:
        release.set()
        if not run.done():
            run.cancel()
        await asyncio.gather(run, return_exceptions=True)
        for done in finished:
            assert await asyncio.to_thread(done.wait, 3)


@pytest.mark.parametrize("cancel", [False, True])
async def test_batch_drains_siblings_before_retry_or_shutdown(store, monkeypatch, cancel):
    # A failed page or shutdown must not leave siblings holding DB capacity.
    store.flows.create_flow("owner/repo", 7, 42)
    sync = ConsoleSynchronizer(Mock(), database=store._db)
    claim = sync.store.claim()
    assert claim is not None
    started, fail, cleaning, release = (asyncio.Event() for _ in range(4))
    children: list[asyncio.Task] = []
    claims = 0

    async def db(call):
        nonlocal claims
        claims += 1
        assert claims <= 4, "next batch started before siblings were drained"
        return claim

    async def source(claim):
        task = asyncio.current_task()
        assert task is not None
        children.append(task)
        if len(children) == 4:
            started.set()
        try:
            await fail.wait()
            if asyncio.current_task() is children[0]:
                raise psycopg.DatabaseError("page failed")
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()

    monkeypatch.setattr(sync, "db", db)
    monkeypatch.setattr(sync, "sync", source)
    run = asyncio.create_task(sync.run())
    try:
        await asyncio.wait_for(started.wait(), 3)
        if cancel:
            run.cancel()
        else:
            fail.set()
        await asyncio.wait_for(cleaning.wait(), 3)
        assert not run.done()
        release.set()
        if cancel:
            with pytest.raises(asyncio.CancelledError):
                await run
        else:
            # The first failed child can finish, but siblings must be cancelled too.
            await asyncio.wait_for(asyncio.gather(*children, return_exceptions=True), 3)
            run.cancel()
            with pytest.raises(asyncio.CancelledError):
                await run
        assert all(task.done() for task in children)
    finally:
        release.set()
        for task in [run, *children]:
            if not task.done() and not task.cancelling():
                task.cancel()
        await asyncio.gather(run, *children, return_exceptions=True)


def test_stale_claim_cannot_publish_and_rate_limit_pauses_installation(store, issue_flow):
    sync = ConsoleSyncStore(store._db)
    first = sync.claim()
    assert first and first.source == "github"
    with store._db.connection() as connection:
        connection.execute(
            "UPDATE console_sync SET claim_until=now()-interval '1 second'"
            " WHERE flow_id=%s AND source='github'",
            (issue_flow.id,),
        )
    replacement = sync.claim()
    assert replacement and replacement.claim_token != first.claim_token
    assert not sync.finish(first, [], cursor=None, more=False, limitations=[])
    sync.fail(replacement, "rate_limited", delay=600)
    store.flows.create_flow("owner/other", 8, 42)
    assert sync.claim() is None


def test_uncommitted_publication_is_not_a_reading_snapshot(store, activity, issue_flow):
    from app.github.console import Observation

    before = activity.page(issue_flow.id)
    item = Observation(
        key="external:1",
        source="issue.comments",
        kind="comment",
        occurred_at=issue_flow.created_at,
        updated_at=issue_flow.created_at,
        author="owner",
        body="committed later",
    )
    # Readers use another pooled connection while this publication remains uncommitted.
    with store._db.transaction() as tx:
        ActivityStore(tx).append(issue_flow.id, item)
        during = activity.page(issue_flow.id)
        assert during.snapshot == before.snapshot
    assert activity.page(issue_flow.id, snapshot=during.snapshot).total == before.total
    assert activity.page(issue_flow.id).total == before.total + 1
