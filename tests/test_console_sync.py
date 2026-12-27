"""Durable source recovery and active Worker history ingestion on real PostgreSQL."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from queue import Queue
from threading import Event
from time import monotonic
from typing import Literal
from unittest.mock import AsyncMock, Mock

import psycopg
import pytest
from psycopg.types.json import Jsonb

from app.contracts import conversation
from app.contracts.console import ConsoleFailure
from app.controler.console.sync import ConsoleSynchronizer
from app.controler.workers.conversation import ConversationService
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.service import FlowReadOnly
from app.domain.models import DeliveryState, JobKind
from app.github import GitHubApp
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from app.persistence.console_sync import ConsoleSyncStore, SyncClaim
from app.persistence.history_archive import HistoryWriteError, HistoryWriter
from app.persistence.store import Store
from tests.flow_fixtures import activity_record, enqueue_job, sql_all, sql_exec, sql_one
from tests.workspace_fixtures import register_worker


def session_history(flow, status="available", *, second=False, reached_end=True):
    return conversation.SessionHistory(
        attempt_id=flow.required_attempt_id,
        session_id="12345678-1234-1234-1234-123456789" + ("def" if second else "abc"),
        session_generation=0, status=status, starts_at_beginning=True, reached_end=reached_end,
    )


async def sync_worker_page(store, flow, page, cursor):
    """Recreate the synchronizer for each page so only committed checkpoints survive."""
    conversations = Mock(spec=ConversationService)
    conversations.read = AsyncMock(return_value=page)
    sync = ConsoleSynchronizer(Mock(), conversations, database=store.database)
    sql_exec(store, "UPDATE console_sync SET next_at=now()")
    claim = sync.store.claim()
    assert claim and claim.source == "worker" and claim.cursor == cursor
    await sync.handle(claim)
    conversations.read.assert_awaited_once_with(flow.id, cursor, 50)
    return next(s for s in ConsoleStore(store.database).sources(flow.id) if s.source == "worker")


def only_worker(database):
    with database.connection() as connection:
        connection.execute("UPDATE console_sync SET pending=(source='worker')")


async def test_history_only_reconnect_preserves_publication_and_cannot_read_worker(store, activity, issue_flow, service):
    # Released bindings remain historical facts; reconnect must not wake their old source scans.
    register_worker(store, "w", repo=issue_flow.repo, epoch="old")
    enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("w", "token", "old")
    service.cancel(issue_flow)
    assert store.flows.get_flow_execution(issue_flow.id).released_at is not None
    only_worker(store.database)
    sync = ConsoleSyncStore(store.database)
    claim = sync.claim()
    assert claim is not None and claim.source == "worker"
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


async def test_direct_task_registers_only_real_remote_sources_and_still_reads_worker(store):
    # Before PR creation there is no GitHub target; local state and worker history are independent.
    flow = store.flows.create_flow("owner/repo", None, 42, task_content="Direct")
    conversations = Mock(spec=ConversationService)
    conversations.read = AsyncMock(return_value=conversation.ConversationPage(flow_id=flow.id, unavailable_reason="no_worker"))
    github = Mock(spec=GitHubApp)
    sync = ConsoleSynchronizer(github, conversations, database=store.database)
    remote = sync.store.claim()
    assert remote and remote.source == "github" and remote.issue_number is None
    await sync.handle(remote)
    worker = sync.store.claim()
    assert worker and worker.source == "worker" and worker.issue_number is None
    await sync.handle(worker)
    conversations.read.assert_awaited_once_with(flow.id, None, 50)
    assert sync.store.claim() is None
    assert ActivityStore(store.database).history(flow.id, flow.required_attempt_id)
    names = {row["source"] for row in sql_all(store, "SELECT source FROM console_sync")}
    assert names == {"github", "worker"}

    delivery = store.attempts.bind_delivery(flow.required_attempt_id, flow.initial_branch)
    delivery.pr_number, delivery.state = 17, DeliveryState.OPEN
    store.attempts.update_delivery(delivery)
    remote = sync.store.claim()
    assert remote and remote.source == "github" and remote.pr_number == 17
    await sync.handle(remote)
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
    sync = ConsoleSynchronizer(github, Mock(spec=ConversationService), database=store.database)
    claims = [sync.store.claim() for _ in range(3)]
    for claim in claims:
        assert claim is not None
        await sync.handle(claim)

    github.installation.assert_not_called()
    rows = sql_all(store, "SELECT source,dirty FROM console_sync WHERE pending ORDER BY source")
    assert rows == [{"source": "pr.check_runs", "dirty": False}, {"source": "pr.statuses", "dirty": False}]


@pytest.mark.parametrize("resume_during_read", [False, True])
async def test_worker_is_actively_queried_and_eof_checkpoint_survives_refresh(
    store, activity, issue_flow, service, resume_during_read, monkeypatch, tmp_path
):
    attempt = store.attempts.get_current_attempt(issue_flow)
    assert attempt is not None
    only_worker(store._db)
    conversations = Mock(spec=ConversationService)
    item = conversation.HistoryItem(
        id="record-1",
        timestamp=(issue_flow.created_at + timedelta(days=1)).isoformat(),
        role="assistant",
        kind="message",
        # A binary/tool-derived character must not poison this page's checkpoint.
        content=conversation.ConversationContent(text="worker display body\0"),
    )
    tool = item.model_copy(
        update={
            "id": "record-2",
            "kind": "tool_call",
            "content": conversation.ConversationContent(name="shell\0", arguments="x" * 3000),
        }
    )
    result = item.model_copy(update={"id": "record-3", "content": conversation.ConversationContent(
        text='{"summary":"Done","vcs_backend_used":"git","needs_clarification":["First?","Second?"]}',
    )})
    conversations.read = AsyncMock(
        return_value=conversation.ConversationPage(
            flow_id=issue_flow.id, items=[item, tool, result], sessions=[session_history(issue_flow)],
            next_cursor="eof-checkpoint"
        )
    )
    sync = ConsoleSynchronizer(Mock(spec=GitHubApp), conversations, database=store._db, history_root=tmp_path)
    claim = sync.store.claim()
    assert claim and claim.source == "worker" and claim.attempt_id == attempt.id
    if resume_during_read:
        # A late page belongs to its Attempt, even when its timestamp is in the new round.
        control = service
        control.cancel(issue_flow)
        issue_flow = control.resume(issue_flow, expected_attempt_id=issue_flow.required_attempt_id)
        assert issue_flow.current_attempt_id != attempt.id
    await sync.handle(claim)
    conversations.read.assert_awaited_once_with(issue_flow.id, None, 50)
    activity = ActivityStore(store.database, tmp_path)
    first = activity.page(issue_flow.id)
    message = next(i for i in first.items if i.source == "worker" and i.kind == "message")
    assert message.key == f"worker:{attempt.id}:0:record-1"
    assert message.attempt_id == message.model_dump()["attempt_id"] == attempt.id
    assert activity.versions(issue_flow.id, message.key).items[0].attempt_id == attempt.id
    assert message.body == "worker display body\\u0000"
    assert message.metadata["unsupported_characters_escaped"] is True
    summary = next(i for i in first.items if i.kind == "tool_call")
    assert summary.title == "shell\\u0000"
    assert summary.body == "x" * 2000
    assert summary.body_length == 3000
    assert activity.content(issue_flow.id, summary.key, summary.version, 2000).text == "x" * 1000
    assert "_history" not in summary.metadata
    rows = sql_all(store, "SELECT body,metadata FROM console_activity WHERE source='worker'")
    assert len(rows) == 3 and all(row["body"] == "" and "_history" in row["metadata"] for row in rows)
    assert all("worker display body" not in str(row) and "x" * 100 not in str(row) for row in rows)
    ConsoleStore(store._db).request_sync(issue_flow.id)
    only_worker(store._db)
    if resume_during_read:
        # Resume dirtied the in-flight source; its repeat retains the 100ms backoff.
        due = store.now() + timedelta(milliseconds=100)
        monkeypatch.setattr(store.database, "_clock", lambda: due)
    again = sync.store.claim()
    assert again and again.cursor == "jsonl-v1:eof-checkpoint"
    assert again.attempt_id == issue_flow.current_attempt_id
    await sync.handle(again)
    conversations.read.assert_awaited_with(issue_flow.id, "eof-checkpoint", 50)
    directory = tmp_path / str(issue_flow.id)
    path = directory / f"{attempt.id}.jsonl"
    assert list(directory.iterdir()) == [path]
    records = path.read_bytes().splitlines()
    assert [conversation.HistoryItem.model_validate_json(row) for row in records] == [item, tool, result]
    assert activity.page(issue_flow.id).snapshot == first.snapshot
    [answer] = [i for i in first.items if i.key == f"worker:{attempt.id}:0:record-3"]
    assert (answer.source, answer.author) == ("worker", "assistant")
    assert answer.body == "Done\n\n待澄清：\n\n- First?\n- Second?"


@pytest.mark.parametrize("pending", [False, True])
def test_reconnect_only_enqueues_worker_history(store, issue_flow, pending):
    # A connection epoch change used to restart completed GitHub scans and dirty active ones.
    register_worker(store, "w", repo=issue_flow.repo, epoch="old")
    enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("w", "token", "old")
    sql_exec(store, 
        "UPDATE console_sync SET pending=(source='github' AND %s),dirty=false,cursor='checkpoint'",
        (pending,),
    )
    register_worker(store, "w", repo=issue_flow.repo, epoch="new")
    rows = sql_all(store, "SELECT source,pending,dirty,cursor FROM console_sync ORDER BY source")
    assert rows == [
        {"source": "github", "pending": pending, "dirty": False, "cursor": "checkpoint"},
        {"source": "worker", "pending": True, "dirty": False, "cursor": "checkpoint"},
    ]


def test_reconnect_skips_released_binding(store, issue_flow, service):
    # Cancelling leaves a historical execution row pointing at the reconnecting worker.
    register_worker(store, "w", repo=issue_flow.repo, epoch="old")
    enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("w", "token", "old")
    service.cancel(issue_flow)
    assert store.flows.get_flow_execution(issue_flow.id).released_at is not None
    sql_exec(store, "UPDATE console_sync SET pending=false,dirty=false")
    register_worker(store, "w", repo=issue_flow.repo, epoch="new")
    assert ConsoleSyncStore(store.database).claim() is None


def test_reconnect_and_publication_use_the_same_lock_order(store, issue_flow):
    # Reconnecting a bound worker enqueues sources before refreshing its execution.
    # Hold publication first, then finish while the reconnect waits on that lock.
    register_worker(store, "w", repo=issue_flow.repo, epoch="old")
    enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("w", "token", "old") is not None
    only_worker(store._db)
    sync = ConsoleSyncStore(store._db)
    claim = sync.claim()
    assert claim is not None
    backend: Queue[int] = Queue()

    def reconnect():
        with store.transaction() as tx, tx.connection() as connection:
            connection.execute("SET LOCAL statement_timeout='5s'")
            backend.put(connection.info.backend_pid)
            register_worker(tx, "w", repo=issue_flow.repo, epoch="new")

    with ThreadPoolExecutor(max_workers=1) as pool:
        with store._db.transaction() as tx, tx.connection() as connection:
            connection.execute("SET LOCAL statement_timeout='5s'")
            connection.execute(
                "SELECT flow_id FROM console_flows WHERE flow_id=%s FOR UPDATE", (issue_flow.id,)
            )
            pending = pool.submit(reconnect)
            pid = backend.get(timeout=5)
            deadline = monotonic() + 3
            while True:
                blocked = sql_one(store, 
                    "SELECT %s=ANY(pg_blocking_pids(%s)) AS blocked",
                    (connection.info.backend_pid, pid),
                )
                if blocked["blocked"]:
                    break
                assert not pending.done()
                assert monotonic() < deadline, "reconnect did not wait on publication"
                Event().wait(0.01)
            assert ConsoleSyncStore(tx).finish(claim, [], cursor="eof", more=False, limitations=[])
        pending.result(timeout=5)
    assert store.workers.list_workers()[0].connection_epoch == "new"


def test_coverage_limitations_survive_clean_pages_and_incremental_refresh(store, issue_flow):
    only_worker(store._db)
    sql_exec(store, 
        "UPDATE console_sync SET limitations=%s WHERE source='worker'",
        (Jsonb(["not_found", "worker_source_truncated"]),),
    )
    sync = ConsoleSyncStore(store._db)
    first = sync.claim()
    assert first is not None
    sync.finish(first, [], cursor="page-2", more=True, limitations=["worker_source_truncated"])
    sql_exec(store, "UPDATE console_sync SET next_at=now()")
    second = sync.claim()
    assert second is not None and second.cursor == "page-2"
    sync.finish(second, [], cursor="eof", more=False, limitations=[])
    ConsoleStore(store._db).request_sync(issue_flow.id)
    only_worker(store._db)
    third = sync.claim()
    assert third is not None and third.cursor == "eof"
    sync.finish(third, [], cursor="eof", more=False, limitations=[])
    worker = next(s for s in ConsoleStore(store._db).sources(issue_flow.id) if s.source == "worker")
    assert worker.status == "partial"
    assert worker.limitations == ["worker_source_truncated"]


@pytest.mark.parametrize("disconnect", [False, True])
def test_worker_freshness_and_current_error_are_separate_from_session_coverage(
    store: Store, issue_flow, monkeypatch: pytest.MonkeyPatch, disconnect: bool
) -> None:
    # Incremental reads leave old sessions untouched; their coverage must not hide
    # a newer successful read or the current connection failure.
    now = issue_flow.created_at + timedelta(hours=1)
    monkeypatch.setattr(store._db, "_clock", lambda: now)
    only_worker(store._db)
    sync = ConsoleSyncStore(store._db)
    for cursor, more, page in [
        ("second", True, session_history(issue_flow)),
        ("eof", False, session_history(issue_flow, "unsupported", second=True)),
    ]:
        claim = sync.claim()
        assert claim and claim.source == "worker" and claim.cursor == (None if more else "second")
        assert sync.finish(claim, [], cursor=cursor, more=more, limitations=[], sessions=[page])
        if more:
            now += timedelta(minutes=1)
    console = ConsoleStore(store._db)
    if disconnect:
        console.request_sync(issue_flow.id)
        only_worker(store._db)
        claim = sync.claim()
        assert claim is not None and claim.source == "worker"
        sync.fail(claim, "worker_unavailable", delay=None)

    source = next(source for source in console.sources(issue_flow.id) if source.source == "worker")
    assert source.status == ("unavailable" if disconnect else "partial")
    assert source.reason == ("worker_unavailable" if disconnect else "unsupported")
    assert source.last_success_at == now


@pytest.mark.parametrize("reason", ["no_worker", "no_session"])
async def test_worker_availability_recovers_without_a_permanent_coverage_gap(
    store: Store, issue_flow, reason: Literal["no_worker", "no_session"]
) -> None:
    # Startup without an assignment/session is temporary, unlike truncated history.
    only_worker(store._db)
    conversations = Mock(spec=ConversationService)
    conversations.read = AsyncMock(
        side_effect=[
            conversation.ConversationPage(flow_id=issue_flow.id, unavailable_reason=reason),
            conversation.ConversationPage(flow_id=issue_flow.id, next_cursor="eof"),
        ]
    )
    sync = ConsoleSynchronizer(Mock(), conversations, database=store._db)
    claim = sync.store.claim()
    assert claim is not None
    await sync.handle(claim)
    before = next(s for s in ConsoleStore(store._db).sources(issue_flow.id) if s.source == "worker")
    assert before.status == "unavailable" and before.reason == reason
    assert before.limitations == [] and before.last_success_at is None
    ConsoleStore(store._db).request_sync(issue_flow.id)
    only_worker(store._db)
    claim = sync.store.claim()
    assert claim is not None
    await sync.handle(claim)
    after = next(s for s in ConsoleStore(store._db).sources(issue_flow.id) if s.source == "worker")
    assert after.status == "available" and after.reason is None
    assert after.limitations == [] and after.last_success_at is not None


@pytest.mark.parametrize("status", ["not_found", "unsupported", "worker_unavailable", "history_unavailable"])
async def test_missing_session_recovers_only_after_that_session_is_reread(
    store: Store, issue_flow, service, status: Literal["not_found", "unsupported", "worker_unavailable", "history_unavailable"]
) -> None:
    # A clean later session must not hide an earlier missing one, including after restart.
    register_worker(store, "old", repo=issue_flow.repo, epoch="first")
    enqueue_job(store, issue_flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("old", "first-job", "first")
    control = service
    control.cancel(issue_flow)
    reopened = control.resume(issue_flow, expected_attempt_id=issue_flow.required_attempt_id)
    register_worker(store, "new", repo=issue_flow.repo, epoch="second")
    assert JobSchedulingService(store.database).assign_job("new", "second-job", "second")
    only_worker(store._db)
    sql_exec(store, "UPDATE console_sync SET dirty=FALSE")
    first = session_history(issue_flow, status, reached_end=status in ("not_found", "unsupported"))
    tail = conversation.ConversationPage(flow_id=issue_flow.id, sessions=[session_history(reopened, second=True)], next_cursor="eof")

    async def scan(session):
        start = conversation.ConversationPage(flow_id=issue_flow.id, sessions=[session], has_more=True, next_cursor="second")
        await sync_worker_page(store, issue_flow, start, None)
        return await sync_worker_page(store, issue_flow, tail, "second")

    source = await scan(first)
    assert source.status == "partial" and source.reason == status
    if status == "worker_unavailable":
        # Only the current owner's reconnect can wake a flow with a historical gap.
        sync = ConsoleSyncStore(store.database)
        assert sync.claim() is None
        register_worker(store, "old", repo=issue_flow.repo, epoch="back")
        assert sync.claim() is None
        register_worker(store, "new", repo=issue_flow.repo, epoch="back")
    else:
        ConsoleStore(store.database).request_sync(issue_flow.id)
        only_worker(store.database)
    source = await scan(session_history(issue_flow))
    assert source.status == "available" and source.reason is None
    assert source.limitations == []
    checkpoint = sql_one(store, 
        "SELECT cursor FROM console_sync WHERE flow_id=%s AND source='worker'",
        (issue_flow.id,),
    )
    assert checkpoint is not None and checkpoint["cursor"] == "eof"


async def test_session_gap_survives_clean_pages_until_complete_clean_rescan(store: Store, issue_flow) -> None:
    # Page-local unsupported must survive clean continuation/EOF, even across restart.
    console = ConsoleStore(store._db)
    unsupported = session_history(issue_flow, "unsupported", reached_end=False)
    clean = session_history(issue_flow, reached_end=False)
    unsupported_start = conversation.ConversationPage(flow_id=issue_flow.id, sessions=[unsupported], next_cursor="middle", has_more=True)
    clean_restart = unsupported_start.model_copy(update={"sessions": [clean]})
    clean_tail = conversation.ConversationPage(
        flow_id=issue_flow.id, next_cursor="eof",
        sessions=[session_history(issue_flow).model_copy(update={"starts_at_beginning": False})],
    )

    async def read_page(page, *, expected_cursor):
        only_worker(store.database)
        return await sync_worker_page(store, issue_flow, page, expected_cursor)

    # A clean final page must preserve the unsupported first page's gap.
    source = await read_page(unsupported_start, expected_cursor=None)
    assert source.status == "pending" and source.reason == "unsupported"
    source = await read_page(clean_tail, expected_cursor="middle")
    assert source.status == "partial" and source.reason == "unsupported"

    # A persisted incremental checkpoint from before gap recovery was added.
    console.request_sync(issue_flow.id)
    sql_exec(store, 
        "UPDATE console_sync SET cursor='eof' WHERE flow_id=%s AND source='worker'",
        (issue_flow.id,),
    )
    source = await read_page(clean_tail, expected_cursor="eof")
    assert source.status == "partial" and source.reason == "unsupported"

    # The next refresh must rewind, and repair coverage only after the clean scan ends.
    console.request_sync(issue_flow.id)
    source = await read_page(clean_restart, expected_cursor=None)
    assert source.status == "pending" and source.reason == "unsupported"
    source = await read_page(clean_tail, expected_cursor="middle")
    assert source.status == "available" and source.reason is None

    # Once repaired, the next refresh keeps its incremental EOF checkpoint.
    console.request_sync(issue_flow.id)
    source = await read_page(clean_tail, expected_cursor="eof")
    assert source.status == "available" and source.reason is None


@pytest.mark.parametrize("legacy", ["no_worker", "no_session", "not_found", "unsupported"])
async def test_legacy_availability_limitations_force_a_fresh_scan_and_clear(
    store: Store, issue_flow, legacy: str
) -> None:
    only_worker(store._db)
    sql_exec(store, 
        "UPDATE console_sync SET cursor='old-eof',limitations=%s WHERE source='worker'",
        (Jsonb([legacy]),),
    )
    page = conversation.ConversationPage(flow_id=issue_flow.id, next_cursor="new-eof", sessions=[session_history(issue_flow)])
    source = await sync_worker_page(store, issue_flow, page, None)
    assert source.status == "available" and source.reason is None
    assert source.limitations == []


async def test_shutdown_during_failed_batch_waits_for_real_database_threads(
    store: Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Failure starts cancellation cleanup; shutdown must not cancel that drain again.
    store.flows.create_flow("owner/repo", 7, 42)
    sync = ConsoleSynchronizer(Mock(), Mock(), database=store._db)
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

    monkeypatch.setattr(sync, "handle", source)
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
    sync = ConsoleSynchronizer(Mock(), Mock(), database=store._db)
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
    monkeypatch.setattr(sync, "handle", source)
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


def test_stale_claim_cannot_publish_and_rate_limit_pauses_installation_not_worker(store, issue_flow):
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
    worker = sync.claim()
    assert worker and worker.source == "worker"
    sync.finish(worker, [], cursor=None, more=False, limitations=[])
    worker = sync.claim()
    assert worker and worker.source == "worker"
    sync.finish(worker, [], cursor=None, more=False, limitations=[])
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


async def test_history_write_failure_preserves_checkpoint_and_replays_old_summary(store, issue_flow, tmp_path):
    only_worker(store.database)
    sql_exec(store, "UPDATE console_sync SET cursor='old-summary' WHERE source='worker'")
    session = session_history(issue_flow)
    page = conversation.ConversationPage(
        flow_id=issue_flow.id, sessions=[session], next_cursor="end",
        items=[conversation.HistoryItem(
            id="first", role="assistant", kind="message", content=conversation.ConversationContent(text="saved"),
        )],
    )
    conversations = Mock(spec=ConversationService)
    conversations.read = AsyncMock(return_value=page)
    legacy = f"worker:{session.attempt_id}:0:{session.session_id}"
    sql_exec(store, "INSERT INTO console_sync(flow_id,source,pending,status) VALUES(%s,%s,FALSE,'available')",
             (issue_flow.id, legacy))
    root = tmp_path / "history"
    root.touch()
    sync = ConsoleSynchronizer(Mock(), conversations, database=store.database, history_root=root)
    claim = sync.store.claim()
    assert claim and claim.cursor == "old-summary"
    await sync.handle(claim)
    conversations.read.assert_awaited_once_with(issue_flow.id, None, 50)
    assert sql_one(store, "SELECT pending,cursor,reason FROM console_sync WHERE source='worker'") == {
        "pending": True, "cursor": "old-summary", "reason": "history_write_failed",
    }

    assert sql_one(store, "SELECT source FROM console_sync WHERE source=%s", (legacy,))
    root.unlink()
    sql_exec(store, "UPDATE console_sync SET next_at=now()")
    retry = sync.store.claim()
    assert retry and retry.claim_token != claim.claim_token
    await sync.handle(claim)  # The old owner must not create a file.
    assert not root.exists()
    await sync.handle(retry)
    path = root / str(issue_flow.id) / f"{session.attempt_id}.jsonl"
    assert sql_all(store, "SELECT source,cursor FROM console_sync WHERE source LIKE 'worker:%'") == [
        {"source": f"worker:{session.attempt_id}", "cursor": str(path.stat().st_size)},
    ]
    assert sql_one(store, "SELECT pending,cursor FROM console_sync WHERE source='worker'") == {
        "pending": False, "cursor": "jsonl-v1:end",
    }


def test_attempt_archive_requires_complete_local_prefix_for_continuation(tmp_path):
    writer = HistoryWriter(tmp_path, 3, 7, None)
    assert writer.flush() == "0"
    path = tmp_path / "3" / "7.jsonl"
    assert path.read_bytes() == b""
    record = conversation.HistoryItem(
        id="recorded:1", role="assistant", kind="message",
        content=conversation.ConversationContent(text="第一行\n第二行"),
    )
    writer.add(record)
    end = writer.flush()
    assert end == str(path.stat().st_size)
    assert len(path.read_bytes().splitlines()) == 1
    assert conversation.HistoryItem.model_validate_json(path.read_bytes()).id == "recorded:1"
    path.write_bytes(b"short")
    with pytest.raises(HistoryWriteError):
        HistoryWriter(tmp_path, 3, 7, end).flush()
    assert path.read_bytes() == b"short"
    path.unlink()
    with pytest.raises(HistoryWriteError):
        HistoryWriter(tmp_path, 3, 7, end).flush()
    assert not path.exists()


async def test_worker_body_versions_use_immutable_jsonl_ranges(store, issue_flow, tmp_path):
    flow_id = issue_flow.id
    session = session_history(issue_flow)
    conversations = Mock(spec=ConversationService)
    sync = ConsoleSynchronizer(Mock(), conversations, database=store.database, history_root=tmp_path)
    reader = ActivityStore(store.database, tmp_path)

    async def publish(text):
        only_worker(store.database)
        sql_exec(store, "UPDATE console_sync SET next_at=now(),cursor=NULL WHERE source='worker'")
        claim = sync.store.claim()
        assert claim and claim.source == "worker"
        record = conversation.HistoryItem(
            id=f"{session.session_id}:recorded:1", role="assistant", kind="message",
            content=conversation.ConversationContent(text=text),
        )
        conversations.read = AsyncMock(return_value=conversation.ConversationPage(
            flow_id=flow_id, sessions=[session], items=[record], next_cursor="tail",
        ))
        await sync.handle(claim)

    original = "甲🙂" * 1100
    await publish(original)
    first = reader.page(flow_id)
    old = first.items[0]
    assert old.body == original[:2000] and old.body_length == 2200
    await publish("修正")
    changed = reader.page(flow_id, since=first.snapshot)
    assert changed.changes == {"edited": 1}
    current = changed.items[0]
    assert current.previous_version == old.version
    assert reader.versions(flow_id, old.key).items == [old, current]
    assert reader.page(flow_id, snapshot=first.snapshot).items == first.items
    assert reader.content(flow_id, old.key, old.version, 1999, 10).text == original[1999:2009]
    patch = reader.content(flow_id, old.key, current.version, 0, compare=True)
    assert f"-{original}" in patch.text and "+修正" in patch.text
    await publish("修正")
    path = tmp_path / str(flow_id) / f"{session.attempt_id}.jsonl"
    assert len(path.read_bytes().splitlines()) == 2
    data = path.read_bytes()
    path.write_bytes(data.replace("修正".encode(), "错误".encode()))
    with pytest.raises(ConsoleFailure, match="history_unavailable"):
        reader.content(flow_id, old.key, current.version, 0)
    assert reader.page(flow_id, snapshot=first.snapshot).items == first.items
    path.unlink()
    with pytest.raises(ConsoleFailure, match="history_unavailable"):
        reader.page(flow_id)


def test_inline_worker_migration_preserves_snapshot_and_reuses_existing_lines(store, issue_flow, tmp_path):
    flow_id, attempt_id = issue_flow.id, issue_flow.required_attempt_id
    reader = ActivityStore(store.database, tmp_path)
    sync = ConsoleSyncStore(store.database)
    for key in ("first", "second"):
        # Model an existing pre-index row, bypassing the new public write guard.
        reader._append(flow_id, activity_record(
            issue_flow, f"worker:{key}", "worker", "message", "assistant",
            body=key, attempt_id=attempt_id, metadata={"record_id": key, "session_generation": 0, "session_id": "old"},
        ))
    before = reader.page(flow_id)
    writer = HistoryWriter(tmp_path, flow_id, attempt_id, None)
    writer.add(conversation.HistoryItem(
        id="first", role="assistant", kind="message", content=conversation.ConversationContent(text="first"),
    ))
    sql_exec(store, "INSERT INTO console_sync(flow_id,source,cursor,pending) VALUES(%s,%s,%s,FALSE)",
             (flow_id, f"worker:{attempt_id}:0:old", writer.flush()))
    assert sync.legacy_attempts() == [(flow_id, attempt_id)]
    broken = tmp_path / "broken"
    broken.touch()
    with pytest.raises(HistoryWriteError):
        sync.migrate_attempt(broken, flow_id, attempt_id)
    assert reader.page(flow_id) == before
    sync.migrate_attempt(tmp_path, flow_id, attempt_id)
    assert not sync.legacy_attempts()
    assert reader.page(flow_id) == before
    assert len(writer.path.read_bytes().splitlines()) == 2
    assert not sql_one(store, "SELECT 1 FROM console_activity WHERE source='worker' AND body<>''")
    assert sql_all(store, "SELECT source FROM console_sync WHERE source LIKE 'worker:%'") == [
        {"source": f"worker:{attempt_id}"},
    ]
    sql_exec(store, "DELETE FROM console_sync WHERE source LIKE 'worker:%'")
    with pytest.raises(HistoryWriteError):
        sync.migrate_attempt(tmp_path, flow_id, attempt_id)
    assert reader.page(flow_id) == before


def test_migration_does_not_guess_between_tool_versions_with_same_preview(tmp_path):
    writer = HistoryWriter(tmp_path, 3, 7, None)
    preview = "x" * 2000
    for suffix in ("first", "second"):
        writer.add(conversation.HistoryItem(
            id="tool", role="tool", kind="tool_result",
            content=conversation.ConversationContent(text=preview + suffix),
        ))
    assert HistoryWriter(tmp_path, 3, 7, writer.flush()).existing() == {}


async def test_unified_archive_reads_latest_slots_without_worker(store, issue_flow, tmp_path):
    from app.contracts.protocol.tools import FlowHistoryQuery, ForkFlow
    from app.controler.workers.flow.fork_history import select_history
    from app.controler.workers.history import AttemptIdentity, HistorySource
    from app.domain.models import FlowExecution

    flow_id = issue_flow.id
    session = session_history(issue_flow)
    attempt = store.attempts.get_current_attempt(issue_flow)
    attempt.codex_session_id = session.session_id
    store.attempts.update_attempt(attempt)
    broker = AsyncMock()
    service = ConversationService(broker, database=store.database, history_root=tmp_path)
    source = HistorySource(
        1, FlowExecution(flow_id=flow_id, worker_id="offline", workspace="x", generation=1),
        AttemptIdentity(attempt.id, session.session_id, 0),
    )
    link = "/api/files/" + "a" * 32

    def record(index, text, kind="message", role="assistant"):
        return conversation.HistoryItem(
            id=f"{session.session_id}:recorded:{index}", role=role, kind=kind,
            call_id="private" if kind != "message" else None,
            content=conversation.ConversationContent(text=text),
        )

    async def publish(items):
        only_worker(store.database)
        sql_exec(store, "UPDATE console_sync SET next_at=now(),dirty=FALSE WHERE source='worker'")
        responses = Mock()
        responses.read = AsyncMock(return_value=conversation.ConversationPage(
            flow_id=flow_id, sessions=[session], items=items, next_cursor="tail",
        ))
        sync = ConsoleSynchronizer(Mock(), responses, database=store.database, history_root=tmp_path)
        claim = sync.store.claim()
        assert claim
        await sync.handle(claim)

    await publish([
        record(1, "old"), record(2, "secret", "tool_call"), record(3, "secret", "tool_result", "tool"),
        record(4, "hidden", role="system"), record(5, "last"),
    ])
    await publish([record(1, "updated " + link)])
    assert service.activity.page(flow_id).total == 5

    async def read(cursor=None):
        return await service.read_flow_history(FlowHistoryQuery(flow_id=flow_id, limit=2, cursor=cursor), lambda: source)

    tail = await read()
    assert tail.older_cursor and tail.next_cursor
    assert tail.items[0].status == "completed" and tail.items[1].text == "last"
    older = await read(tail.older_cursor)
    assert older.items[0].text == "updated " + "*" * len(link)
    assert older.items[1].ref == tail.items[0].ref
    assert (await read(tail.next_cursor)).status == "no_updates"
    prefix = await select_history(service, ForkFlow(flow_id=flow_id, through_item_id=record(5, "").id), attempt.id)
    assert isinstance(prefix, str) and "updated" in prefix and "last" in prefix
    assert all(value not in prefix for value in ("old", "private", "secret", "hidden", link))
    broker.query.assert_not_awaited()

    # Re-check the caller after archive I/O just as for live responses.
    revoked = Mock(side_effect=[source, conversation.ConversationFailure("cursor_invalid")])
    with pytest.raises(conversation.ConversationFailure, match="cursor_invalid"):
        await service.read_flow_history(FlowHistoryQuery(flow_id=flow_id), revoked)
    assert revoked.call_count == 2
    await publish([record(6, "new")])
    delta = await read(tail.next_cursor)
    assert [item.text for item in delta.items] == ["new"]
    await publish([record(1, "edited")])
    service.sync_history = AsyncMock(side_effect=AssertionError("stale cursor must not start a new sync"))
    with pytest.raises(conversation.ConversationFailure, match="cursor_invalid"):
        await read(tail.next_cursor)
    service.sync_history = None
    (tmp_path / str(flow_id) / f"{attempt.id}.jsonl").unlink()
    assert (await read()).status == "history_unavailable"
    broker.query.assert_not_awaited()
    only_worker(store.database)
    broker.query.side_effect = conversation.ConversationFailure("worker_unavailable")
    assert (await read()).status == "history_unavailable"
    broker.query.assert_not_awaited()


async def test_mcp_and_fork_require_committed_history_after_demand_sync(store, issue_flow, tmp_path):
    from app.contracts.protocol.tools import FlowHistoryQuery
    from app.controler.workers.history import AttemptIdentity, HistorySource
    from app.domain.models import FlowExecution

    session = session_history(issue_flow)
    attempt = store.attempts.get_current_attempt(issue_flow)
    attempt.codex_session_id = session.session_id
    store.attempts.update_attempt(attempt)
    flow_id = issue_flow.id
    source = HistorySource(
        1, FlowExecution(flow_id=flow_id, worker_id="worker", workspace="x", generation=1),
        AttemptIdentity(attempt.id, session.session_id, 0),
    )
    root = tmp_path / "history"
    root.touch()  # Worker returned a page, but the synchronizer cannot commit it.
    broker = AsyncMock()
    service = ConversationService(broker, database=store.database, history_root=root)
    ingestion = Mock()
    ingestion.read = AsyncMock(return_value=conversation.ConversationPage(
        flow_id=flow_id, sessions=[session], next_cursor="tail",
        items=[conversation.HistoryItem(
            id=f"{session.session_id}:recorded:1", role="assistant", kind="message",
            content=conversation.ConversationContent(text="committed only"),
        )],
    ))
    sync = ConsoleSynchronizer(Mock(), ingestion, database=store.database, history_root=root)
    service.sync_history = sync.sync_history

    async def read():
        return await service.read_flow_history(FlowHistoryQuery(flow_id=flow_id), lambda: source)

    assert (await read()).status == "history_unavailable"
    with pytest.raises(conversation.ConversationFailure, match="history_unavailable"):
        await anext(service.iter_items(attempt.id))
    assert service.activity.page(flow_id).total == 0
    assert ingestion.read.await_count == 2

    root.unlink()
    assert (await read()).items[0].text == "committed only"
    assert (await anext(service.iter_items(attempt.id))).content.text == "committed only"
    assert service.activity.page(flow_id).items[0].body == "committed only"
    assert ingestion.read.await_count == 3
    broker.query.assert_not_awaited()
