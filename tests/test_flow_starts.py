"""First-start admission through the actual delegation, archive and assignment stores."""

import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.contracts.protocol.tools import CreateFlow, SendCodingCommand
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.creation import FlowService
from app.controler.workflow.scheduler import FlowSchedulingService, select_starts
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, JobKind
from app.github import GitHubError, GitHubErrorKind, Repository
from app.persistence.console import ConsoleStore
from app.persistence.flows import InvalidDependency
from scripts.remove_flow_start_check import migrate
from tests.flow_fixtures import apply_flow_event, sql_exec, sql_one
from tests.github import RecordingGitHub
from tests.test_flow_archive_activity import MERGE, merge_payload
from tests.test_flow_search import flow_route


def make_pr(store, flow, number):
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, f"flow/{flow.id}", base_branch="main")
    delivery.pr_number, delivery.state = number, DeliveryState.OPEN
    store.attempts.update_delivery(delivery)
    return MERGE.model_copy(update={"number": number, "merge_commit_sha": f"{number:040x}"})


@pytest.fixture
def delegation(store, prepared_initial, server_runtime):
    parent, _, _, request, _ = prepared_initial
    github = RecordingGitHub(refs={})
    runtime = server_runtime(github=github)

    async def create(name, *dependencies):
        call = flow_route(store, runtime, request.arguments.job_id)
        reply = await call(command=CreateFlow(task_content=name, base_branch="main", depends_on=list(dependencies)))
        assert reply.error is None
        return store.flows.get_flow(reply.flow_id)

    return parent, create, flow_route(store, runtime, request.arguments.job_id), runtime, github


async def test_parallel_children_and_verified_first_start(store, delegation, monkeypatch):
    parent, create, call, runtime, github = delegation
    now = runtime.database.now()
    monkeypatch.setattr(runtime.database, "_clock", lambda: now)
    b, c = await asyncio.gather(create("dates"), create("timezone"))
    d = await create("combined", b.id, c.id)
    assert sql_one(store, "SELECT depends_on,pg_typeof(depends_on)::text AS kind FROM flows WHERE id=%s", (d.id,)) == {
        "depends_on": [str(b.id), str(c.id)], "kind": "text[]",
    }
    assert d.depends_on == [b.id, c.id] and b.depends_on == c.depends_on == []
    assert not store.database.scalar("SELECT to_regclass('flow_start_dependencies')")
    console = runtime.console_store
    children = console.detail(parent.id).child_flow_ids
    assert sorted(children[:2]) == sorted([b.id, c.id]) and children[2:] == [d.id]
    for child in (b, c):
        initial, = store.jobs.list_jobs(child.id)
        assert initial.kind is JobKind.INITIAL
    item = next(item for item in (await call(str(d.id))).page.items if item.id == d.id)
    assert item.phase == "queued" and item.depends_on == item.start_wait.pending == [b.id, c.id]
    assert not store.jobs.list_jobs(d.id) and not store.flows.get_flow_execution(d.id)
    assert console.detail(d.id).action == "waiting_dependencies"
    assert not runtime.service.retry(d)
    with pytest.raises(ValueError, match="start dependencies"):
        runtime.service.finish(d, reason=ArchiveReason.SUCCEEDED, summary="early", expected_attempt_id=d.required_attempt_id)

    await call(command=SendCodingCommand(flow_id=d.id, instruction="Also test UTC"))
    pr_b, pr_c = make_pr(store, b, 11), make_pr(store, c, 12)
    before = console.detail(d.id).state_version
    runtime.service.on_merged(c, "merge-c", merge_payload(c, pr_c))
    assert console.detail(d.id).start_wait.pending == [b.id]
    instruction, = store.jobs.list_jobs(d.id)
    assert instruction.payload["awaiting_turn"]
    apply_flow_event(store, b, FlowEvent.RESULT_FAILED)
    wait = console.detail(d.id).start_wait
    assert wait.blocked[0].reason == "execution_blocked"
    assert next(i for i in (await call(str(d.id))).page.items if i.id == d.id).start_wait == wait
    assert next(i for i in console.flows().items if i.id == d.id).start_wait == wait
    apply_flow_event(store, b, FlowEvent.RETRY_REQUESTED)
    assert console.detail(d.id).start_wait.pending == [b.id]
    assert console.detail(d.id).state_version == before
    runtime.service.on_merged(b, "merge-b", merge_payload(b, pr_b))
    now += timedelta(minutes=1)
    await runtime.flow_scheduler.schedule_once()
    assert console.detail(d.id).start_wait.baseline.reason == "branch_missing"
    assert not store.assignments.workspace_demand("worker-a", "epoch")
    github.refs["main"] = pr_b.merge_commit_sha
    compare = AsyncMock(return_value=False)
    monkeypatch.setattr(Repository, "compare_commits", compare)
    now += timedelta(minutes=1)
    await runtime.flow_scheduler.schedule_once()
    wait = console.detail(d.id).start_wait
    assert wait.baseline.missing_flow_ids == [c.id]
    assert next(i for i in (await call(str(d.id))).page.items if i.id == d.id).start_wait == wait
    assert next(i for i in console.flows().items if i.id == d.id).start_wait == wait
    restarted = FlowSchedulingService(runtime.database, github)
    fresh = ConsoleStore(runtime.database, baseline_wait=restarted.baseline_wait)
    assert fresh.detail(d.id).start_wait.baseline.reason == "checking"
    assert console.detail(d.id).state_version == before
    compare.assert_awaited_once_with(pr_c.merge_commit_sha, pr_b.merge_commit_sha)
    assert not store.flows.get_flow_execution(d.id)

    compare.side_effect = GitHubError(GitHubErrorKind.RATE_LIMITED, "compare_commits", retry_after="50")
    now += timedelta(minutes=1)
    await runtime.flow_scheduler.schedule_once()
    assert console.detail(d.id).start_wait.baseline.reason == "verification_unavailable"

    now += timedelta(seconds=35)
    await runtime.flow_scheduler.schedule_once()
    assert compare.await_count == 2

    # Two controllers read the same pending start after restart, without another webhook.
    barrier = asyncio.Barrier(2)

    async def both_observed(base, head):
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return True

    compare.side_effect = both_observed
    now += timedelta(minutes=1)
    assert console.detail(d.id).start_wait.baseline.reason == "checking"
    await asyncio.gather(restarted.schedule_once(), runtime.flow_scheduler.schedule_once())
    assert compare.await_count == 4
    await restarted.schedule_once()
    assert console.detail(d.id).start_wait is None
    initial, = [job for job in store.jobs.list_jobs(d.id) if job.kind is JobKind.INITIAL]
    assert initial.payload["workspace_init"]["base_sha"] == pr_b.merge_commit_sha
    runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
    await runtime.flow_scheduler.schedule_once()
    assert len(store.jobs.list_jobs(d.id)) == 2
    runtime.service.cancel(d)
    runtime.service.resume(d, expected_attempt_id=d.required_attempt_id)
    assert len([job for job in store.jobs.list_jobs(d.id) if job.kind is JobKind.INITIAL]) == 2


async def test_cancel_resume_and_late_merge_during_verification(store, delegation, monkeypatch):
    _, create, _, runtime, github = delegation
    b = await create("upstream")
    merge = make_pr(store, b, 19)
    runtime.service.cancel(b)
    d = await create("downstream", b.id)
    console = ConsoleStore(store.database)
    assert console.detail(d.id).start_wait.blocked[0].reason == "abandoned"
    runtime.service.on_merged(b, "correct", merge_payload(b, merge))
    github.refs["main"] = "f" * 40

    async def cancel_while_comparing(repo, base, head):
        runtime.service.cancel(d)
        assert console.detail(d.id).start_wait is None
        runtime.service.resume(d, expected_attempt_id=d.required_attempt_id)
        return True

    monkeypatch.setattr(Repository, "compare_commits", cancel_while_comparing)
    await runtime.flow_scheduler.schedule_once()
    assert not store.jobs.list_jobs(d.id)
    assert console.detail(d.id).start_wait.baseline.reason == "checking"
    monkeypatch.setattr(Repository, "compare_commits", AsyncMock(return_value=True))
    await runtime.flow_scheduler.schedule_once()
    initial, = store.jobs.list_jobs(d.id)
    assert initial.attempt_id != d.required_attempt_id


async def test_old_attempt_cannot_release_and_enqueue_rollback_is_recoverable(store, delegation, monkeypatch):
    _, create, _, runtime, _ = delegation
    b = await create("upstream")
    merge = make_pr(store, b, 24)
    runtime.service.cancel(b)
    resumed = runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
    runtime.service.on_merged(b, "old", merge_payload(b, merge))
    d = await create("dependent", b.id)
    console = ConsoleStore(store.database)
    assert console.detail(d.id).start_wait.pending == [b.id]
    runtime.service.finish(resumed, reason=ArchiveReason.SUCCEEDED, summary="conclusion",
                           expected_attempt_id=resumed.required_attempt_id)
    e = await create("already done", b.id)
    with monkeypatch.context() as patch:
        def interrupt(*args, **kwargs):
            raise RuntimeError("before enqueue")
        patch.setattr(AttemptService, "enqueue_initial", interrupt)
        await runtime.flow_scheduler.schedule_once()
    assert all(console.detail(flow.id).start_wait for flow in (d, e))
    await runtime.flow_scheduler.schedule_once()
    for flow in (d, e):
        initial, = store.jobs.list_jobs(flow.id)
        assert initial.kind is JobKind.INITIAL and "base_sha" not in initial.payload["workspace_init"]


async def test_upstream_reopen_during_remote_read_invalidates_start(store, delegation, monkeypatch):
    _, create, _, runtime, github = delegation
    b = await create("upstream")
    merge = make_pr(store, b, 43)
    runtime.service.on_merged(b, "merge-b", merge_payload(b, merge))
    other = await create("no PR")
    runtime.service.finish(other, reason=ArchiveReason.SUCCEEDED, summary="done",
                           expected_attempt_id=other.required_attempt_id)
    d = await create("downstream", b.id, other.id)
    console = runtime.console_store
    await runtime.flow_scheduler.schedule_once()
    assert console.detail(d.id).start_wait.baseline.reason == "branch_missing"
    # A new attempt invalidates the backoff even when the required merge SHA is unchanged.
    resumed = runtime.service.resume(other, expected_attempt_id=other.required_attempt_id)
    assert console.detail(d.id).start_wait.pending == [other.id]
    runtime.service.finish(resumed, reason=ArchiveReason.SUCCEEDED, summary="again",
                           expected_attempt_id=resumed.required_attempt_id)
    assert console.detail(d.id).start_wait.baseline.reason == "checking"
    github.refs["main"] = "c" * 40

    async def change_dependencies(repo, base, head):
        sql_exec(store, "UPDATE flows SET depends_on=ARRAY[%s] WHERE id=%s", (str(b.id), d.id))
        return True

    monkeypatch.setattr(Repository, "compare_commits", change_dependencies)
    await runtime.flow_scheduler.schedule_once()
    assert not store.jobs.list_jobs(d.id)
    assert console.detail(d.id).depends_on == [b.id]

    async def reopen(repo, base, head):
        runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
        return True

    monkeypatch.setattr(Repository, "compare_commits", reopen)
    await runtime.flow_scheduler.schedule_once()
    assert console.detail(d.id).start_wait.pending == [b.id]
    await runtime.flow_scheduler.schedule_once()
    assert not store.jobs.list_jobs(d.id)


async def test_invalid_edges_leave_no_child_or_attempt(store, delegation):
    parent, create, call, runtime, _ = delegation
    for ids in ([1, 1], [True], [0], [-1], [2**63], [1.0], ["1"], [parent.id, "2"]):
        with pytest.raises(ValidationError):
            CreateFlow(task_content="invalid", depends_on=ids)
        with pytest.raises(InvalidDependency):
            FlowService(store.database).create_flow(parent.repo, None, parent.installation_id,
                                                    task_content="invalid", depends_on=ids)
    foreign = store.flows.create_flow("different/repo", 1, 42)
    other = store.flows.create_flow(parent.repo, 2, 43)
    old = store.flows.create_flow(parent.repo, 3, 42)
    runtime.service.cancel(old)
    sql_exec(store, "UPDATE flows SET history_only=true WHERE id=%s", (old.id,))
    for target in (foreign.id, other.id, old.id, old.id + 1, old.id + 4, old.id + 6):
        result = await call(command=CreateFlow(task_content="invalid", depends_on=[parent.id, target]))
        assert result.error == "invalid_dependency"
    assert not store.database.exists("SELECT FROM flows WHERE task_content='invalid'")
    assert store.flows.get_flow(parent.id).child_flow_ids == [parent.id]
    store.flows.set_child_flow_ids(parent.id, [parent.id, old.id])
    child = await create("valid")
    assert store.flows.get_flow(parent.id).child_flow_ids == [old.id, child.id]
    other_parent = store.flows.create_flow(parent.repo, 4, parent.installation_id)
    dependent = await create("other parent", other_parent.id)
    assert ConsoleStore(store.database).detail(dependent.id).start_wait.pending == [other_parent.id]


async def test_topological_frontier_beyond_blocked_prefix(store, delegation, monkeypatch):
    parent, create, _, runtime, _ = delegation
    for n in range(32):
        await create(f"waiting {n}", parent.id)
    # The page, including shared upstream evidence, has a fixed query count.
    with monkeypatch.context() as patch:
        database = type(runtime.database)
        query = database._query
        reads = []

        def record(db, statement, *args, **kwargs):
            reads.append(statement)
            return query(db, statement, *args, **kwargs)

        patch.setattr(database, "_query", record)
        one = runtime.console_store.flows(limit=1)
        single_reads = len(reads)
        reads.clear()
        many = runtime.console_store.flows(limit=32)
        assert len(reads) == single_reads
        assert one.counts == many.counts and one.has_more and many.has_more
        assert len(many.items) == 32 and all(item.start_wait.pending == [parent.id] for item in many.items)
    b, c = await create("dates"), await create("timezone")
    d, f = await create("combined", b.id, c.id), await create("dates only", b.id)
    g = await create("join", d.id, f.id)
    for upstream in (c, b):
        runtime.service.finish(upstream, reason=ArchiveReason.SUCCEEDED, summary="done",
                               expected_attempt_id=upstream.required_attempt_id)
    nodes = runtime.flow_scheduler.starts.snapshot()
    for graph in (nodes, dict(reversed(nodes.items()))):
        assert {node.flow.id for node in select_starts(graph)} == {d.id, f.id}
    await runtime.flow_scheduler.schedule_once()
    for flow in (d, f):
        initial, = store.jobs.list_jobs(flow.id)
        assert initial.kind is JobKind.INITIAL
    assert not store.jobs.list_jobs(g.id)
    assert ConsoleStore(store.database).detail(g.id).start_wait.pending == [d.id, f.id]


async def test_cycle_blocks_only_affected_component(store, delegation):
    _, create, _, runtime, _ = delegation
    b = await create("done")
    runtime.service.finish(b, reason=ArchiveReason.SUCCEEDED, summary="done", expected_attempt_id=b.required_attempt_id)
    x = await create("cycle entry", b.id)
    y = await create("cycle exit", x.id)
    z = await create("affected", y.id)
    other = await create("independent", b.id)
    missing = await create("lost upstream", b.id)
    absent = missing.id + 1
    sql_exec(store, "UPDATE flows SET depends_on=array_append(depends_on,%s) WHERE id=%s", (str(absent), missing.id))
    detail = runtime.console_store.detail(missing.id)
    assert detail.depends_on == [b.id, absent]
    block, = detail.start_wait.blocked
    assert block.flow_id == absent and block.reason == "unavailable"
    sql_exec(store, "UPDATE flows SET depends_on=array_append(depends_on,%s) WHERE id=%s", (str(y.id), x.id))
    for flow, upstream in ((x, y), (y, x), (z, y)):
        assert not store.jobs.list_jobs(flow.id)
        wait = ConsoleStore(store.database).detail(flow.id).start_wait
        assert not wait.pending
        block, = wait.blocked
        assert block.flow_id == upstream.id and block.reason == "unavailable"
    await runtime.flow_scheduler.schedule_once()
    assert all(not store.jobs.list_jobs(flow.id) for flow in (x, y, z, missing))
    initial, = store.jobs.list_jobs(other.id)
    assert initial.kind is JobKind.INITIAL


@pytest.mark.parametrize("legacy", ["edges", "wait", "deadline"])
async def test_offline_upgrade_ignores_old_deadlines_and_preserves_release(store, delegation, legacy):
    parent, create, _, runtime, github = delegation
    b = await create("done")
    runtime.service.finish(b, reason=ArchiveReason.SUCCEEDED, summary="done", expected_attempt_id=b.required_attempt_id)
    z = await create("released", b.id)
    await runtime.flow_scheduler.schedule_once()
    initial, = store.jobs.list_jobs(z.id)
    x, y = await create("ready", b.id), await create("pending", b.id, parent.id)
    sql_exec(store, "CREATE TABLE flow_start_dependencies AS"
                    " SELECT f.id AS flow_id, d.id::bigint AS upstream_flow_id, d.pos AS position"
                    " FROM flows f, unnest(f.depends_on) WITH ORDINALITY d(id,pos) ORDER BY d.pos DESC")
    sql_exec(store, "CREATE INDEX ix_start_upstream ON flow_start_dependencies(upstream_flow_id)")
    with pytest.raises(ValueError, match="offline"):
        store.init_db()
    with store.database.connection() as conn, conn.transaction(force_rollback=True):
        conn.execute("UPDATE flows SET depends_on='{}' WHERE id=%s", (y.id,))
        with pytest.raises(ValueError, match="disagree"):
            migrate(conn)
        assert conn.execute("SELECT FROM flow_start_dependencies").fetchone() is not None
    sql_exec(store, "CREATE OR REPLACE FUNCTION console_refresh(identity bigint, baseline boolean DEFAULT false)"
                    " RETURNS void AS $$ BEGIN PERFORM flow_id FROM flow_start_dependencies; END; $$ LANGUAGE plpgsql")
    sql_exec(store, "ALTER TABLE flows DROP COLUMN depends_on")
    if legacy != "edges":
        sql_exec(store, "ALTER TABLE flows ADD COLUMN start_wait JSONB")
        sql_exec(store, "UPDATE console_flows SET facts=facts || jsonb_build_object("
                        "'start_wait','{}'::jsonb,'action','waiting_dependencies') WHERE flow_id=%s", (y.id,))
    if legacy == "deadline":
        sql_exec(store, "ALTER TABLE flows ADD COLUMN start_check_at TIMESTAMPTZ")
        sql_exec(store, "CREATE INDEX ix_start_due ON flows(start_check_at,id)")
        sql_exec(store, "UPDATE flows SET start_check_at='infinity' WHERE id=%s", (x.id,))
        sql_exec(store, "UPDATE flows SET start_check_at='-infinity' WHERE id=%s", (y.id,))
    with store.database.connection() as conn, conn.transaction(force_rollback=True):
        conn.execute("UPDATE flow_start_dependencies SET position=1 WHERE flow_id=%s", (y.id,))
        with pytest.raises(ValueError, match="Ambiguous"):
            migrate(conn)
    count = store.database.scalar("SELECT count(*) FROM console_activity")
    with store.database.connection() as conn:
        migrate(conn)
        migrate(conn)
    assert store.database.scalar("SELECT count(*) FROM console_activity") == count
    assert not store.database.scalar("SELECT to_regclass('flow_start_dependencies')")
    assert not store.database.scalar("SELECT to_regclass('ix_start_upstream')")
    assert store.database.scalar("SELECT depends_on FROM flows WHERE id=%s", (y.id,)) == [str(b.id), str(parent.id)]
    assert store.flows.get_flow(b.id).depends_on == []
    assert store.flows.get_flow(z.id).depends_on == [b.id]
    assert runtime.console_store.detail(y.id).depends_on == [b.id, parent.id]
    sql_exec(store, "SELECT console_refresh(%s)", (y.id,))
    assert not store.database.exists(
        "SELECT FROM console_flows WHERE facts ? 'start_wait' OR facts->>'action'='waiting_dependencies'"
    )
    store.init_db()
    assert not store.database.exists(
        "SELECT FROM pg_attribute WHERE attrelid='flows'::regclass AND attname IN ('start_wait','start_check_at')"
        " AND NOT attisdropped"
    )
    assert sql_one(store, "SELECT to_regclass('ix_start_due') AS idx")["idx"] is None
    before = sql_one(store, "SELECT xmin FROM flows WHERE id=%s", (y.id,))
    service = FlowSchedulingService(runtime.database, github)
    await service.schedule_once()
    await service.schedule_once()
    assert len(store.jobs.list_jobs(x.id)) == 1
    assert not store.jobs.list_jobs(y.id)
    assert ConsoleStore(store.database).detail(y.id).start_wait.pending == [parent.id]
    assert sql_one(store, "SELECT xmin FROM flows WHERE id=%s", (y.id,)) == before
    assert [job.id for job in store.jobs.list_jobs(z.id)] == [initial.id]


@pytest.mark.parametrize("trigger", ["commit", "reconnect", "timeout"])
async def test_notification_during_schedule_triggers_next_snapshot(store, delegation, monkeypatch, trigger):
    _, create, _, runtime, _ = delegation
    b = await create("upstream")
    d = await create("dependent", b.id)
    service = runtime.flow_scheduler
    listener = runtime.database.listener
    first, resume, released = asyncio.Event(), asyncio.Event(), asyncio.Event()
    notified = asyncio.Event()
    schedule = service.schedule_once

    def on_detail(flow_id):
        if flow_id == b.id:
            notified.set()

    async def round_with_pause():
        await schedule()
        if not first.is_set():
            first.set()
            await resume.wait()
        elif store.jobs.list_jobs(d.id):
            released.set()

    monkeypatch.setattr(service, "schedule_once", round_with_pause)
    async with asyncio.timeout(5), asyncio.TaskGroup() as group:
        listen = group.create_task(listener.run(on_detail, notified.set, lambda: None))
        await listener.first_listen.wait()
        runner = group.create_task(service.run(0.05 if trigger == "timeout" else 3600))
        await first.wait()
        if trigger != "commit":
            # Commit in the LISTEN gap. A reconnect or the periodic scan must recover it.
            listen.cancel()
            await asyncio.gather(listen, return_exceptions=True)
        runtime.service.finish(b, reason=ArchiveReason.SUCCEEDED, summary="done", expected_attempt_id=b.required_attempt_id)
        if trigger == "reconnect":
            listen = group.create_task(listener.run(on_detail, notified.set, lambda: None))
        if trigger != "timeout":
            await notified.wait()
        resume.set()
        await released.wait()
        runner.cancel()
        listen.cancel()
    initial, = store.jobs.list_jobs(d.id)
    assert initial.kind is JobKind.INITIAL
