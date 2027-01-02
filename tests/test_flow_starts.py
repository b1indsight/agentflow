"""First-start admission through the actual delegation, archive and assignment stores."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from time import monotonic
from unittest.mock import AsyncMock, patch

import pytest
from pydantic import ValidationError

from app.contracts.protocol.tools import CreateFlow, SendCodingCommand
from app.controler.github_sync import pull_requests
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.creation import FlowService
from app.controler.workflow.scheduler import FlowSchedulingService
from app.controler.workflow.service import ControlService
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, JobKind
from app.github import GitHubError, GitHubErrorKind, Repository
from app.github.webhooks import normalize_webhook
from app.persistence.console import ConsoleStore
from app.persistence.flows import FlowStore, InvalidDependency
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
    assert len({parent.trace_id, b.trace_id, c.trace_id, d.trace_id}) == 4
    assert sql_one(store, "SELECT depends_on,pg_typeof(depends_on)::text AS kind FROM flows WHERE id=%s", (d.id,)) == {
        "depends_on": [str(b.id), str(c.id)], "kind": "text[]",
    }
    assert d.depends_on == [b.id, c.id] and b.depends_on == c.depends_on == []
    console = runtime.console_store
    children = console.detail(parent.id).child_flow_ids
    assert sorted(children[:2]) == sorted([b.id, c.id]) and children[2:] == [d.id]
    for child in (b, c):
        initial, = store.jobs.list_jobs(child.id)
        assert initial.kind is JobKind.INITIAL
    item = next(item for item in (await call(str(d.id))).page.items if item.id == d.id)
    assert item.scheduling is None
    assert item.phase == "queued" and item.depends_on == item.start_wait.pending == [b.id, c.id]
    assert not store.jobs.list_jobs(d.id) and not store.flows.get_flow_execution(d.id)
    assert console.detail(d.id).action == "waiting_dependencies"
    store.flows.set_quota(4)
    assert store.flows.quota() == (4, 4)
    assert not runtime.service.retry(d)
    with pytest.raises(ValueError, match="start dependencies"):
        runtime.service.finish(d, reason=ArchiveReason.SUCCEEDED, summary="early", expected_attempt_id=d.required_attempt_id)

    await call(command=SendCodingCommand(flow_id=d.id, instruction="Also test UTC"))
    pr_b, pr_c = make_pr(store, b, 11), make_pr(store, c, 12)
    before = console.detail(d.id).state_version
    with runtime.database.read_snapshot() as tx:
        # MCP authorization already established the snapshot before the upstream commit.
        assert store.flows.using(tx).get_flow(c.id).archive_reason is None
        runtime.service.on_merged(c, normalize_webhook("pull_request", "merge-c", merge_payload(c, pr_c)))
        page = console.using(tx).flows()
        assert next(i for i in page.items if i.id == d.id).start_wait.pending == [b.id, c.id]
    standalone = ConsoleStore(store.database)
    detail = standalone.detail(d.id)
    assert detail.action == "waiting_dependencies" and detail.start_wait.pending == [b.id]
    assert next(i for i in standalone.flows().items if i.id == d.id).start_wait == detail.start_wait
    assert console.detail(d.id).start_wait == detail.start_wait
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
    runtime.service.on_merged(b, normalize_webhook("pull_request", "merge-b", merge_payload(b, pr_b)))
    now += timedelta(minutes=1)
    await runtime.flow_scheduler.schedule_once()
    assert console.detail(d.id).start_wait.baseline.reason == "branch_missing"
    assert not store.assignments.workspace_demand("worker-a", "epoch")
    github.refs["main"] = pr_b.merge_commit_sha
    compare = AsyncMock(return_value=False)
    monkeypatch.setattr(Repository, "compare_commits", compare)
    now += timedelta(minutes=1)
    assert console.detail(d.id).start_wait.baseline.reason == "checking"
    await runtime.flow_scheduler.schedule_once()
    wait = console.detail(d.id).start_wait
    assert wait.baseline.missing_flow_ids == [c.id]
    assert next(i for i in (await call(str(d.id))).page.items if i.id == d.id).start_wait == wait
    assert next(i for i in console.flows().items if i.id == d.id).start_wait == wait
    restarted = FlowSchedulingService(runtime.database, github)
    fresh = ConsoleStore(runtime.database)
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

    store.flows.set_quota(2)
    assert store.flows.quota() == (2, 2)
    compare.side_effect = both_observed
    now += timedelta(minutes=1)
    assert console.detail(d.id).start_wait.baseline.reason == "checking"
    await asyncio.gather(restarted.schedule_once(), runtime.flow_scheduler.schedule_once())
    assert compare.await_count == 4
    await restarted.schedule_once()
    assert console.detail(d.id).start_wait is None
    admitted = next(i for i in (await call(str(d.id))).page.items if i.id == d.id)
    assert admitted.scheduling is not None and admitted.scheduling == console.detail(d.id).scheduling
    initial, = [job for job in store.jobs.list_jobs(d.id) if job.kind is JobKind.INITIAL]
    assert initial.payload["workspace_init"]["base_sha"] == pr_b.merge_commit_sha
    assert initial.payload["turn"]["source"] == f"flow:{parent.id}"
    assert initial.payload["turn"]["source_attempt_id"] == parent.required_attempt_id
    store.flows.set_quota(4)
    runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
    await runtime.flow_scheduler.schedule_once()
    assert len(store.jobs.list_jobs(d.id)) == 2
    runtime.service.cancel(d)
    resumed = runtime.service.resume(d, expected_attempt_id=d.required_attempt_id)
    detail = console.detail(d.id)
    assert detail.depends_on == [b.id, c.id] and detail.start_wait is None
    await restarted.schedule_once()
    assert "turn" not in store.jobs.latest_initial(resumed.required_attempt_id).payload
    assert sorted(job.attempt_id for job in store.jobs.list_jobs(d.id) if job.kind is JobKind.INITIAL) == [
        d.required_attempt_id, resumed.required_attempt_id,
    ]


async def test_cancel_resume_and_late_merge_during_verification(store, delegation, monkeypatch):
    _, create, _, runtime, github = delegation
    b = await create("upstream")
    merge = make_pr(store, b, 19)
    runtime.service.cancel(b)
    d = await create("downstream", b.id)
    runtime.service.cancel(b)  # Repeating the old request must not sweep in a later dependency.
    console = runtime.console_store
    assert console.detail(d.id).start_wait.blocked[0].reason == "abandoned"
    runtime.service.on_merged(b, normalize_webhook("pull_request", "correct", merge_payload(b, merge)))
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
    assert "turn" in initial.payload


async def test_old_attempt_cannot_release_and_enqueue_rollback_is_recoverable(store, delegation, monkeypatch):
    _, create, _, runtime, _ = delegation
    b = await create("upstream")
    merge = make_pr(store, b, 24)
    runtime.service.cancel(b)
    resumed = runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
    runtime.service.on_merged(b, normalize_webhook("pull_request", "old", merge_payload(b, merge)))
    d = await create("dependent", b.id)
    console = runtime.console_store
    assert console.detail(d.id).start_wait.pending == [b.id]
    runtime.service.finish(resumed, reason=ArchiveReason.SUCCEEDED, summary="conclusion",
                           expected_attempt_id=resumed.required_attempt_id)
    e = await create("already done", b.id)
    with monkeypatch.context() as patch:
        enqueue = AttemptService.enqueue_initial

        def interrupt(*args, **kwargs):
            enqueue(*args, **kwargs)
            raise RuntimeError("after enqueue, before commit")

        patch.setattr(AttemptService, "enqueue_initial", interrupt)
        await runtime.flow_scheduler.schedule_once()
    assert all(not store.jobs.list_jobs(flow.id) and console.detail(flow.id).start_wait for flow in (d, e))
    await runtime.flow_scheduler.schedule_once()
    for flow in (d, e):
        initial, = store.jobs.list_jobs(flow.id)
        assert console.detail(flow.id).start_wait is None
        assert initial.kind is JobKind.INITIAL and "base_sha" not in initial.payload["workspace_init"]


async def test_upstream_reopen_during_remote_read_invalidates_start(store, delegation, monkeypatch):
    _, create, _, runtime, github = delegation
    b = await create("upstream")
    merge = make_pr(store, b, 43)
    runtime.service.on_merged(b, normalize_webhook("pull_request", "merge-b", merge_payload(b, merge)))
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


async def test_failed_child_link_rolls_back_last_slot(store, delegation, monkeypatch):
    parent, create, call, _, _ = delegation
    store.flows.set_quota(2)
    link = FlowStore.set_child_flow_ids

    def fail_after_link(self, flow_id, children):
        link(self, flow_id, children)
        raise RuntimeError("parent write interrupted")

    with monkeypatch.context() as patch:
        patch.setattr(FlowStore, "set_child_flow_ids", fail_after_link)
        with pytest.raises(RuntimeError, match="parent write interrupted"):
            await create("rolled back")
    assert store.flows.quota() == (1, 2)
    assert store.flows.get_flow(parent.id).child_flow_ids == [parent.id]
    assert not store.database.exists("SELECT FROM attempts WHERE flow_id<>%s", (parent.id,))
    assert not store.database.exists("SELECT FROM jobs WHERE flow_id<>%s", (parent.id,))
    child = await create("last slot", parent.id)
    assert not store.jobs.list_jobs(child.id)
    refused = await call(command=CreateFlow(task_content="overflow", depends_on=[parent.id]))
    assert refused.error == "flow_quota_exceeded" and refused.flow_id is None
    assert store.flows.get_flow(parent.id).child_flow_ids == [child.id]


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
    assert runtime.console_store.detail(dependent.id).start_wait.pending == [other_parent.id]


async def test_topological_frontier_beyond_blocked_prefix(store, delegation, monkeypatch):
    parent, create, call, runtime, github = delegation
    store.flows.set_quota(40)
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
    runtime.service.finish(c, reason=ArchiveReason.SUCCEEDED, summary="done", expected_attempt_id=c.required_attempt_id)
    merge = make_pr(store, b, 52)
    runtime.service.on_merged(b, normalize_webhook("pull_request", "merge-b", merge_payload(b, merge)))
    github.refs["main"] = merge.merge_commit_sha
    queries = runtime.console_store
    before = len(github.resource_calls)
    for _ in range(2):
        page = {item.id: item.start_wait for item in queries.flows().items}
        for flow in (d, f, g):
            item = next(i for i in (await call(str(flow.id))).page.items if i.id == flow.id)
            assert item.start_wait == page[flow.id] == queries.detail(flow.id).start_wait
            assert not store.jobs.list_jobs(flow.id)
        assert page[d.id].baseline.reason == page[f.id].baseline.reason == "checking"
        assert page[g.id].pending == [d.id, f.id]
    assert len(github.resource_calls) == before
    single = ConsoleStore(store.database).flows(limit=1)
    assert [item.id for item in single.items] == [g.id]
    assert single.items[0].start_wait.pending == [d.id, f.id]
    with runtime.database.read_snapshot() as tx:
        nodes = runtime.flow_scheduler.snapshot(tx)
    for graph in (nodes, dict(reversed(nodes.items()))):
        assert {node.flow.id for node in runtime.flow_scheduler.select_starts(graph)} == {d.id, f.id}
    await runtime.flow_scheduler.schedule_once()
    for flow in (d, f):
        initial, = store.jobs.list_jobs(flow.id)
        assert queries.detail(flow.id).start_wait is None
        assert initial.kind is JobKind.INITIAL
    assert not store.jobs.list_jobs(g.id)
    assert runtime.console_store.detail(g.id).start_wait.pending == [d.id, f.id]


async def test_cycle_blocks_only_affected_component(store, delegation):
    _, create, _, runtime, _ = delegation
    b = await create("done")
    runtime.service.finish(b, reason=ArchiveReason.SUCCEEDED, summary="done", expected_attempt_id=b.required_attempt_id)
    x = await create("cycle entry", b.id)
    y = await create("cycle exit", x.id)
    other = await create("independent", b.id)
    missing = await create("lost upstream", b.id)
    z = await create("affected", y.id)
    absent = z.id + 1
    sql_exec(store, "UPDATE flows SET depends_on=array_append(depends_on,%s) WHERE id=%s", (str(absent), missing.id))
    detail = runtime.console_store.detail(missing.id)
    assert detail.depends_on == [b.id, absent]
    block, = detail.start_wait.blocked
    assert block.flow_id == absent and block.reason == "unavailable"
    sql_exec(store, "UPDATE flows SET depends_on=array_append(depends_on,%s) WHERE id=%s", (str(y.id), x.id))
    standalone = ConsoleStore(store.database)
    page = standalone.flows(limit=1)
    assert [item.id for item in page.items] == [z.id]
    assert page.items[0].start_wait == standalone.detail(z.id).start_wait
    for flow, upstream in ((x, y), (y, x), (z, y)):
        assert not store.jobs.list_jobs(flow.id)
        wait = standalone.detail(flow.id).start_wait
        assert not wait.pending
        block, = wait.blocked
        assert block.flow_id == upstream.id and block.reason == "unavailable"
    await runtime.flow_scheduler.schedule_once()
    assert all(not store.jobs.list_jobs(flow.id) for flow in (x, y, z, missing))
    initial, = store.jobs.list_jobs(other.id)
    assert initial.kind is JobKind.INITIAL


async def test_restart_uses_initial_history_across_attempts(store, delegation):
    parent, create, call, runtime, github = delegation
    b = await create("upstream")
    x = await create("reopened before admission", b.id)
    y = await create("pending", b.id, parent.id)
    await call(command=SendCodingCommand(flow_id=x.id, instruction="Include UTC"))
    instruction, = store.jobs.list_jobs(x.id)
    assert instruction.payload["awaiting_turn"]
    runtime.service.cancel(x)
    resumed = runtime.service.resume(x, expected_attempt_id=x.required_attempt_id)
    console = runtime.console_store
    assert console.detail(x.id).start_wait.pending == [b.id]
    assert not any(job.kind is JobKind.INITIAL for job in store.jobs.list_jobs(x.id))

    z = await create("admitted", b.id)
    runtime.service.finish(b, reason=ArchiveReason.SUCCEEDED, summary="done", expected_attempt_id=b.required_attempt_id)
    await runtime.flow_scheduler.schedule_once()
    initial, = store.jobs.list_jobs(z.id)
    assert initial.kind is JobKind.INITIAL
    assert [job.attempt_id for job in store.jobs.list_jobs(x.id) if job.kind is JobKind.INITIAL] == [
        resumed.required_attempt_id,
    ]
    ready = await create("ready at restart", b.id)
    before = sql_one(store, "SELECT xmin FROM flows WHERE id=%s", (y.id,))
    service = FlowSchedulingService(runtime.database, github)
    await service.schedule_once()
    await service.schedule_once()
    assert [job.kind for job in store.jobs.list_jobs(ready.id)] == [JobKind.INITIAL]
    assert not store.jobs.list_jobs(y.id)
    assert console.detail(y.id).depends_on == [b.id, parent.id]
    assert console.detail(y.id).start_wait.pending == [parent.id]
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


async def test_cancel_existing_dependency_chain(store, delegation):
    # A later scan of abandoned roots would miss this chain after immediate resume
    # and would incorrectly retire the new dependency created after cancellation.
    _, create, call, runtime, _ = delegation
    a = await create("Export dates")
    b = await create("Check date format", a.id)
    c = await create("Publish report", b.id)
    detail = runtime.console_store.detail
    assert detail(b.id).start_wait.pending == [a.id]
    assert detail(c.id).start_wait.pending == [b.id]
    used, _ = store.flows.quota()
    runtime.service.cancel(a)
    for flow, upstream in ((b, a), (c, b)):
        row = detail(flow.id)
        assert row.lifecycle == "archived" and row.archive_reason == "abandoned"
        assert f"#{upstream.id}" in row.archive_summary and f"root #{a.id}" in row.archive_summary
        assert row.start_wait is None and row.action != "waiting_dependencies"
        assert not store.jobs.list_jobs(flow.id) and not store.flows.get_flow_execution(flow.id)
        item = next(i for i in (await call(str(flow.id))).page.items if i.id == flow.id)
        assert item.phase == "archived" and item.start_wait is None and item.depends_on == [upstream.id]
    assert store.flows.quota()[0] == used - 3
    d = await create("Check timezone", a.id)
    # Neither an archived root nor a command for its old Attempt should lock new waiters.
    with patch.object(FlowStore, "cancellation_waiters") as lock_scope:
        runtime.service.cancel(a)
        assert detail(d.id).start_wait.blocked[0].reason == "abandoned"
        resumed = runtime.service.resume(a, expected_attempt_id=a.required_attempt_id)
        with pytest.raises(ValueError, match="no longer current"):
            runtime.service.cancel(a)
        lock_scope.assert_not_called()
    await runtime.flow_scheduler.schedule_once()
    assert detail(d.id).start_wait.pending == [a.id]
    runtime.service.finish(resumed, reason=ArchiveReason.SUCCEEDED, summary="done",
                           expected_attempt_id=resumed.required_attempt_id)
    await runtime.flow_scheduler.schedule_once()
    assert store.jobs.list_jobs(d.id)
    assert all(detail(f.id).lifecycle == "archived" for f in (b, c))
    runtime.service.resume(c, expected_attempt_id=c.required_attempt_id)
    assert detail(c.id).start_wait.blocked[0].flow_id == b.id
    runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
    assert detail(c.id).start_wait.pending == [b.id]


async def test_cancel_diamond_is_atomic_across_parents(store, delegation, monkeypatch):
    parent, create, call, runtime, _ = delegation
    a = await create("source")
    b = await create("left", a.id)
    c = await create("right", a.id)
    x = await create("other source")
    independent = await create("independent", x.id)
    # This direct task has no parent and shares only dependency edges with the children.
    d = FlowService(runtime.database).create_flow(
        a.repo, None, a.installation_id, task_content="join", depends_on=[c.id, x.id, b.id],
    )
    await call(command=SendCodingCommand(flow_id=d.id, instruction="Include UTC"))
    notified = []
    monkeypatch.setattr(runtime.service, "notify_flow_state", lambda flow: notified.append(flow.id))
    archive = FlowStore.archive_attempt

    def interrupt(self, flow, delivery):
        archive(self, flow, delivery)
        if flow.id == d.id:
            raise RuntimeError("interrupted join")

    used = store.flows.quota()
    with monkeypatch.context() as patch:
        patch.setattr(FlowStore, "archive_attempt", interrupt)
        with pytest.raises(RuntimeError, match="interrupted join"):
            runtime.service.cancel(a)
    assert not notified and store.flows.quota() == used
    detail = runtime.console_store.detail
    assert all(detail(f.id).archive_reason is None for f in (a, b, c, d))
    runtime.service.finish(a, reason=ArchiveReason.ABANDONED, summary="Stopped from console",
                           expected_attempt_id=a.required_attempt_id)
    runtime.service.cancel(a)
    assert sorted(notified) == sorted(f.id for f in (a, b, c, d))
    assert detail(a.id).archive_summary == "Stopped from console"
    assert f"#{b.id}, #{c.id}" in detail(d.id).archive_summary
    assert all(detail(f.id).archive_reason is None for f in (parent, x, independent))
    assert detail(independent.id).start_wait.pending == [x.id]
    await FlowSchedulingService(runtime.database, runtime.flow_scheduler.github).schedule_once()
    instruction, = store.jobs.list_jobs(d.id)
    assert instruction.state == "failed" and not store.flows.get_flow_execution(d.id)


async def test_unmerged_close_does_not_cancel_existing_waiter(store, delegation, monkeypatch):
    _, create, _, runtime, _ = delegation
    a = await create("source")
    b = await create("waiting", a.id)
    merge = make_pr(store, a, 51)
    from tests.sync_fixtures import status

    async def closed(repo, number):
        assert number == 51
        return status(a, number=number, merged=False, merged_at=None, merge_commit_sha=None)

    monkeypatch.setattr(pull_requests, "read_pull_request", closed)
    store.reconcile.hint(a.id)
    service = pull_requests.PullRequestService(runtime.github, runtime.service, database=runtime.database)
    await service.handle(store.reconcile.get(a.id))
    detail = runtime.console_store.detail
    assert detail(a.id).archive_reason == "abandoned"
    assert detail(a.id).cancellation.outcome == "closed"
    assert runtime.service.cancel(a).disposition == "already_finished"
    assert detail(b.id).start_wait.blocked[0].flow_id == a.id
    runtime.service.resume(a, expected_attempt_id=a.required_attempt_id)
    runtime.service.on_merged(a, normalize_webhook("pull_request", "late", merge_payload(a, merge)))
    assert detail(b.id).start_wait.pending == [a.id]


async def wait_for_blocked_transaction(store, pid, pending):
    deadline = monotonic() + 5
    while not store.database.exists(
        "SELECT FROM pg_stat_activity WHERE %s=ANY(pg_blocking_pids(pid))", (pid,),
    ):
        assert not pending.done() and monotonic() < deadline
        await asyncio.sleep(0.01)


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("waiter_first", [True, False])
async def test_dependency_waiter_and_cancel_commit_order(store, delegation, waiter_first, resume):
    _, create, _, runtime, _ = delegation
    a = await create("source")
    b = await create("intermediate", a.id)
    if resume:
        archived = await create("last", b.id)
        runtime.service.cancel(archived)

    def add_waiter(db):
        if resume:
            return ControlService(database=db).resume(archived, expected_attempt_id=archived.required_attempt_id)
        return FlowService(db).create_flow(a.repo, None, a.installation_id, task_content="last", depends_on=[b.id])

    # Keep the first transaction uncommitted so the other connection cannot
    # decide from an incomplete graph. Observe the actual lock wait before commit.
    with ThreadPoolExecutor(max_workers=1) as pool:
        with runtime.database.transaction() as tx:
            pid = tx.scalar("SELECT pg_backend_pid()")
            if waiter_first:
                c = add_waiter(tx)
                pending = pool.submit(runtime.service.cancel, a)
            else:
                ControlService(database=tx, after_commit=[]).cancel(a)
                pending = pool.submit(add_waiter, runtime.database)
            await wait_for_blocked_transaction(store, pid, pending)
        result = pending.result(timeout=5)
    waiter = c if waiter_first else result
    row = runtime.console_store.detail(waiter.id)
    assert row.current_attempt_id == waiter.required_attempt_id
    if waiter_first:
        assert row.archive_reason == "abandoned" and row.start_wait is None
    else:
        assert row.start_wait.blocked[0].flow_id == b.id


async def test_delegation_waits_for_graph_before_locking_caller(store, delegation):
    parent, create, _, runtime, _ = delegation
    a = await create("source")
    # Cancellation must be able to lock the caller while delegated creation
    # waits for the graph. Taking these locks in reverse order can deadlock.
    with runtime.database.transaction() as tx:
        tx.lock_start_graph(a.repo, a.installation_id, exclusive=True)
        pending = asyncio.create_task(create("waiter", a.id))
        await wait_for_blocked_transaction(store, tx.scalar("SELECT pg_backend_pid()"), pending)
        assert tx.scalar("SELECT id FROM flows WHERE id=%s FOR NO KEY UPDATE NOWAIT", (parent.id,)) == parent.id
    waiter = await pending
    assert runtime.console_store.detail(waiter.id).start_wait.pending == [a.id]


@pytest.mark.parametrize("release_first", [True, False])
async def test_cancel_during_first_start_verification(store, delegation, monkeypatch, release_first):
    _, create, _, runtime, github = delegation
    a = await create("source")
    merge = make_pr(store, a, 52)
    runtime.service.on_merged(a, normalize_webhook("pull_request", "merged", merge_payload(a, merge)))
    b = await create("candidate", a.id)
    c = await create("next", b.id)
    github.refs["main"] = "a" * 40

    def cancel_new_attempt():
        resumed = runtime.service.resume(a, expected_attempt_id=a.required_attempt_id)
        runtime.service.cancel(resumed)

    async def compare(repo, base, head):
        if not release_first:
            cancel_new_attempt()
        return True

    monkeypatch.setattr(Repository, "compare_commits", compare)
    await runtime.flow_scheduler.schedule_once()
    detail = runtime.console_store.detail
    if release_first:
        cancel_new_attempt()
        assert len(store.jobs.list_jobs(b.id)) == 1 and detail(b.id).archive_reason is None
        assert detail(c.id).start_wait.pending == [b.id]
    else:
        assert all(detail(f.id).archive_reason == "abandoned" for f in (b, c))
        assert not store.jobs.list_jobs(b.id)


async def test_cancellation_cannot_miss_edges_in_stale_snapshot(store, delegation):
    _, create, _, _, _ = delegation
    a = await create("source")
    with store.database.transaction() as tx:
        tx.exec("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        assert FlowStore(tx).get_flow(a.id)
        b = await create("added after snapshot", a.id)
        with pytest.raises(RuntimeError, match="READ COMMITTED"):
            ControlService(database=tx).cancel(a)
    assert store.flows.get_flow(a.id).archive_reason is None
    assert store.flows.get_flow(b.id).archive_reason is None


@pytest.mark.parametrize("use_current_attempt", [False, True])
async def test_cancel_rejects_stale_archived_snapshot_before_replay_check(store, delegation, use_current_attempt):
    # An archived snapshot can hide a concurrent reopen, making the old command
    # look like a replay and the new command look stale.
    _, create, _, runtime, _ = delegation
    original = await create("source")
    runtime.service.cancel(original)
    with store.database.transaction() as tx:
        tx.exec("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        assert FlowStore(tx).get_flow(original.id).archive_reason == "abandoned"
        current = runtime.service.resume(original, expected_attempt_id=original.required_attempt_id)
        with pytest.raises(RuntimeError, match="READ COMMITTED"):
            ControlService(database=tx).cancel(current if use_current_attempt else original)
    assert store.flows.get_flow(original.id) == current


async def test_cancel_stops_at_archived_flow_and_follows_other_paths(store, delegation):
    _, create, _, runtime, _ = delegation
    a = await create("source")
    b = await create("middle", a.id)
    runtime.service.cancel(b)
    c = await create("only via middle", b.id)
    d = await create("also direct", b.id, a.id)
    runtime.service.cancel(a)
    detail = runtime.console_store.detail
    assert detail(b.id).archive_summary == "Explicitly abandoned"
    assert detail(c.id).start_wait.blocked[0].flow_id == b.id
    assert detail(d.id).archive_reason == "abandoned"


async def test_concurrent_roots_cancel_shared_waiter_once(store, delegation, monkeypatch):
    _, create, _, runtime, _ = delegation
    a = await create("first")
    b = await create("second")
    join = await create("join", a.id, b.id)
    notified = []
    monkeypatch.setattr(runtime.service, "notify_flow_state", lambda flow: notified.append(flow.id))
    await asyncio.gather(*(asyncio.to_thread(runtime.service.cancel, root) for root in (a, b)))
    assert sorted(notified) == [a.id, b.id, join.id]
    assert runtime.console_store.detail(join.id).archive_reason == "abandoned"


async def test_archive_tree_rechecks_creator_after_lock_wait(store, delegation):
    # A dependency-free fork only takes its creator's workflow lock. The old preview
    # must not silently abandon it or leave it behind after archiving its creator.
    parent, create, _, runtime, _ = delegation
    child = await create("creator")
    preview = runtime.service.preview_archive_tree(parent.id, parent.required_attempt_id)
    with ThreadPoolExecutor(max_workers=1) as pool:
        with runtime.database.transaction() as tx:
            pid = tx.scalar("SELECT pg_backend_pid()")
            tx.lock_workflow(child.id)
            new = FlowService(tx).create_flow(parent.repo, None, parent.installation_id, task_content="new")
            FlowStore(tx).set_child_flow_ids(child.id, [new.id])
            pending = pool.submit(
                runtime.service.finish, parent, reason=ArchiveReason.ABANDONED, summary="",
                expected_attempt_id=parent.required_attempt_id, descendant_scope=preview.fingerprint(),
            )
            await wait_for_blocked_transaction(store, pid, pending)
        with pytest.raises(ValueError, match="scope changed"):
            pending.result(timeout=5)
    assert all(store.flows.get_flow(f.id).archive_reason is None for f in (parent, child, new))


async def test_tree_archive_preserves_merged_child_and_external_waiter(store, delegation):
    parent, create, _, runtime, _ = delegation
    child = await create("delivered")
    external = FlowService(store.database).create_flow(
        parent.repo, None, parent.installation_id, task_content="other", depends_on=[child.id],
    )
    merge = make_pr(store, child, 88)
    service = runtime.service
    old = service.preview_archive_tree(parent.id, parent.required_attempt_id)
    assert external.id in old.targets
    delivery = store.attempts.get_delivery(child.id)
    delivery.state = DeliveryState.MERGED
    delivery.merge_commit_sha = merge.merge_commit_sha
    delivery.merged_at = merge.merged_at
    store.attempts.update_delivery(delivery)
    with pytest.raises(ValueError, match="scope changed"):
        service.finish(parent, reason=ArchiveReason.ABANDONED, summary="",
                       expected_attempt_id=parent.required_attempt_id, descendant_scope=old.fingerprint())
    preview = service.preview_archive_tree(parent.id, parent.required_attempt_id)
    assert preview.root.id == parent.id
    assert preview.targets.keys() == preview.selected == {parent.id, child.id}
    assert preview.deliveries[child.id].state is DeliveryState.MERGED
    service.finish(parent, reason=ArchiveReason.ABANDONED, summary="",
                   expected_attempt_id=parent.required_attempt_id, descendant_scope=preview.fingerprint())
    assert store.flows.get_flow(child.id).archive_reason is ArchiveReason.SUCCEEDED
    assert store.flows.get_flow(external.id).archive_reason is None
