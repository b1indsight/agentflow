"""First-start admission through the actual delegation, archive and assignment stores."""

import asyncio
from datetime import timedelta
from unittest.mock import AsyncMock

import pytest
from pydantic import ValidationError

from app.contracts.protocol.tools import CreateFlow, SendCodingCommand
from app.controler.workflow.attempts import AttemptService
from app.controler.workflow.starts import StartScheduler
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, JobKind
from app.github import GitHubError, GitHubErrorKind, Repository
from app.persistence.console import ConsoleStore
from tests.flow_fixtures import apply_flow_event, sql_exec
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
    console = ConsoleStore(store.database)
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
    runtime.service.on_merged(c, "merge-c", merge_payload(c, pr_c))
    await runtime.starts.sweep()
    assert console.detail(d.id).start_wait.pending == [b.id]
    instruction, = store.jobs.list_jobs(d.id)
    assert instruction.payload["awaiting_turn"]
    apply_flow_event(store, b, FlowEvent.RESULT_FAILED)
    now += timedelta(minutes=1)
    await runtime.starts.sweep()
    assert console.detail(d.id).start_wait.blocked[0].reason == "execution_blocked"
    apply_flow_event(store, b, FlowEvent.RETRY_REQUESTED)
    now += timedelta(minutes=1)
    await runtime.starts.sweep()
    assert console.detail(d.id).start_wait.pending == [b.id]
    runtime.service.on_merged(b, "merge-b", merge_payload(b, pr_b))
    now += timedelta(minutes=1)
    await runtime.starts.sweep()
    assert console.detail(d.id).start_wait.baseline.reason == "branch_missing"
    assert not store.assignments.workspace_demand("worker-a", "epoch")
    github.refs["main"] = pr_b.merge_commit_sha
    compare = AsyncMock(return_value=False)
    monkeypatch.setattr(Repository, "compare_commits", compare)
    now += timedelta(minutes=1)
    await runtime.starts.sweep()
    assert console.detail(d.id).start_wait.baseline.missing_flow_ids == [c.id]
    compare.assert_awaited_once_with(pr_c.merge_commit_sha, pr_b.merge_commit_sha)
    assert not store.flows.get_flow_execution(d.id)

    compare.side_effect = GitHubError(GitHubErrorKind.TRANSIENT, "compare_commits")
    now += timedelta(minutes=1)
    await runtime.starts.sweep()
    assert console.detail(d.id).start_wait.baseline.reason == "verification_unavailable"

    # Two controllers read the same pending start after restart, without another webhook.
    barrier = asyncio.Barrier(2)

    async def both_observed(base, head):
        await asyncio.wait_for(barrier.wait(), timeout=5)
        return True

    compare.side_effect = both_observed
    now += timedelta(minutes=1)
    restarted = StartScheduler(runtime.database, github)
    await asyncio.gather(restarted.sweep(), runtime.starts.sweep())
    assert compare.await_count == 4
    await restarted.sweep()
    assert console.detail(d.id).start_wait is None
    initial, = [job for job in store.jobs.list_jobs(d.id) if job.kind is JobKind.INITIAL]
    assert initial.payload["workspace_init"]["base_sha"] == pr_b.merge_commit_sha
    runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
    await runtime.starts.sweep()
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
    await runtime.starts.sweep()
    assert not store.jobs.list_jobs(d.id)
    assert console.detail(d.id).start_wait.baseline.reason == "checking"
    monkeypatch.setattr(Repository, "compare_commits", AsyncMock(return_value=True))
    await runtime.starts.sweep()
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
        await runtime.starts.sweep()
    assert all(console.detail(flow.id).start_wait for flow in (d, e))
    await runtime.starts.sweep()
    for flow in (d, e):
        initial, = store.jobs.list_jobs(flow.id)
        assert initial.kind is JobKind.INITIAL and "base_sha" not in initial.payload["workspace_init"]


async def test_upstream_reopen_during_remote_read_invalidates_start(store, delegation, monkeypatch):
    _, create, _, runtime, github = delegation
    b = await create("upstream")
    merge = make_pr(store, b, 43)
    runtime.service.on_merged(b, "merge-b", merge_payload(b, merge))
    d = await create("downstream", b.id)
    github.refs["main"] = "c" * 40

    async def reopen(repo, base, head):
        runtime.service.resume(b, expected_attempt_id=b.required_attempt_id)
        return True

    monkeypatch.setattr(Repository, "compare_commits", reopen)
    await runtime.starts.sweep()
    await runtime.starts.sweep()
    assert not store.jobs.list_jobs(d.id)
    assert ConsoleStore(store.database).detail(d.id).start_wait.pending == [b.id]


async def test_invalid_edges_leave_no_child_or_attempt(store, delegation):
    parent, create, call, runtime, _ = delegation
    for ids in ([1, 1], [True], [0], [-1], [2**63], ["1"]):
        with pytest.raises(ValidationError):
            CreateFlow(task_content="invalid", depends_on=ids)
    foreign = store.flows.create_flow("different/repo", 1, 42)
    other = store.flows.create_flow(parent.repo, 2, 43)
    old = store.flows.create_flow(parent.repo, 3, 42)
    runtime.service.cancel(old)
    sql_exec(store, "UPDATE flows SET history_only=true WHERE id=%s", (old.id,))
    for target in (foreign.id, other.id, old.id, old.id + 4, old.id + 6):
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
