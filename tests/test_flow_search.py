"""Exercise Flow search and delegation through authenticated worker routes."""

from threading import get_ident
from unittest.mock import AsyncMock, Mock

import pytest

from app.communication.dispatch import Dispatcher
from app.communication.server_protocol import ProtocolViolation
from app.contracts.catalog import CatalogGroup, CatalogModel
from app.contracts.console import ConsoleFailure
from app.contracts.protocol import tools
from app.contracts.protocol.common import ExecutionIdentity, call_header
from app.controler.config import ServerSettings
from app.controler.workers.flow.service import FlowToolService
from app.controler.workflow.creation import FlowService
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.models import JobKind
from app.persistence.console import ConsoleStore, PageCursor
from tests.flow_fixtures import enqueue_job, sql_exec
from tests.wire import worker_message
from tests.worker_fixtures import bind_recovered_job, server_callbacks


def test_repository_scope_covers_rows_counts_watermark_and_cursor(store):
    from app.persistence.flows import FlowReadScope

    # Matching terms and a newer out-of-scope ID catch leakage in all three SQL reads.
    ids = []
    others = []
    for issue in (1, 2):
        for repo in ("owner/repo", "other/repo"):
            flow = store.flows.create_flow(repo, issue, 1)
            sql_exec(store, "UPDATE console_flows SET title='Same title' WHERE flow_id=%s", (flow.id,))
            if repo == "owner/repo":
                ids.append(flow.id)
            else:
                others.append(flow.id)
    console = ConsoleStore(store.database)
    own = FlowReadScope(1, "Owner/Repo")
    for q in ("", 'status:queued "Same title"'):
        first = console.flows(read_scope=own, q=q, limit=1)
        assert first.counts == {"queued": 2, "running": 0, "blocked": 0, "review": 0, "archived": 0}
        assert first.has_more and first.next_cursor
        assert PageCursor.decode(first.next_cursor).ceiling == ids[1]
        last = console.flows(read_scope=own, q=q, limit=1, cursor=first.next_cursor)
        assert last.counts == first.counts and not last.has_more and last.next_cursor is None
        assert [item.id for item in first.items + last.items] == ids[::-1]
        for scope in (FlowReadScope(1, "other/repo"), FlowReadScope(2, own.repo), None):
            with pytest.raises(ConsoleFailure, match="cursor_invalid"):
                console.flows(read_scope=scope, q=q, cursor=first.next_cursor)
    empty = console.flows(read_scope=own, q="repo:other/repo")
    assert not empty.items and not any(empty.counts.values()) and not empty.has_more
    assert console.flows().counts["queued"] == 4

    shared = FlowReadScope(1, own.repo, tuple(others))
    first = console.flows(read_scope=shared, q="repo:other/repo", limit=1)
    assert first.counts["queued"] == 2 and PageCursor.decode(first.next_cursor).ceiling == others[1]
    reordered = FlowReadScope(1, own.repo, (others[1], others[0], others[1]))
    last = console.flows(read_scope=reordered, q="repo:other/repo", cursor=first.next_cursor)
    assert [item.id for item in first.items + last.items] == others[::-1]
    with pytest.raises(ConsoleFailure, match="cursor_invalid"):
        console.flows(read_scope=own, q="repo:other/repo", cursor=first.next_cursor)


def flow_route(store, runtime, job_id, *, epoch="epoch", token="token"):
    callbacks = server_callbacks(runtime, "worker-a", epoch)
    bind_recovered_job(callbacks, store.jobs.get_job(job_id))
    routes = Dispatcher()
    runtime.create_flow_callbacks(callbacks).bind(routes)
    callbacks.bind(routes)
    routes.freeze()
    send = AsyncMock()
    callbacks.session.send = send

    async def call(q="", *, assignment_token=token, command=None):
        identity = ExecutionIdentity(job_id=job_id, assignment_token=assignment_token)
        if command is None:
            item = tools.FlowSearchCall(**call_header(), method="flow.search_flows", arguments=identity,
                                  query=tools.FlowSearchQuery(q=q))
        else:
            item = command.to_call(identity)
        await routes.route(worker_message(item, epoch=epoch)).run()
        reply, = send.await_args.args[0].payload
        assert isinstance(reply, tools.FlowSearchResult if command is None else tools.FlowCommandResult)
        assert reply.reply_to == item.message_id
        return reply

    return call


@pytest.mark.parametrize("fault", ["missing", "duplicate", "special", "mismatched"])
def test_flow_handler_contract_checked_before_dispatch(server_runtime, monkeypatch, fault):
    # A helper with the same name must not be exposed if its marker disappears.
    runtime = server_runtime()
    callbacks = server_callbacks(runtime, "worker-a", "epoch")
    if fault == "missing":
        monkeypatch.delattr(FlowToolService.search, "__flow_call__")
    elif fault == "duplicate":
        monkeypatch.setattr(FlowToolService, "other", FlowToolService.search, raising=False)
    elif fault == "special":
        monkeypatch.setattr(FlowToolService.read_flow_history, "__flow_call__", tools.FlowHistoryCall, raising=False)
    else:
        monkeypatch.setitem(FlowToolService.search.__annotations__, "request", tools.FlowInfoCall)
    with pytest.raises((ValueError, TypeError), match="Flow handler"):
        runtime.create_flow_callbacks(callbacks).bind(Dispatcher())


async def test_control_search_derives_scope_and_rejects_expired_authority(
    store, prepared_initial, server_runtime, monkeypatch,
):
    flow, _, _, request, _ = prepared_initial
    job_id = request.arguments.job_id
    store.flows.create_flow("other/repo", flow.issue_number, 1)
    # A repository can be reinstalled while old tasks still appear on the board.
    store.flows.create_flow(flow.repo, 99, 99)
    runtime = server_runtime()
    search = runtime.tools.search
    loop_thread = get_ident()

    def checked_search(*args, **kwargs):
        # A slow board scan must not delay heartbeats on unrelated worker connections.
        assert get_ident() != loop_thread
        return search(*args, **kwargs)

    monkeypatch.setattr(runtime.tools, "search", checked_search)
    call = flow_route(store, runtime, job_id)
    page = (await call()).page
    assert [row.id for row in page.items] == [flow.id] and sum(page.counts.values()) == 1
    assert (await call("bad:qualifier")).error == "search_invalid"
    with pytest.raises(ProtocolViolation):
        await call(assignment_token="wrong")
    # Even a matching local assignment cannot authorize a superseded database epoch.
    stale = await flow_route(store, runtime, job_id, epoch="superseded")()
    assert stale.error and stale.page is None
    # Binding another connection must not replace the first connection's epoch.
    assert (await call()).page == page
    with store.transaction() as tx:
        tx.lock_workflow(flow.id)
        tx.stops.request(flow.id)
    assert store.stops.has_pending(flow.id)
    stopped = await call()
    assert stopped.error and stopped.page is None


def test_read_rules_require_explicit_flow_ids(monkeypatch):
    for caller, targets in (("true", "[2]"), ("1", "[]"), ("1", "[0]"), ("1", '["*"]')):
        monkeypatch.setenv("AGENTFLOW_FLOW_READ_RULES", f'[{{"caller_flow_id":{caller},"target_flow_ids":{targets}}}]')
        with pytest.raises(ValueError):
            ServerSettings(database_url="test")


async def test_search_only_expands_to_direct_grants(store, prepared_initial, server_runtime):
    caller, _, _, request, _ = prepared_initial
    peer = store.flows.create_flow(caller.repo, 9, 42)
    upstream = store.flows.create_flow("other/repo", 1, 42)
    hidden = store.flows.create_flow(upstream.repo, 2, 42)
    task = FlowService(store.database).create_flow(
        upstream.repo, 3, 42, depends_on=[upstream.id, hidden.id],
    )
    store.flows.set_child_flow_ids(task.id, [upstream.id, hidden.id])
    foreign = store.flows.create_flow(caller.repo, 10, 99)

    async def search(*targets):
        rules = [
            {"caller_flow_id": caller.id, "target_flow_ids": targets},
            {"caller_flow_id": peer.id, "target_flow_ids": [hidden.id]},
            {"caller_flow_id": task.id, "target_flow_ids": [hidden.id]},
        ]
        runtime = server_runtime(settings={"flow_read_rules": rules})
        call = flow_route(store, runtime, request.arguments.job_id)
        full = (await call()).page
        assert {item.id for item in full.items} == {caller.id, peer.id} | (set(targets) - {foreign.id})
        page = (await call("repo:other/repo")).page
        assert sum(page.counts.values()) == len(page.items)
        return page.items

    # Neither a sibling's grant nor a granted task's own permissions extend ours.
    only, = await search(task.id)
    assert only.id == task.id and not only.child_flow_ids
    assert not only.depends_on and not only.start_wait.pending
    both = await search(upstream.id, task.id, foreign.id)
    assert [item.id for item in both] == [task.id, upstream.id]
    assert both[0].child_flow_ids == both[0].depends_on == both[0].start_wait.pending == [upstream.id]
    assert [item.id for item in await search(upstream.id)] == [upstream.id]


async def test_authorization_and_page_share_a_database_snapshot(store, prepared_initial, server_runtime, monkeypatch):
    # A page admitted before revocation must not disclose flows published after revocation.
    flow, _, _, request, _ = prepared_initial
    call = flow_route(store, server_runtime(), request.arguments.job_id)
    read = ConsoleStore.flows

    def publish_stop_then_read(console, **query):
        with store.transaction() as writer:
            writer.lock_workflow(flow.id)
            writer.stops.request(flow.id)
            writer.flows.create_flow(flow.repo, 99, flow.installation_id)
        return read(console, **query)

    monkeypatch.setattr(ConsoleStore, "flows", publish_stop_then_read)
    page = (await call()).page
    assert [row.id for row in page.items] == [flow.id] and sum(page.counts.values()) == 1
    assert (await call()).page is None


@pytest.mark.parametrize("purpose", ["code", "answer"])
async def test_revision_delegation_respects_turn_purpose(store, completed_open_initial, server_runtime, purpose):
    flow, _, _, _, _ = completed_open_initial
    job = enqueue_job(store, flow.id, JobKind.CODING, {"pr_number": 17, "purpose": purpose})
    assert JobSchedulingService(store.database).assign_job("worker-a", "revision", "epoch").id == job.id
    assert store.assignments.start_assignment(job.id, job.attempt_id, "worker-a", "revision", "epoch")
    call = flow_route(store, server_runtime(), job.id, token="revision")
    denied = await call()
    assert denied.error and denied.page is None
    created = await call(command=tools.CreateFlow(task_content="Backport fix", base_branch="release/1.x"))
    if purpose == "answer":
        assert created.error == "inactive coding assignment"
        refused = await call(command=tools.SendCodingCommand(flow_id=flow.id, instruction="Run tests"))
        assert refused.error == "inactive coding assignment"
        return
    assert created.error is None
    assert store.flows.get_flow(created.flow_id).base_branch == "release/1.x"
    sent = await call(command=tools.SendCodingCommand(flow_id=created.flow_id, instruction="Add a regression test"))
    assert sent.flow_id == created.flow_id


async def test_flow_commands_create_locally_and_send_across_repositories_and_installations(
    store, prepared_initial, server_runtime, monkeypatch,
):
    source, _, _, request, _ = prepared_initial
    catalog = AsyncMock()
    monkeypatch.setattr("app.controler.workers.catalog.read_catalog", catalog)
    runtime = server_runtime()
    job_id = request.arguments.job_id
    call = flow_route(store, runtime, job_id)
    create = tools.CreateFlow(task_content="Fix login")
    stale = flow_route(store, runtime, job_id, epoch="superseded")
    assert (await stale(command=create)).error == "inactive coding assignment"
    created = await call(command=create)
    assert created.error is None
    target = store.flows.get_flow(created.flow_id)
    assert (target.repo, target.installation_id) == (source.repo, source.installation_id)
    # Stack the new task on the caller's work, leaving its own branch name for the naming step.
    assert source.base_branch != request.arguments.branch
    assert target.base_branch == request.arguments.branch
    assert store.attempts.get_delivery(target.id) is None
    assert target.task_content == create.task_content
    initial, = store.jobs.list_jobs(target.id)
    assert initial.kind is JobKind.INITIAL
    assert initial.payload["turn"]["request_id"].replace("-", "") == created.reply_to
    missing = await call(command=tools.SendCodingCommand(flow_id=target.id + 1, instruction="Add tests"))
    assert missing.error == "flow_not_found"
    other = store.flows.create_flow("other/repo", 1, 99)
    command = tools.SendCodingCommand(flow_id=other.id, instruction="  Add tests  ")
    assert (await stale(command=command)).error == "inactive coding assignment"
    sent = await call(command=command)
    assert sent.flow_id == other.id
    followup, = store.jobs.list_jobs(other.id)
    assert followup.kind is JobKind.CODING and followup.payload["instruction"] == "Add tests"
    catalog.assert_not_awaited()


async def test_create_flow_requires_one_backend_for_explicit_model(store, prepared_initial, server_runtime, monkeypatch):
    source, _, _, request, _ = prepared_initial
    group = CatalogGroup(status="ok", models=[CatalogModel(id="shared", displayName="Shared", efforts=[])])
    catalog = {"amp": group, "codex": group}
    monkeypatch.setattr("app.controler.workers.catalog.read_catalog", AsyncMock(return_value=catalog))
    call = flow_route(store, server_runtime(), request.arguments.job_id)
    create = tools.CreateFlow(task_content="Fix login", model="shared")
    assert (await call(command=create)).error == "ambiguous_model"
    assert (await call(command=tools.CreateFlow(task_content="Fix login", model="missing"))).error == "model_not_available"
    assert [row.id for row in (await call()).page.items] == [source.id]
    del catalog["codex"]
    created = await call(command=create)
    attempt = store.attempts.get_current_attempt(store.flows.get_flow(created.flow_id))
    assert (attempt.coding_agent, attempt.coding_model) == ("amp", "shared")


async def test_create_flow_rechecks_assignment_after_model_discovery(store, prepared_initial, server_runtime, monkeypatch):
    source, _, _, request, _ = prepared_initial

    async def stop_during_discovery(*args):
        # The owner can stop the source while the worker is still listing models.
        with store.transaction() as tx:
            tx.lock_workflow(source.id)
            tx.stops.request(source.id)
        return ["amp"]

    monkeypatch.setattr("app.controler.runtime.matching_backends", stop_during_discovery)
    call = flow_route(store, server_runtime(), request.arguments.job_id)
    reply = await call(command=tools.CreateFlow(task_content="Add tests", model="custom"))
    assert reply.error == "inactive coding assignment"
    assert [row.id for row in ConsoleStore(store.database).flows().items] == [source.id]


async def test_fork_rechecks_authority_before_returning_excerpts(store, prepared_initial, server_runtime, monkeypatch):
    from app.contracts.conversation import HistoryItem, HistoryPage
    from tests.test_conversation_history import SESSION

    source, _, _, request, _ = prepared_initial
    runtime = server_runtime()
    call = flow_route(store, runtime, request.arguments.job_id)

    attempt = store.attempts.get_current_attempt(source)
    attempt.codex_session_id = SESSION
    store.attempts.update_attempt(attempt)

    def read_and_stop(*args):
        with store.transaction() as tx:
            tx.lock_workflow(source.id)
            tx.stops.request(source.id)
        return HistoryPage(session_id=SESSION, items=[
            HistoryItem(id=f"{SESSION}:{index}", role="user", kind="message", content={"text": "CSV"})
            for index in (1, 2)
        ])

    archive = Mock(version=1)
    archive.page.side_effect = read_and_stop
    monkeypatch.setattr(runtime.conversations.activity, "archived_history", Mock(return_value=archive))
    other = store.flows.create_flow("other/repo", 1, 99)
    assert (await call(command=tools.ForkFlow(flow_id=other.id))).error == "fork_source_unavailable"
    archive.page.assert_not_called()
    result = await call(command=tools.ForkFlow(flow_id=source.id, through="CSV"))
    assert result.error == "inactive coding assignment" and result.flow_id is None and result.candidates is None
