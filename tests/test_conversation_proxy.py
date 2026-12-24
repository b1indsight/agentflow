import asyncio
import base64
import hashlib
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.communication.gateway import Gateway
from app.communication.session import Session
from app.contracts import conversation
from app.contracts.protocol import messages
from app.contracts.protocol.common import result_header
from app.contracts.protocol.execution import ExecuteResult, ExecutionStopped
from app.contracts.protocol.queries import ConversationQuery, ConversationResult
from app.controler.workers.conversation import (
    ConversationBroker,
    ConversationService,
)
from app.controler.workers.transport import control_ack
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.service import ControlService
from app.domain.models import JobKind
from tests.fakes import Socket
from tests.flow_fixtures import enqueue_job
from tests.test_conversation_history import (
    OTHER,
    SESSION,
    codex_agent,
    import_attempt,
    message,
    rollout,
)
from tests.wire import worker_message
from tests.workspace_fixtures import register_worker


@pytest.fixture
async def history_connection():
    serving = []

    async def create(peers, worker="worker", epoch="epoch", *, socket=None, before_message=None):
        if socket is None:
            socket = Socket()
        socket.delivered = asyncio.Queue()
        opened = asyncio.Event()
        session = Session[messages.WorkerMessageUnion, messages.ServerMessageUnion](
            socket,
            parse=messages.parse_worker_message,
            epoch=epoch,
            make_ack=control_ack,
        )
        session.start()

        class Callbacks:
            def bind(self, routes):
                self.routes = routes
                routes.configure(
                    opened=self.opened,
                    message_scope=self.message_scope,
                    unmatched_reply=self.unmatched,
                    validation_error=self.error,
                )

            async def opened(self):
                opened.set()

            @asynccontextmanager
            async def message_scope(self, message):
                if message.connection_epoch != epoch:
                    raise ConnectionError("wrong epoch")
                if before_message is not None:
                    await before_message(message)
                yield

            async def unmatched(self, item, message):
                if not isinstance(item, ConversationResult):
                    socket.delivered.put_nowait(item)

            async def error(self, item, message):
                await self.routes.reject_reply(item, "invalid response")

        serving.append(asyncio.create_task(peers.serve(worker, session, Callbacks(), replace=True)))
        await asyncio.wait_for(opened.wait(), 1)
        registration = peers.get(worker)
        assert registration is not None
        return registration, socket

    yield create
    for task in serving:
        task.cancel()
    await asyncio.gather(*serving, return_exceptions=True)


async def answer(socket, page=None, error=None):
    message = messages.parse_server_message(await asyncio.wait_for(socket.sent.get(), 1))
    request = message.payload[0]
    assert isinstance(request, ConversationQuery)
    response = ConversationResult(
        **result_header(request.message_id),
        method="worker.history",
        page=page if page is not None or error is not None else conversation.HistoryPage(session_id=SESSION),
        error=error,
    )
    await socket.incoming.put(worker_message(response, epoch=message.connection_epoch).model_dump_json())


@pytest.mark.parametrize("phase", ["lock", "write", "reply"])
@pytest.mark.parametrize("failure", ["disconnect", "timeout", "cancel"])
async def test_disconnect_timeout_and_cancellation_cleanup(
    history_connection, failure, phase
) -> None:
    # A query's budget includes acquiring the send lock and the actual transport write.
    # Abandoning an uncertain write seals the connection; a queued writer must never leak out.
    peers = Gateway[messages.WorkerMessageUnion, messages.ServerMessageUnion]()
    broker = ConversationBroker(peers)
    registration, socket = await history_connection(peers)
    blocker = None
    if phase != "reply":
        socket.release_write.clear()
    if phase == "lock":
        blocker = asyncio.create_task(registration.session.send(control_ack("a" * 32)))
        await socket.write_started.wait()
    if failure == "timeout":
        broker.timeout = 0.02
    query = asyncio.create_task(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)))
    if phase == "reply":
        await socket.sent.get()
    elif phase == "write":
        await socket.write_started.wait()
    else:
        await asyncio.sleep(0)
    if failure == "disconnect":
        await peers.unregister(registration)
    elif failure == "cancel":
        query.cancel()
    code = "query_timeout" if failure == "timeout" else "worker_unavailable"
    with pytest.raises(
        asyncio.CancelledError if failure == "cancel" else conversation.ConversationFailure,
        match=None if failure == "cancel" else code,
    ):
        await asyncio.wait_for(query, 1)
    assert not broker._inflight
    if phase != "reply":
        assert socket.sent.empty()
        socket.release_write.set()
        if blocker is not None:
            await asyncio.gather(blocker, return_exceptions=True)
            if failure != "disconnect":
                await socket.sent.get()  # Only the pre-existing ACK writer may finish.
        assert socket.sent.empty()
    if failure == "disconnect" or phase == "write":
        assert registration.session.closed
        _, socket = await history_connection(peers, epoch="new")
    broker.timeout = 1
    again = asyncio.create_task(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)))
    await answer(socket)
    assert (await again).session_id == SESSION


@pytest.mark.parametrize("write_complete", [False, True])
async def test_reply_then_eof_requires_a_completed_write(history_connection, write_complete):
    # EOF must drain a received reply, but a reply cannot make a blocked write successful.
    async def on_send(sock: Socket, raw: str) -> bool:
        request = messages.parse_server_message(raw).payload[0]
        response = ConversationResult(
            **result_header(request.message_id),
            method="worker.history",
            page=conversation.HistoryPage(session_id=SESSION),
        )
        sock.incoming.put_nowait(worker_message(response, epoch="epoch").model_dump_json())
        sock.incoming.put_nowait(ConnectionError("EOF"))
        if not write_complete:
            await asyncio.Event().wait()
        return True

    peers = Gateway()
    broker = ConversationBroker(peers)
    await history_connection(peers, socket=Socket(on_send=on_send))
    if write_complete:
        assert (
            await asyncio.wait_for(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)), 1)
        ).session_id == SESSION
    else:
        with pytest.raises(conversation.ConversationFailure, match="worker_unavailable"):
            await asyncio.wait_for(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)), 1)
    assert not broker._inflight


async def test_explicit_close_fails_waiter_while_serial_driver_is_busy(history_connection):
    entered, release = asyncio.Event(), asyncio.Event()

    async def block(message):
        entered.set()
        await release.wait()

    peers = Gateway()
    broker = ConversationBroker(peers)
    registration, socket = await history_connection(peers, before_message=block)
    query = asyncio.create_task(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)))
    try:
        await answer(socket)
        await entered.wait()
        await peers.unregister(registration)
        with pytest.raises(conversation.ConversationFailure, match="worker_unavailable"):
            await asyncio.wait_for(query, 1)
        assert not broker._inflight
    finally:
        release.set()
        query.cancel()
        await asyncio.gather(query, return_exceptions=True)


async def test_replacement_connection_and_busy_limit(history_connection) -> None:
    peers = Gateway[messages.WorkerMessageUnion, messages.ServerMessageUnion]()
    broker = ConversationBroker(peers)
    old, old_socket = await history_connection(peers, epoch="old")
    first = asyncio.create_task(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)))
    await old_socket.sent.get()
    new, socket = await history_connection(peers, epoch="new")
    with pytest.raises(conversation.ConversationFailure, match="worker_unavailable"):
        await first
    queries = [
        asyncio.create_task(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)))
        for _ in range(4)
    ]
    try:
        # Let the requests occupy their four slots without replying yet.
        await asyncio.sleep(0)
        with pytest.raises(conversation.ConversationFailure, match="query_busy"):
            await broker.query("worker", conversation.HistoryQuery(session_id=SESSION))
        await peers.unregister(old)
        assert peers.get("worker") is new
        for _ in queries:
            await answer(socket)
        assert all(page.session_id == SESSION for page in await asyncio.gather(*queries))
    finally:
        for query in queries:
            query.cancel()
        await asyncio.gather(*queries, return_exceptions=True)


async def test_global_admission_spans_sessions_and_is_reusable(history_connection):
    peers = Gateway()
    broker = ConversationBroker(peers)
    sockets = [(await history_connection(peers, worker=str(i)))[1] for i in range(17)]
    queries = [
        asyncio.create_task(broker.query(str(i), conversation.HistoryQuery(session_id=SESSION)))
        for i in range(16)
        for _ in range(4)
    ]
    try:
        await asyncio.sleep(0)
        with pytest.raises(conversation.ConversationFailure, match="query_busy"):
            await broker.query("16", conversation.HistoryQuery(session_id=SESSION))
        assert sockets[16].sent.empty()
        for socket in sockets[:16]:
            for _ in range(4):
                await answer(socket)
        await asyncio.gather(*queries)
        last = asyncio.create_task(broker.query("16", conversation.HistoryQuery(session_id=SESSION)))
        await answer(sockets[16])
        assert (await last).session_id == SESSION
        assert not broker._inflight
    finally:
        for query in queries:
            query.cancel()
        await asyncio.gather(*queries, return_exceptions=True)


@pytest.mark.parametrize(
    "defect", ["session", "limit", "bytes", "has_more", "item_id", "cursor", "error"]
)
async def test_worker_pages_are_validated_after_correlation(history_connection, defect):

    peers = Gateway()
    broker = ConversationBroker(peers)
    _, socket = await history_connection(peers)
    query = asyncio.create_task(
        broker.query(
            "worker", conversation.HistoryQuery(session_id=SESSION, limit=100 if defect == "bytes" else 1)
        )
    )
    page = conversation.HistoryPage(session_id=SESSION)
    if defect == "session":
        page.session_id = "019eac3b-a60c-7a93-a442-3718f660fc8d"
    elif defect in ("limit", "bytes", "item_id"):
        page.items = [
            conversation.HistoryItem(
                id=f"{SESSION}:0" if defect != "item_id" else "other:0",
                role="assistant",
                kind="message",
                content=conversation.ConversationContent(text="x" * 8192 if defect == "bytes" else "hi"),
            )
        ]
        if defect == "limit":
            page.items *= 2
        elif defect == "bytes":
            page.items *= 65
    elif defect == "has_more":
        page.has_more = True
    elif defect == "cursor":
        page.next_cursor = "not-a-cursor"
    await answer(
        socket,
        page=page if defect != "error" else None,
        error="history_unreadable" if defect == "error" else None,
    )
    with pytest.raises(
        conversation.ConversationFailure, match="history_unreadable" if defect == "error" else "invalid_response"
    ):
        await query
    assert not broker._inflight


async def test_service_resolves_existing_database_metadata_and_released_binding(
    store, monkeypatch
) -> None:
    flow = store.flows.create_flow("owner/repo", 8, installation_id=42)
    broker = ConversationBroker(Gateway())
    service = ConversationService(
        broker,
        database=store.database,
    )
    assert (await service.read(flow.id, None, 100)).unavailable_reason == "no_worker"
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    register_worker(store, "worker-1", repo=flow.repo, epoch="epoch")
    enqueue_job(store, flow.id, JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-1", "assignment", "epoch") is not None
    assert (await service.read(flow.id, None, 100)).unavailable_reason == "no_session"
    attempt.codex_session_id = SESSION
    store.attempts.update_attempt(attempt)
    ControlService(database=store.database).cancel(flow)
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    query = AsyncMock(return_value=conversation.HistoryPage(session_id=SESSION))
    monkeypatch.setattr(broker, "query", query)
    await service.read(flow.id, None, 100)
    args = query.call_args.args
    assert args[0] == "worker-1"
    assert args[1].session_id == SESSION


async def test_control_owns_session_order_attribution_and_tail(store, completed_open_initial, tmp_path, monkeypatch):
    first_path = rollout(tmp_path, [message("user", "one")])
    second_path = first_path.with_name(first_path.name.replace(SESSION, OTHER))
    second_path.write_text(json.dumps({"type": "session_meta", "payload": {"id": OTHER}}) + "\n"
                           + json.dumps(message("assistant", "two")) + "\n")
    flow, *_ = completed_open_initial
    service = ControlService(database=store.database)
    service.cancel(flow)
    stop, = store.stops.pending_for_worker("worker-a")
    assert store.stops.confirm("worker-a", ExecutionStopped(
        **stop.fence().model_dump(), execution_nonce="first-execution",
    ), "epoch")
    reopened = service.resume(flow, expected_attempt_id=flow.required_attempt_id)
    register_worker(store, "worker-b", repo=flow.repo, epoch="next")
    assert JobSchedulingService(store.database).assign_job("worker-b", "new-assignment", "next")
    attempts = [store.attempts.get_current_attempt(f) for f in (flow, reopened)]
    for attempt, session, generation in zip(attempts, (SESSION, OTHER), (0, 1), strict=True):
        attempt.codex_session_id, attempt.session_generation = session, generation
        store.attempts.update_attempt(attempt)
    calls = []
    offline = set()
    failure = "worker_unavailable"
    reader = codex_agent(tmp_path, monkeypatch)
    await import_attempt(reader, first_path, attempts[0].id)
    await import_attempt(reader, second_path, attempts[1].id)

    async def query(worker_id, request):
        assert worker_id == ("worker-a" if request.session_id == SESSION else "worker-b")
        if worker_id in offline:
            raise conversation.ConversationFailure(failure)
        calls.append(request)
        return reader.read_history(request)

    service = ConversationService(
        SimpleNamespace(query=query), database=store.database,
    )
    first = await service.read(flow.id, None, 100)
    assert len(calls) == 1 and first.has_more
    # Console sync may have stored this cross-Attempt checkpoint before the refactor.
    scope = hashlib.sha256(json.dumps([
        "file-links-v4-revision-context", flow.id, [[attempts[0].id, SESSION, 0], [attempts[1].id, OTHER, 1]],
    ]).encode()).hexdigest()
    checkpoint = base64.urlsafe_b64encode(json.dumps([scope, 1, None]).encode()).decode()
    assert first.next_cursor == checkpoint
    second = await service.read(flow.id, checkpoint, 100)
    assert len(calls) == 2 and not second.has_more
    assert len(second.sessions) == 1 and second.sessions[0].session_id == OTHER
    with second_path.open("a") as file:
        file.write(json.dumps(message("assistant", "tail")) + "\n")
    await import_attempt(reader, second_path, attempts[1].id)
    tail = await service.read(flow.id, second.next_cursor, 100)
    assert [i.content.text for i in tail.items] == ["tail"]
    assert len(tail.next_cursor) <= 2048
    other_flow = store.flows.create_flow(flow.repo, flow.issue_number + 1, flow.installation_id)
    with pytest.raises(conversation.ConversationFailure, match="cursor_invalid"):
        await service.read(other_flow.id, tail.next_cursor, 100)
    attempts[1].session_generation += 1
    store.attempts.update_attempt(attempts[1])
    with pytest.raises(conversation.ConversationFailure, match="cursor_invalid"):
        await service.read(flow.id, tail.next_cursor, 100)
    # A disconnected owner or interrupted recording must not hide a later live session.
    for failure in ("worker_unavailable", "history_unavailable"):
        offline.add("worker-a")
        gap = await service.read(flow.id, None, 100)
        assert not gap.items and gap.has_more and not gap.sessions[0].reached_end
        assert (gap.sessions[0].attempt_id, gap.sessions[0].status) == (attempts[0].id, failure)
        live = await service.read(flow.id, gap.next_cursor, 100)
        assert [i.content.text for i in live.items] == ["two", "tail"]
        offline.add("worker-b")
        with pytest.raises(conversation.ConversationFailure, match=failure):
            await service.read(flow.id, live.next_cursor, 100)
        offline.clear()
    first_path.unlink()
    assert (await service.read(flow.id, None, 100)).items == first.items
    reader = codex_agent(tmp_path / "other-worker", monkeypatch)
    await import_attempt(reader, second_path, attempts[1].id)
    missing = await service.read(flow.id, None, 100)
    assert missing.items == [] and missing.has_more
    assert missing.sessions[0].status == "not_found"
    resumed = await service.read(flow.id, missing.next_cursor, 100)
    assert resumed.sessions[0].session_id == OTHER
    assert type(resumed.items[0]) is conversation.HistoryItem
    assert resumed.model_dump(mode="json")["items"][0]["session_id"] == OTHER
    for sessions in ([], [*missing.sessions, *resumed.sessions]):
        with pytest.raises(ValueError, match="single session"):
            conversation.ConversationPage(flow_id=flow.id, items=resumed.items, sessions=sessions)
    with pytest.raises(conversation.ConversationFailure, match="cursor_invalid"):
        await service.read(flow.id, base64.urlsafe_b64encode(b'{"index":0}').decode(), 100)


@pytest.fixture
async def pending_history(history_connection):
    peers = Gateway()
    broker = ConversationBroker(peers)
    _, socket = await history_connection(peers)
    query = asyncio.create_task(broker.query("worker", conversation.HistoryQuery(session_id=SESSION)))
    message = messages.parse_server_message(await socket.sent.get())
    return socket, query, message


def terminal(error):
    return ExecuteResult(
        **result_header("1" * 32), method="worker.execute", job_id=5, assignment_token="token", error=error
    )


def history_reply(message):
    return ConversationResult(
        **result_header(message.payload[0].message_id),
        method="worker.history",
        page=conversation.HistoryPage(session_id=SESSION),
    )


async def test_history_size_ignores_other_items_and_preserves_their_delivery(pending_history):
    # A large terminal sharing a valid history response must neither invalidate the page
    # nor disappear when the pending query consumes its own item.
    socket, query, message = pending_history
    response = history_reply(message)
    marker = terminal("x" * (600 * 1024))
    await socket.incoming.put(worker_message(response, marker, epoch="epoch").model_dump_json())
    assert (await asyncio.wait_for(query, 1)).session_id == SESSION
    assert await asyncio.wait_for(socket.delivered.get(), 1) == marker


@pytest.mark.parametrize("ack_header", [False, True])
async def test_history_size_includes_shared_header(pending_history, ack_header):
    socket, query, message = pending_history
    response = ConversationResult(
        **result_header(message.payload[0].message_id),
        method="worker.history",
        page=conversation.HistoryPage(
            session_id=SESSION,
            items=[
                conversation.HistoryItem(
                    id=f"{SESSION}:{i}",
                    role="assistant",
                    kind="message",
                    content=conversation.ConversationContent(text=""),
                )
                for i in range(64)
            ],
        ),
    )
    assert response.page is not None
    delivery = worker_message(response, epoch="epoch")
    # A receipt ACK increases the actual shared header; a reconstructed empty header
    # would accept this over-budget page even though its selected item remains valid.
    measured = delivery if ack_header else response
    remaining = 512 * 1024 - 1 - len(measured.model_dump_json().encode())
    for item in response.page.items:
        size = min(8192, remaining)
        item.content.text = "x" * size
        remaining -= size
    assert remaining == 0 and len(response.model_dump_json().encode()) < 512 * 1024
    if ack_header:
        assert len(delivery.model_dump_json().encode()) < 512 * 1024
        delivery = delivery.model_copy(update={"ack": True, "ack_id": "1" * 32})
    assert len(delivery.model_dump_json().encode()) > 512 * 1024
    await socket.incoming.put(delivery.model_dump_json())
    with pytest.raises(conversation.ConversationFailure, match="invalid_response"):
        await query


@pytest.mark.parametrize("wrong_epoch", [False, True])
async def test_same_method_wrong_reply_or_epoch_cannot_finish_query(
    pending_history, wrong_epoch
):
    socket, query, message = pending_history
    right = history_reply(message)
    wrong = ConversationResult(
        **result_header(message.message_id), method="worker.history", error="query_busy"
    )
    if wrong_epoch:
        await socket.incoming.put(worker_message(right, epoch="old").model_dump_json())
        with pytest.raises(conversation.ConversationFailure, match="worker_unavailable"):
            await query
        return
    marker = terminal("marker")
    await socket.incoming.put(worker_message(wrong, marker, epoch="epoch").model_dump_json())
    assert await socket.delivered.get() == marker
    assert not query.done()
    await socket.incoming.put(worker_message(right, epoch="epoch").model_dump_json())
    assert (await query).session_id == SESSION
