"""Connection dispatch, reaction lifetimes and local observer delivery."""

import asyncio
from contextlib import asynccontextmanager, nullcontext

import pytest

from app.communication.dispatch import Dispatcher
from app.communication.gateway import Gateway
from app.communication.requests import request_reply
from app.communication.session import Session
from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS, ExecutionIdentity, call_header
from app.contracts.protocol.execution import Started
from app.contracts.protocol.messages import parse_worker_message
from app.controler.workers.transport import control_ack
from tests.test_communication_session import (
    Call,
    Packet,
    Reply,
    Socket,
    event,
    make_session,
    packet,
    query,
    reply,
)
from tests.wire import worker_message


async def test_ready_fairness_rearm_and_read_failure_drain():
    socket = Socket()
    session = make_session(socket)
    seen = []

    async def source():
        return "ready"

    async def consume(value):
        seen.append(value)

    try:
        for _ in range(50):
            session.watch("tool", source, consume)
            await asyncio.sleep(0)
            await session.unwatch("tool")
        session.watch("tool", source, consume)
        for value in ("first", "second"):
            await socket.incoming.put(packet(event(value)).model_dump_json())
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert (await session.next_event()).payload[0].value == "first"
        ready = await session.next_event()
        assert callable(ready)
        await ready()
        assert seen == ["ready"]
        assert (await session.next_event()).payload[0].value == "second"
        session.watch("tool", source, consume)
        await socket.incoming.put(packet(event("last")).model_dump_json())
        await socket.incoming.put(ConnectionError("EOF"))
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert (await session.next_event()).payload[0].value == "last"
        with pytest.raises(ConnectionError, match="EOF"):
            await session.next_event()
        assert seen == ["ready"]
    finally:
        await session.close()


@pytest.mark.parametrize("cancel_waiter", [False, True])
async def test_close_joins_an_observer_already_being_unwatched(cancel_waiter):
    # A stop may cancel preparation just before a replacement closes this session.
    # Removing its callback must not release ownership of unfinished cleanup.
    entered, cleaning, release, ended = (asyncio.Event() for _ in range(4))
    session = make_session(Socket())

    async def source():
        entered.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()
            ended.set()

    async def consume(value):
        pytest.fail("cancelled observer delivered a completion")

    session.watch("preparation", source, consume)
    await asyncio.wait_for(entered.wait(), 1)
    unwatch = asyncio.create_task(session.unwatch("preparation"))
    close = None
    try:
        await asyncio.wait_for(cleaning.wait(), 1)
        if cancel_waiter:
            unwatch.cancel()
            await asyncio.gather(unwatch, return_exceptions=True)
        close = asyncio.create_task(session.close())
        with pytest.raises(TimeoutError):
            await asyncio.wait_for(asyncio.shield(close), .05)
        assert not ended.is_set()
        release.set()
        await asyncio.wait_for(close, 1)
        await asyncio.gather(unwatch, return_exceptions=True)
        assert ended.is_set()
    finally:
        release.set()
        await session.close()
        await asyncio.gather(unwatch, *([close] if close is not None else []), return_exceptions=True)


@pytest.mark.parametrize("reverse", [False, True])
async def test_gateway_deadline_covers_callback_and_cleanup(reverse):
    # A slow business callback must not defeat the stop deadline or nest its own receive.
    # Independently mounted providers share the same driver regardless of bind order.
    socket = Socket()
    session = make_session(socket)
    gateway = Gateway[Packet, Packet]()
    seen = []

    class Callbacks:
        def bind(self, routes):
            routes.configure(
                opened=self.opened,
                message_scope=self.message_scope,
                unmatched_reply=self.on_error,
                validation_error=self.on_error,
                closed=self.closed,
            )

        async def opened(self):
            seen.append("opened")

        @asynccontextmanager
        async def message_scope(self, message):
            seen.append("message")
            yield

        async def on_error(self, error, message):
            pytest.fail("unexpected validation error")

        def closed(self):
            seen.append("closed")

    class Events:
        def bind(self, routes):
            self.routes = routes
            routes.register("test.event", Call, self.on_event)
            routes.before_wait(self.prepare)

        async def prepare(self):
            with pytest.raises(RuntimeError, match="frozen"):
                self.routes.before_wait(self.prepare)
            with pytest.raises(RuntimeError, match="nested"):
                await session.next_event()
            seen.append("prepare")

        async def on_event(self, item, message):
            with pytest.raises(RuntimeError, match="nested"):
                await session.next_event()
            with pytest.raises(RuntimeError):
                async with session.driving():
                    pass
            session.set_deadline(asyncio.get_running_loop().time())
            await asyncio.Event().wait()

    await socket.incoming.put(packet(event()).model_dump_json())
    callbacks = (Callbacks(), Events())
    with pytest.raises(TimeoutError):
        await gateway.serve(
            "peer", session, *(reversed(callbacks) if reverse else callbacks), replace=False
        )
    assert seen == ["opened", "prepare", "message", "closed"]
    assert session.closed and gateway.get("peer") is None


@pytest.mark.parametrize("close_while_blocked", [False, True])
async def test_dispatch_runs_sibling_job_while_preserving_job_and_envelope_order(close_while_blocked):
    socket = Socket()
    session = Session(socket, parse=parse_worker_message, make_ack=control_ack, epoch="epoch")
    session.start()
    entered, release, sibling, ordered, finished = (asyncio.Event() for _ in range(5))
    seen = []

    def started(job_id):
        return Started(**call_header(), method="server.execution_started",
                       arguments=ExecutionIdentity(job_id=job_id, assignment_token="token"))

    first, same_job, other_job = (started(job) for job in (1, 1, 2))
    # A single full envelope still leaves room to dispatch an independent job.
    same_envelope = [started(1) for _ in range(MAX_PAYLOAD_ITEMS - 1)]

    async def ignore(*args):
        pass

    async def handle(item, message):
        seen.append(item)
        if item == first:
            entered.set()
            try:
                await release.wait()
            finally:
                finished.set()
        elif item == other_job:
            sibling.set()
        elif item == same_job:
            ordered.set()

    class Callbacks:
        def bind(self, routes):
            routes.configure(opened=ignore, message_scope=lambda _: nullcontext(), unmatched_reply=ignore, validation_error=ignore)
            routes.register(first.method, Started, handle)

    gateway = Gateway()
    server = asyncio.create_task(gateway.serve("peer", session, Callbacks(), replace=False))
    try:
        await socket.incoming.put(worker_message(first, *same_envelope, epoch="epoch").model_dump_json())
        await asyncio.wait_for(entered.wait(), 1)
        for item in (same_job, other_job):
            await socket.incoming.put(worker_message(item, epoch="epoch").model_dump_json())
        await asyncio.wait_for(sibling.wait(), 1)
        assert seen == [first, other_job]
        if not close_while_blocked:
            release.set()
            await asyncio.wait_for(ordered.wait(), 1)
            assert seen == [first, other_job, *same_envelope, same_job]
    finally:
        await gateway.close()
        await asyncio.gather(server, return_exceptions=True)
    assert finished.is_set()
    assert ordered.is_set() != close_while_blocked


async def test_handler_can_await_round_trip_on_its_own_connection():
    socket = Socket()
    session = make_session(socket)
    gateway = Gateway[Packet, Packet]()
    received = asyncio.get_running_loop().create_future()

    async def ignore(*args):
        pass

    async def handle(item, message):
        call = query(item.value)
        registration = gateway.get("peer")
        assert registration is not None
        result, _ = await request_reply(registration, call, Reply, packet(call), timeout=1)
        received.set_result(result.value)

    class Callbacks:
        def bind(self, routes):
            routes.configure(opened=ignore, message_scope=lambda _: nullcontext(), unmatched_reply=ignore, validation_error=ignore)
            routes.register("test.event", Call, handle)

    server = asyncio.create_task(gateway.serve("peer", session, Callbacks(), replace=False))
    try:
        socket.incoming.put_nowait(packet(event("question")).model_dump_json())
        outgoing = Packet.model_validate_json(await asyncio.wait_for(socket.sent.get(), 1))
        call, = outgoing.payload
        socket.incoming.put_nowait(packet(reply(call, "answer")).model_dump_json())
        assert await asyncio.wait_for(received, 1) == "answer"
    finally:
        await gateway.close()
        await asyncio.gather(server, return_exceptions=True)


def test_registration_is_exact_frozen_and_direction_local():
    async def callback(item, message):
        pass

    routes = Dispatcher[Packet]()
    for name in ("*", "test.*", "event", "test.a.b", " Test.event", "Test.event"):
        with pytest.raises(ValueError):
            routes.register(name, Call, callback)
    routes.register("test.event", Call, callback)
    with pytest.raises(ValueError, match="duplicate"):
        routes.register("test.event", Call, callback)
    with pytest.raises(TypeError, match="request"):
        routes.register("test.query", Reply, callback)
    routes.configure(
        opened=lambda: callback(None, None),
        message_scope=lambda _: nullcontext(),
        unmatched_reply=callback,
        validation_error=callback,
    )
    routes.freeze()
    with pytest.raises(RuntimeError):
        routes.register("test.query", Call, callback)


@pytest.mark.parametrize("registered", [False, True])
async def test_reply_hook_runs_after_correlation_before_original_caller(registered):
    # Two simultaneous calls of the same method must reach different callers. A hook
    # may reject a correlated reply without either Future receiving an unvalidated result.
    # A same-method request route must not intercept either reply.
    first, second = query("first"), query("second")
    seen = []
    routes = Dispatcher[Packet]()

    async def unexpected(*args):
        pytest.fail("unexpected request or lifecycle dispatch")

    async def unmatched(item, message):
        seen.append("unmatched")

    async def hook(item, message):
        seen.append("hook:" + item.value)
        if item.value == "invalid":
            raise ValueError("invalid reply")

    async def deliver_first(item, message):
        seen.append("first:" + item.value)
        routes.forget_reply(first.message_id)

    async def deliver_second(item, message):
        seen.append("second:" + item.value)
        routes.forget_reply(second.message_id)

    if registered:
        routes.register(first.method, Call, unexpected)
    routes.configure(
        opened=unexpected,
        message_scope=lambda _: nullcontext(),
        unmatched_reply=unmatched,
        validation_error=unexpected,
        unrouted=unexpected,
    )
    routes.freeze()
    routes.expect_reply(first, Reply, deliver_first, on_reply=hook)
    routes.expect_reply(second, Reply, deliver_second, on_reply=hook)

    # A queued reply cannot be delivered to a new owner that reused the invocation ID.
    previous = routes.route(packet(reply(first)))
    routes.forget_reply(first.message_id)
    routes.expect_reply(first, Reply, deliver_first, on_reply=hook)
    await previous.run()

    unrelated = reply(query())
    await routes.route(packet(unrelated)).run()
    invalid = reply(first, "invalid")
    with pytest.raises(ValueError, match="invalid reply"):
        await routes.route(packet(invalid)).run()
    for request in (second, first, first):
        response = reply(request)
        await routes.route(packet(response)).run()
    assert seen == [
        "unmatched",
        "unmatched",
        "hook:invalid",
        "hook:second",
        "second:second",
        "hook:first",
        "first:first",
        "unmatched",
    ]
