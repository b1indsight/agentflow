"""Shared in-memory sockets, scripted peers, executor stubs, and fake subprocesses."""

from __future__ import annotations

import asyncio
import inspect
import sys
from collections.abc import AsyncIterator, Callable, Mapping, Sequence
from typing import Any

from fastapi import WebSocketDisconnect
from pydantic import BaseModel
from websockets.datastructures import Headers
from websockets.http11 import Response

from app.contracts.protocol import execution, messages
from app.contracts.protocol.tools import FlowToolRequest
from app.domain.delivery_models import DeliveryReceipt, PreparedDelivery
from tests import wire

type WireFrame = str | BaseModel | Exception
type Hook = Callable[..., Any]


def _frame(value: WireFrame) -> str:
    if isinstance(value, Exception): raise value
    return value if isinstance(value, str) else value.model_dump_json()


def _headers(worker_id: str, token: str, headers: Mapping[str, str] | None) -> dict[str, str]:
    if headers is not None: return dict(headers)
    return {"x-flowtool-worker-id": worker_id, "authorization": f"Bearer {token}"}


async def _call(fn: Hook | None, *args: Any) -> Any:
    if fn is None: return None
    res = fn(*args)
    return await res if inspect.isawaitable(res) else res


class Socket:
    """In-memory Transport/WorkerSocket backed by asyncio queues with concurrency checks."""

    def __init__(
        self, incoming_queue: asyncio.Queue[Any] | None = None,
        outgoing_queue: asyncio.Queue[Any] | None = None, worker_id: str = "worker-1", *,
        token: str = "worker-secret", headers: Mapping[str, str] | None = None,
        incoming: Sequence[WireFrame] = (), on_send: Hook | None = None,
        after_send: Hook | None = None, on_close: Hook | None = None, close_error: bool = False,
    ) -> None:
        self.incoming: asyncio.Queue[str | Exception] = incoming_queue or asyncio.Queue()
        self.sent: asyncio.Queue[str | Exception] = outgoing_queue or asyncio.Queue()
        self.headers = _headers(worker_id, token, headers)
        self.closed: int | None = None
        self.accepted, self.reading, self.writing = False, False, False
        self.write_started, self.release_write = asyncio.Event(), asyncio.Event()
        self.release_write.set()
        self._on_send, self._after_send, self._on_close = on_send, after_send, on_close
        self._close_error = close_error
        for item in incoming:
            self.incoming.put_nowait(item if isinstance(item, Exception) else _frame(item))

    async def accept(self, *, headers: list[tuple[bytes, bytes]]) -> None: self.accepted = True
    async def send_raw(self, raw: str) -> None: await self.sent.put(raw)
    async def close(self, code: int = 1000) -> None:
        self.closed = code
        await _call(self._on_close, self, code)
        if self._close_error:
            await self.incoming.put(ConnectionError(f"worker closed: {code}"))
            await self.sent.put(ConnectionError(f"controller closed: {code}"))

    async def send_text(self, raw: str) -> None:
        assert not self.writing, "concurrent transport writer"
        self.writing = True
        self.write_started.set()
        try:
            await self.release_write.wait()
            if await _call(self._on_send, self, raw) is True: return
            await self.sent.put(raw)
            await _call(self._after_send, self, raw)
        finally: self.writing = False

    async def receive_text(self) -> str:
        assert not self.reading, "concurrent transport reader"
        self.reading = True
        try: return _frame(await self.incoming.get())
        finally: self.reading = False


QueueSocket = Socket


class QueueConnection:
    """Worker-side Connection backed by asyncio queues, with optional hooks."""

    def __init__(
        self, worker_to_serve: asyncio.Queue[Any] | None = None,
        serve_to_worker: asyncio.Queue[Any] | None = None, *,
        on_send: Hook | None = None, after_send: Hook | None = None, on_recv: Hook | None = None,
    ) -> None:
        self.outgoing: asyncio.Queue[Any] = worker_to_serve or asyncio.Queue()
        self.incoming: asyncio.Queue[Any] = serve_to_worker or asyncio.Queue()
        self._on_send, self._after_send, self._on_recv = on_send, after_send, on_recv

    async def send_raw(self, data: str) -> None: await self.outgoing.put(data)
    async def close(self, code: int = 1000) -> None: return None
    async def send(self, data: str) -> None:
        await _call(self._on_send, self, data)
        await self.outgoing.put(data)
        await _call(self._after_send, self, data)

    async def recv(self) -> str:
        while True:
            raw = _frame(await self.incoming.get())
            if self._on_recv is None: return raw
            if (result := await _call(self._on_recv, self, raw)) is not None: return str(result)

    async def receive_message(self) -> messages.WorkerMessageUnion:
        async with asyncio.timeout(5):
            while True:
                msg = messages.parse_worker_message(await self.outgoing.get())
                if msg.control is not None or msg.payload: return msg


def queue_pair(
    worker_id: str = "worker-1", *, token: str = "worker-secret",
    headers: Mapping[str, str] | None = None, socket_on_send: Hook | None = None,
    conn_on_send: Hook | None = None, conn_after_send: Hook | None = None,
    conn_on_recv: Hook | None = None, close_error: bool = False,
) -> tuple[Socket, QueueConnection]:
    w2s, s2w = asyncio.Queue[Any](), asyncio.Queue[Any]()
    return (
        Socket(w2s, s2w, worker_id, token=token, headers=headers,
               after_send=socket_on_send, close_error=close_error),
        QueueConnection(w2s, s2w, on_send=conn_on_send,
                        after_send=conn_after_send, on_recv=conn_on_recv),
    )


class _ScriptedPeer:
    """Shared stepping, queueing, hook, and disconnect logic for scripted peers."""

    def __init__(
        self, *, incoming: Sequence[WireFrame] | None = None,
        script: Callable[[Any], AsyncIterator[WireFrame]] | None = None, hold: bool = False,
        use_queue: bool = False, disconnect_error: Exception | None = None,
        on_send: Hook | None = None, on_close: Hook | None = None,
    ) -> None:
        self.sent: list[str] = []
        self.messages_sent: list[Any] = []
        self.closed: int | None = None
        self.queue: asyncio.Queue[WireFrame] = asyncio.Queue()
        self._queued = use_queue or incoming is not None
        self._disconnect_error = disconnect_error or ConnectionError("script complete")
        if incoming is not None:
            self.enqueue(*incoming)
            if not use_queue and not hold: self.queue.put_nowait(self._disconnect_error)
        self._iter: AsyncIterator[WireFrame] | None = None
        self._script, self._hold = script, hold
        self._on_send, self._on_close, self._step = on_send, on_close, 0

    def enqueue(self, *items: WireFrame) -> None:
        for item in items: self.queue.put_nowait(item)
    def sent_items(self) -> list[Any]: return [i for m in self.messages_sent for i in m.payload]
    async def close(self, code: int = 1000) -> None:
        self.closed = code
        await _call(self._on_close, self, code)

    async def _send_parsed(self, data: str, parse: Callable[[str], Any]) -> Any:
        msg = parse(data)
        await _call(self._on_send, self, data, msg)
        self.sent.append(data)
        self.messages_sent.append(msg)
        return msg

    async def _finish(self) -> str:
        if self._hold: await asyncio.Event().wait()
        raise self._disconnect_error

    async def _recv(self) -> str:
        if self._script is not None:
            self._iter = self._iter or self._script(self)
            try: return _frame(await anext(self._iter))
            except StopAsyncIteration: return await self._finish()
        if self._queued: return _frame(await self.queue.get())
        self._step += 1
        return await self._default_step()

    async def _default_step(self) -> str: raise self._disconnect_error


class ScriptedSocket(_ScriptedPeer):
    """Script an external worker peer while the server owns assignment/result transitions."""

    def __init__(
        self, *, worker_id: str = "worker-1", token: str = "worker-secret",
        registration: messages.Register | None = None, wait_forever: bool = False,
        disconnect_error: Exception | None = None, **peer: Any,
    ) -> None:
        super().__init__(
            hold=wait_forever, disconnect_error=disconnect_error or WebSocketDisconnect(), **peer,
        )
        self.worker_id, self.accepted = worker_id, False
        self.registration = registration or wire.register_message(worker_id)
        self.headers = _headers(worker_id, token, None)
        self.registered, self.assignment_sent, self.stop_sent = (
            asyncio.Event(), asyncio.Event(), asyncio.Event(),
        )

    async def accept(self, *, headers: list[tuple[bytes, bytes]]) -> None: self.accepted = True
    def sent_messages(self) -> list[messages.ServerMessageUnion]: return list(self.messages_sent)
    def registered_message(self) -> messages.Registered:
        return next(m for m in self.messages_sent if isinstance(m, messages.Registered))
    def registered_epoch(self) -> str:
        epoch = self.registered_message().connection_epoch
        assert epoch is not None
        return epoch
    def assignment(self) -> tuple[execution.AssignmentArguments, str]:
        return next((i.arguments, m.connection_epoch) for m in self.messages_sent for i in m.payload
                    if isinstance(i, execution.ExecuteRequest) and isinstance(i.arguments, execution.AssignmentArguments)
                    and m.connection_epoch is not None)
    def stop_epoch(self) -> str:
        return next(m.connection_epoch for m in self.messages_sent if m.connection_epoch
                    and any(isinstance(i, execution.StopExecution) for i in m.payload))

    async def send_text(self, data: str) -> None:
        msg = await self._send_parsed(data, messages.parse_server_message)
        if isinstance(msg, messages.Registered): self.registered.set()
        if any(isinstance(i, execution.ExecuteRequest) for i in msg.payload): self.assignment_sent.set()
        if any(isinstance(i, execution.StopExecution) for i in msg.payload): self.stop_sent.set()

    receive_text = _ScriptedPeer._recv

    async def _default_step(self) -> str:
        if self._step == 1: return self.registration.model_dump_json()
        if self._hold: return await self._finish()
        await self.assignment_sent.wait()
        work, epoch = self.assignment()
        if self._step == 2:
            return wire.worker_message(
                wire.started_item(work.job_id, work.assignment_token), epoch=epoch,
            ).model_dump_json()
        if self._step == 3:
            done = execution.Succeeded(
                job_id=work.job_id, assignment_token=work.assignment_token,
                result=execution.CodingResult(session_id="session-1", last_message="failed", exit_code=1),
            )
            return wire.worker_message(*wire.terminal_items(done), epoch=epoch).model_dump_json()
        raise self._disconnect_error


class ScriptedConnection(_ScriptedPeer):
    """Script a controller peer while a WorkerRuntime owns execution and journal state."""

    def __init__(
        self, work: execution.AssignmentArguments | None = None, *, epoch: str = "epoch-1",
        auto_accept_tool: DeliveryReceipt | None = None, worker_id: str = "worker-1", **peer: Any,
    ) -> None:
        super().__init__(**peer)
        self.response = Response(101, "Switching Protocols", Headers({"X-FlowTool-Worker-ID": worker_id}))
        self.work, self.epoch = work or wire.assignment_args(), epoch
        self.result_ready, self.tool_ready, self.stop_ready = (
            asyncio.Event(), asyncio.Event(), asyncio.Event(),
        )
        self.result_request: execution.AcceptResultRequest | None = None
        self.tool_requests: list[FlowToolRequest] = []
        self.accepted, self._auto_accept_tool = False, auto_accept_tool

    def accept_result(self, *, epoch: str | None = None) -> messages.ServerMessage:
        assert self.result_request is not None
        return wire.accepted_message(self.result_request, epoch or self.epoch)
    def tool_response(self, result: DeliveryReceipt | None = None, *,
                      epoch: str | None = None) -> messages.ServerMessage:
        return wire.tool_response_message(
            self.tool_requests[-1], result or PreparedDelivery(head_sha="abc", delivery_version=1),
            epoch=epoch or self.epoch,
        )

    async def send(self, data: str) -> None:
        msg = await self._send_parsed(data, messages.parse_worker_message)
        for item in msg.payload:
            if isinstance(item, execution.AcceptResultRequest):
                self.result_request = item
                self.result_ready.set()
            if isinstance(item, FlowToolRequest):
                self.tool_requests.append(item)
                self.tool_ready.set()
            if isinstance(item, execution.StopResult): self.stop_ready.set()

    recv = _ScriptedPeer._recv

    async def _default_step(self) -> str:
        if self._step == 1: return wire.registered(self.epoch).model_dump_json()
        if self._step == 2: return wire.assignment_message(self.work, self.epoch).model_dump_json()
        if self._auto_accept_tool is not None and self._step == 3:
            await self.tool_ready.wait()
            return wire.tool_response_message(
                self.tool_requests[0], self._auto_accept_tool, epoch=self.epoch,
            ).model_dump_json()
        if not self.accepted:
            await self.result_ready.wait()
            assert self.result_request is not None
            self.accepted = True
            return wire.accepted_message(self.result_request, self.epoch).model_dump_json()
        raise self._disconnect_error


class StubExecutor:
    """Hookable async executor stub for worker lifecycle and protocol tests."""

    def __init__(
        self, fn: Callable[[execution.ExecutionTask, Any, Any], Any] | None = None, *,
        result: execution.ExecutionResult | None = None, error: Exception | None = None,
        expect_repo: str | None = None, block_forever: bool = False,
    ) -> None:
        self._fn, self._error = fn, error
        self._result = result or execution.CodingResult(session_id="session-1", last_message="done", exit_code=0)
        self._expect_repo, self._block_forever = expect_repo, block_forever
        self.invocations, self.started, self.cancelled = 0, asyncio.Event(), asyncio.Event()

    async def execute(
        self, task: execution.ExecutionTask, secret: Any = None, *, context: Any, tool_caller: Any = None,
    ) -> execution.ExecutionResult:
        self.invocations += 1
        self.started.set()
        if self._expect_repo is not None:
            assert isinstance(task, execution.CodingTask) and task.repo == self._expect_repo
        try:
            if self._fn is not None: return await self._fn(task, secret, tool_caller)
            if self._block_forever: await asyncio.Event().wait()
            if self._error is not None: raise self._error
            return self._result
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


# Scripted CLI processes share the handshake but control their own turn timing and output.
CODEX_HANDSHAKE = """
def read(method):
    msg = json.loads(input())
    assert msg["method"] == method
    return msg["params"]

def send(**msg):
    print(json.dumps(msg), flush=True)

read("initialize")
send(id=1, result={})
read("initialized")
"""


def python_cli(monkeypatch, binary, script):
    """Run a scripted CLI through the current interpreter with real pipes and process groups."""
    spawn = asyncio.create_subprocess_exec

    async def launch(command, *args, **kwargs):
        if command == binary:
            return await spawn(sys.executable, "-c", script, *args, **kwargs)
        return await spawn(command, *args, **kwargs)

    monkeypatch.setattr(asyncio, "create_subprocess_exec", launch)


def pipe(data: bytes = b"") -> asyncio.StreamReader:
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    reader.feed_eof()
    return reader


class _FakeStdin:
    def __init__(self) -> None:
        self._closed = False

    def write(self, _data: bytes) -> None:
        pass

    def is_closing(self) -> bool:
        return self._closed

    def close(self) -> None:
        self._closed = True

    async def drain(self) -> None:
        pass

    async def wait_closed(self) -> None:
        pass


class FakeProcess:
    """Minimal asyncio subprocess fake supporting piped output or blocking reads."""

    def __init__(
        self, stdout: bytes | Any = b"", stderr: bytes | Any = b"", *,
        returncode: int | None = 0, pid: int = 999999999,
        block_on: asyncio.Event | None = None, on_wait: Hook | None = None,
    ) -> None:
        self.pid, self.returncode, self._on_wait = pid, returncode, on_wait
        self.stdin: Any = _FakeStdin()
        if block_on is not None:
            async def _read(_size: int = -1) -> bytes:
                # The initial read blocks until cancelled. Cleanup then drains to EOF.
                if not block_on.is_set():
                    block_on.set()
                    await asyncio.Future()
                return b""
            stream = type("_Stream", (), {"read": staticmethod(_read)})()
            self.stdout: Any = stream
            self.stderr: Any = stream if stderr == b"" else pipe(stderr)
        else:
            self.stdout = pipe(stdout) if isinstance(stdout, bytes) else stdout
            self.stderr = pipe(stderr) if isinstance(stderr, bytes) else stderr

    async def wait(self) -> int | None:
        await _call(self._on_wait)
        return self.returncode
