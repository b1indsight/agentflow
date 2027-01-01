"""Exact request routes, reply ownership and lifecycle hooks for one connection."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from functools import partial
from typing import Protocol, get_args

from app.communication.reactions import Reaction, Ready
from app.contracts.protocol.common import (
    PayloadValidationError,
    ToolCall,
    ToolResult,
    ValidationErrorResult,
    message_header,
    result_header,
)
from app.contracts.protocol.execution import ExecuteRequest
from app.contracts.protocol.messages import (
    Message,
    ServerMessage,
    WorkerMessage,
    reaction_job,
)
from app.contracts.protocol.workspace import ProvisionResult, RepositoryDemand, SyncSkills
from app.contracts.validation import RejectedMessage


class SessionCallbacks[Incoming: Message](Protocol):
    def bind(self, routes: Dispatcher[Incoming]) -> None: ...


@dataclass(frozen=True)
class ReplyReceiver[Incoming: Message]:
    method: str
    model: type[ToolResult]
    deliver: Callable[[ToolResult, Incoming], Awaitable[None]]
    on_rejected: Callable[[str], Awaitable[None]] | None
    on_closed: Callable[[], None] | None
    job_id: int | None


class Dispatcher[Incoming: Message]:
    """Route requests by method and return replies to their original call owner.

    Business calls register a reply receiver before sending. Correlation precedes the
    optional on_reply hook, then delivery; caller lifetimes and authority stay with the
    owner. Every envelope uses the same dispatch and correlation path.
    """

    def __init__(self, record_activity: Callable[[], None] | None = None) -> None:
        self._record_activity = record_activity
        self._callbacks: dict[str, Callable[[ToolCall, Incoming], Awaitable[None]]] = {}
        self._replies: dict[str, ReplyReceiver[Incoming]] = {}
        self._before_wait: list[Callable[[], Awaitable[None]]] = []
        self._configured = False
        self._frozen = False
        self.opened: Callable[[], Awaitable[None]]
        self.message_scope: Callable[[Incoming], AbstractAsyncContextManager[bool | None]]
        self.unmatched_reply: Callable[[ToolResult, Incoming], Awaitable[None]]
        self.validation_error: Callable[[ValidationErrorResult, Incoming], Awaitable[None]]
        self.published: Callable[[], None] | None = None
        self.poll: Callable[[], Awaitable[float | None]] | None = None
        self.item_scope: Callable[[ToolCall | ToolResult], AbstractAsyncContextManager[None]] | None = None
        self.disconnected: Callable[[Exception], Awaitable[None]] | None = None
        self.failed: Callable[[Exception], Awaitable[int]] | None = None
        self.closed: Callable[[], None] | None = None
        self.unrouted: Callable[[ToolCall, Incoming], Awaitable[None]] | None = None
        self.rejected: Callable[[RejectedMessage], Ready] | None = None

    def register[Item: ToolCall](
        self,
        route: str,
        model: type[Item],
        callback: Callable[[Item, Incoming], Awaitable[None]],
    ) -> None:
        if self._frozen:
            raise RuntimeError("message routes are frozen")
        if not issubclass(model, ToolCall):
            raise TypeError("only request models can register a method route")
        self._check_method(route, model)
        if route in self._callbacks:
            raise ValueError("duplicate message route")

        async def invoke(item: ToolCall, message: Incoming) -> None:
            if isinstance(item, model):
                await callback(item, message)
            else:
                raise TypeError("message does not match registered route model")

        self._callbacks[route] = invoke

    def register_unrouted(self, callback: Callable[[ToolCall, Incoming], Awaitable[None]]) -> None:
        if self._frozen:
            raise RuntimeError("message routes are frozen")
        if self.unrouted is not None:
            raise ValueError("duplicate unrouted handler")
        self.unrouted = callback

    def expect_reply[Reply: ToolResult](
        self,
        call: ToolCall,
        model: type[Reply],
        deliver: Callable[[Reply, Incoming], Awaitable[None]],
        *,
        on_reply: Callable[[Reply, Incoming], Awaitable[None]] | None = None,
        on_rejected: Callable[[str], Awaitable[None]] | None = None,
        on_closed: Callable[[], None] | None = None,
    ) -> None:
        """Bind this invocation before writing it, independently of frozen request routes.

        on_reply may validate or observe the matched reply; raising prevents delivery.
        on_rejected handles a validation failure only after the connection authorizes it.
        on_closed opts a temporary caller into failure when this connection is cleared.
        The owner forgets the receiver when its protocol finishes (not necessarily on
        the first reply), preserving idempotent result/stop receipts until acceptance.
        No Future, cancellation or replay policy is owned here.
        """
        if not self._configured:
            raise RuntimeError("session callbacks are not configured")
        if not issubclass(model, ToolResult) or issubclass(model, ValidationErrorResult):
            raise TypeError("reply receiver requires an ordinary result model")
        self._check_method(call.method, model)
        if call.message_id in self._replies:
            raise ValueError("duplicate reply receiver")

        async def invoke(item: ToolResult, message: Incoming) -> None:
            assert isinstance(item, model)  # dispatch checked the registered model.
            if on_reply is not None:
                await on_reply(item, message)
            await deliver(item, message)

        self._replies[call.message_id] = ReplyReceiver(
            call.method, model, invoke, on_rejected, on_closed, reaction_job(call)
        )

    async def reject_reply(self, reply: ToolResult, reason: str) -> bool:
        """Notify the original caller after the owner validates the whole message.

        Only headers are trusted here: a malformed reply cannot match its result model.
        Receivers without a rejection callback retain the connection owner's error policy.
        """
        if not self._frozen:
            raise RuntimeError("message routes are not frozen")
        entry = self._replies.get(reply.reply_to)
        if entry is None or entry.method != reply.method or entry.on_rejected is None:
            return False
        await entry.on_rejected(reason)
        return True

    async def validation_reply[Envelope: (ServerMessage, WorkerMessage)](
        self, message: RejectedMessage, envelope: type[Envelope], *, reason: str = "message payload failed validation",
    ) -> Envelope:
        """Fail temporary callers and acknowledge each item in an authorized rejected batch."""
        for item in message.payload:
            if isinstance(item, ToolResult):
                await self.reject_reply(item, reason)
        return envelope(
            **message_header(message.connection_epoch), control=None,
            payload=[ValidationErrorResult(
                **result_header(item.message_id), method=item.method,
                error=PayloadValidationError(code="validation_error", message="message payload failed validation"),
            ) for item in message.payload],
        )

    def forget_reply(self, message_id: str) -> None:
        self._replies.pop(message_id, None)

    def clear_replies(self) -> None:
        """Withdraw receivers, notifying only callers that opted into connection closure."""
        replies, self._replies = self._replies, {}
        for receiver in replies.values():
            if receiver.on_closed is not None:
                receiver.on_closed()

    def before_wait(self, callback: Callable[[], Awaitable[None]]) -> None:
        """Mount an observer reconciler on the lifecycle driver."""
        if self._frozen:
            raise RuntimeError("message routes are frozen")
        self._before_wait.append(callback)

    async def prepare(self) -> None:
        """Reconcile independently mounted observers before the driver waits again."""
        if not self._frozen:
            raise RuntimeError("message routes are not frozen")
        for callback in self._before_wait:
            await callback()

    @staticmethod
    def _check_method(route: str, model: type[ToolCall | ToolResult]) -> None:
        methods = get_args(model.model_fields["method"].annotation)
        if not re.fullmatch(r"[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*", route) or (
            methods and route not in methods
        ):
            raise ValueError("route does not match its item model")

    def configure(
        self,
        *,
        opened: Callable[[], Awaitable[None]],
        message_scope: Callable[[Incoming], AbstractAsyncContextManager[bool | None]],
        unmatched_reply: Callable[[ToolResult, Incoming], Awaitable[None]],
        validation_error: Callable[[ValidationErrorResult, Incoming], Awaitable[None]],
        published: Callable[[], None] | None = None,
        poll: Callable[[], Awaitable[float | None]] | None = None,
        item_scope: Callable[[ToolCall | ToolResult], AbstractAsyncContextManager[None]] | None = None,
        failed: Callable[[Exception], Awaitable[int]] | None = None,
        disconnected: Callable[[Exception], Awaitable[None]] | None = None,
        closed: Callable[[], None] | None = None,
        unrouted: Callable[[ToolCall, Incoming], Awaitable[None]] | None = None,
        rejected: Callable[[RejectedMessage], Ready] | None = None,
    ) -> None:
        """Run each envelope's payload handlers inside its owner's message scope."""
        if self._configured or self._frozen:
            raise RuntimeError("session callbacks already configured")
        if unrouted is not None:
            self.register_unrouted(unrouted)
        self.opened, self.message_scope = opened, message_scope
        self.unmatched_reply = unmatched_reply
        self.validation_error = validation_error
        self.published, self.poll = published, poll
        self.item_scope = item_scope
        self.failed, self.closed = failed, closed
        self.disconnected = disconnected
        self.rejected = rejected
        self._configured = True

    def freeze(self) -> None:
        if not self._configured:
            raise RuntimeError("session lifecycle is not configured")
        self._frozen = True

    def route(self, message: Incoming) -> Reaction:
        """Resolve the entire envelope now. Its hooks and handlers run on the reaction task."""
        items = [(item, self._select(item, message)) for item in message.payload]
        keys: set[int | str] = set()
        fence = message.control in {"register", "registered", "error"}
        if message.control == "inventory":
            keys.add("inventory")
        for item, _ in items:
            if isinstance(item, (RepositoryDemand, ProvisionResult)):
                # All provisioning calls publish to the same connection inventory.
                keys.add("inventory")
            if isinstance(item, SyncSkills) or (isinstance(item, ExecuteRequest) and item.arguments.journaled):
                # Order source announcements with workspace starts, without delaying unrelated replies.
                keys.add("skills")
            if isinstance(item, ValidationErrorResult):
                fence = True
            key = reaction_job(item)
            if isinstance(item, ToolResult):
                keys.add(item.reply_to)
                if key is None and (receiver := self._replies.get(item.reply_to)) is not None:
                    key = receiver.job_id
            else:
                keys.add(item.message_id)
            if key is not None:
                keys.add(key)

        async def react() -> None:
            async with self.message_scope(message) as active:
                for item, handle in items:
                    if self.item_scope is None:
                        await handle()
                    else:
                        async with self.item_scope(item):
                            await handle()
            if active and self._record_activity is not None:
                self._record_activity()

        return Reaction(None if fence else frozenset(keys), react)

    def _select(self, item: ToolCall | ToolResult, message: Incoming) -> Ready:
        """Select a handler without executing user code."""
        if not self._frozen:
            raise RuntimeError("message routes are not frozen")
        if isinstance(item, ValidationErrorResult):
            return partial(self.validation_error, item, message)
        if isinstance(item, ToolResult):
            return partial(self._deliver_reply, self._replies.get(item.reply_to), item, message)
        callback = self._callbacks.get(item.method, self.unrouted)
        if callback is None:
            async def missing() -> None:
                raise ValueError("unregistered message route")
            return missing
        return partial(callback, item, message)

    async def _deliver_reply(
        self, entry: ReplyReceiver[Incoming] | None, item: ToolResult, message: Incoming
    ) -> None:
        # A timeout, retry or close can retire the selected receiver before execution.
        if (entry is None or self._replies.get(item.reply_to) is not entry
                or item.method != entry.method or not isinstance(item, entry.model)):
            await self.unmatched_reply(item, message)
        else:
            await entry.deliver(item, message)
