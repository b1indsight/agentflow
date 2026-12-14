"""Bounded critical response history scoped to one worker connection."""

from collections.abc import Awaitable, Callable

from app.contracts.protocol.common import MAX_PAYLOAD_ITEMS, ToolResult, ValidationErrorResult
from app.contracts.protocol.execution import (
    AcceptResultRequest,
    AcceptResultResponse,
    AcceptStop,
    RecoveryRejected,
    StopAccepted,
    accept_result_id,
    accept_stop_id,
)
from app.contracts.protocol.messages import ServerPayload


class CriticalReplies:
    def __init__(self, send: Callable[[ServerPayload], Awaitable[bool]]) -> None:
        self._send = send
        self._sent: dict[str, AcceptResultResponse | StopAccepted | RecoveryRejected] = {}

    def confirmed_stop(self, job_id: int, token: str) -> bool:
        return any(isinstance(reply, StopAccepted) and (reply.result.job_id, reply.result.assignment_token)
                   == (job_id, token) for reply in self._sent.values())

    def was_rejected(self, error: ValidationErrorResult) -> bool:
        return any(reply.message_id == error.reply_to and reply.method == error.method for reply in self._sent.values())

    async def replay(self, call: AcceptStop | AcceptResultRequest) -> bool:
        """Only replay final receipts whose complete execution identity matches the incoming call."""
        reply = self._sent.get(call.message_id)
        if isinstance(call, AcceptStop) and isinstance(reply, StopAccepted):
            matches = (call.message_id == accept_stop_id(call.arguments.receipt_id)
                       and reply.result.model_dump() == call.arguments.model_dump(exclude={"receipt_id"}))
        elif isinstance(call, AcceptResultRequest) and isinstance(reply, AcceptResultResponse):
            args = call.arguments
            matches = (call.message_id == accept_result_id(args.result_id)
                       and (args.job_id, args.assignment_token) == (reply.result.job_id, reply.result.assignment_token))
        else:
            return False
        if matches:
            await self._send(reply)
        return matches

    async def send(self, item: ServerPayload) -> bool:
        if not isinstance(item, (AcceptResultResponse, StopAccepted, RecoveryRejected)):
            return await self._send(item)
        key = item.reply_to if isinstance(item, ToolResult) else item.message_id
        if previous := self._sent.get(key):
            return await self._send(previous)
        self._sent[key] = item
        if len(self._sent) > MAX_PAYLOAD_ITEMS * 2:
            del self._sent[next(iter(self._sent))]
        try:
            return await self._send(item)
        except BaseException:
            self._sent.pop(key, None)
            raise
