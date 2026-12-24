"""Stdio JSON-RPC protocol driver for one isolated Codex App Server execution."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path

from loguru import logger

from app.contracts.conversation import CODEX_THREAD_ID
from app.domain.models import CodingExecutionResult, SessionUnavailable
from app.worker.agents.base import redact_execution_result
from app.worker.agents.cli_process import run_cli_process
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.history_store import HistoryStore

# Suppress redundant per-token streaming deltas until live streaming is wired up,
# keeping bounded RPC stdout volume comparable to `codex exec --json`.
_OPT_OUT_NOTIFICATIONS = (
    "item/agentMessage/delta",
    "item/commandExecution/outputDelta",
    "item/fileChange/outputDelta",
    "item/reasoning/textDelta",
    "item/reasoning/summaryTextDelta",
    "item/plan/delta",
)

STARTUP_RETRY_DELAY = 0.25


class _ProtocolError(Exception):
    pass


def _extract_answer(item: object) -> str | None:
    if (isinstance(item, dict) and item.get("type") == "agentMessage"
            and item.get("phase") != "commentary" and isinstance(item.get("text"), str)):
        return item["text"]
    return None


def _turn_error_detail(turn: dict) -> str:
    error = turn.get("error")
    if isinstance(error, dict):
        message, details = error.get("message"), error.get("additionalDetails")
        if isinstance(message, str) and message:
            if isinstance(details, str) and details and details not in message:
                return f"{message} ({details})"
            return message
        if isinstance(details, str) and details:
            return details
    return "Turn interrupted" if turn.get("status") == "interrupted" else "Turn did not complete"


@dataclass(repr=False)
class _Turn:
    """Drive a single turn. Only the matching terminal event can commit its answer."""

    session_id: str | None
    thread: dict
    turn: dict
    report: Callable[[str], None] | None
    history: HistoryStore | None
    converter: CodexHistoryConverter
    pending: int = 1
    turn_submitted: bool = False
    turn_id: str | None = None
    answer: str | None = None
    completed: bool = False
    buffer: bytearray = field(default_factory=bytearray)
    writer: asyncio.StreamWriter | None = None

    def connect(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.send("initialize", {
            "clientInfo": {"name": "agentflow", "version": "1"},
            "capabilities": {"optOutNotificationMethods": list(_OPT_OUT_NOTIFICATIONS)},
        })

    def send(self, method: str, params: dict) -> None:
        assert self.writer is not None
        if self.writer.is_closing():
            return
        request: dict = {"method": method, "params": params}
        if method != "initialized":
            request["id"] = self.pending
        try:
            self.writer.write(json.dumps(request).encode() + b"\n")
        except (BrokenPipeError, ConnectionResetError):
            pass

    async def receive(self, chunk: bytes) -> None:
        self.buffer.extend(chunk)
        while not self.completed and (end := self.buffer.find(b"\n")) >= 0:
            line = self.buffer[:end]
            del self.buffer[:end + 1]
            try:
                message = json.loads(line)
                if not isinstance(message, dict):
                    raise _ProtocolError
                if "id" in message:
                    self.response(message)
                elif self.turn_id and message.get("method") in ("item/completed", "turn/completed"):
                    await self.event(message)
            except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                raise _ProtocolError from None

    def response(self, message: dict) -> None:
        # This noninteractive backend never grants server-initiated approval or tool requests.
        if "method" in message:
            raise _ProtocolError(f"Unexpected server request: {message['method']}")
        if message["id"] != self.pending or not self.pending:
            raise _ProtocolError("Unexpected RPC response")
        if "error" in message:
            error = message["error"]
            if (self.pending == 2 and self.session_id and error.get("code") == -32600
                    and error.get("message") == f"no rollout found for thread id {self.session_id}"):
                raise SessionUnavailable("Codex rejected the saved session before execution")
            raise _ProtocolError(error.get("message") or "Request rejected")
        result = message["result"]
        if not isinstance(result, dict):
            raise _ProtocolError
        if self.pending == 1:
            self.send("initialized", {})
            self.pending = 2
            self.send("thread/resume" if self.session_id else "thread/start", self.thread)
        elif self.pending == 2:
            sid = result["thread"]["id"]
            if not isinstance(sid, str) or not re.fullmatch(CODEX_THREAD_ID, sid) or (
                self.session_id and sid != self.session_id
            ):
                raise _ProtocolError
            self.session_id = sid
            if self.report:
                self.report(sid)
            self.pending = 3
            self.turn_submitted = True
            self.send("turn/start", {"threadId": sid, **self.turn})
        else:
            self.turn_id = result["turn"]["id"]
            if not isinstance(self.turn_id, str) or not self.turn_id:
                raise _ProtocolError
            self.pending = 0

    async def event(self, message: dict) -> None:
        params = message["params"]
        if not isinstance(params, dict) or not self.session_id or params["threadId"] != self.session_id:
            return
        item_completed = message["method"] == "item/completed"
        turn_id = params["turnId"] if item_completed else params["turn"]["id"]
        if turn_id != self.turn_id:
            return
        if self.history:
            await self.history.append(self.converter.convert(self.session_id, message))
        if item_completed:
            text = _extract_answer(params["item"])
            if text is not None:
                self.answer = text
            return

        turn = params["turn"]
        if turn["status"] != "completed":
            raise _ProtocolError(_turn_error_detail(turn))
        items = turn.get("items")
        if self.answer is None and isinstance(items, list):
            self.answer = next((text for item in reversed(items) if (text := _extract_answer(item)) is not None), None)
        if self.answer is None:
            raise _ProtocolError("Missing final agent message")
        self.completed = True
        assert self.writer is not None
        self.writer.close()


async def run_app_server(
    args: list[str], *, cwd: Path, environment: dict[str, str], secrets: Iterable[str],
    session_id: str | None, thread: dict, turn: dict, model: str | None, timeout: float,
    max_output_bytes: int, on_session_started: Callable[[str], None] | None, history: HistoryStore | None = None,
) -> CodingExecutionResult:
    """Execute one turn over stdio, retrying once only when startup fails before turn/start."""
    secret_values = tuple(secrets)
    for attempt in range(2):
        rpc = _Turn(session_id, thread, turn, on_session_started, history, CodexHistoryConverter(secret_values))
        try:
            process = await run_cli_process(
                args, cwd=cwd, env=environment, timeout=timeout, timeout_kind="idle",
                grace=0, open_stdin=rpc.connect, stream_stdout=rpc.receive,
            )
        except _ProtocolError as exc:
            code, reason, detail = 1, "Codex App Server", str(exc) or "Unexpected RPC message"
        else:
            if process.timed_out:
                detail = f"Codex: no new stdout/stderr for {timeout:g}s; execution timed out"
                logger.error(detail)
                return CodingExecutionResult(rpc.session_id, "", 124, detail, "timeout")
            answer = rpc.answer or ""
            if process.overflow or len(answer.encode()) > max_output_bytes:
                what = "execution output" if process.overflow else "final answer"
                return CodingExecutionResult(rpc.session_id, "", 1, f"Codex {what} exceeded byte limit", "output_limit")
            if rpc.completed and not process.exit_code:
                return redact_execution_result(CodingExecutionResult(rpc.session_id, answer, 0, model=model), secret_values)
            code = process.exit_code or 1
            reason = ("Codex App Server exited unexpectedly" if rpc.completed
                      else "Codex App Server disconnected after turn submission")
            detail = process.stderr.decode(errors="replace").strip()
        if not rpc.turn_submitted:
            if attempt == 0:
                logger.warning("codex app-server startup failed before turn submission; retrying once")
                await asyncio.sleep(STARTUP_RETRY_DELAY)
                continue
            reason = "Codex App Server startup failed"
        logger.error("codex exit={}", code)
        failure = f"{reason}: {detail}" if detail else reason
        return redact_execution_result(CodingExecutionResult(rpc.session_id, "", code, failure), secret_values)
    raise AssertionError("unreachable")
