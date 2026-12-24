"""Stdio JSON-RPC protocol driver for one isolated Codex App Server execution."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable, Iterable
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
        message = error.get("message") if isinstance(error.get("message"), str) else ""
        details = error.get("additionalDetails") if isinstance(error.get("additionalDetails"), str) else ""
        if message and details and details not in message:
            return f"{message} ({details})"
        if message:
            return message
        if details:
            return details
    if turn.get("status") == "interrupted":
        return "Turn interrupted"
    return "Turn did not complete"


class _Turn:
    """Drive a single turn. Only the matching terminal event can commit its answer."""

    def __init__(
        self, session_id: str | None, thread: dict, turn: dict,
        report: Callable[[str], None] | None,
        history: HistoryStore | None, secrets: tuple[str, ...],
    ):
        self.session_id = session_id
        self.thread = thread
        self.turn = turn
        self.report = report
        self.history = history
        self.converter = CodexHistoryConverter(secrets)
        self.pending = 1
        self.turn_submitted = False
        self.turn_id: str | None = None
        self.answer: str | None = None
        self.completed = False
        self.buffer = bytearray()
        self.writer: asyncio.StreamWriter | None = None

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
                    await self.response(message)
                elif self.turn_id and message.get("method") in ("item/completed", "turn/completed"):
                    await self.event(message)
            except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                raise _ProtocolError from None

    async def response(self, message: dict) -> None:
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
            if self.history and self.session_id is None:
                # Publish an empty SQLite history before exposing the new thread to readers.
                await self.history.append((), session_id=sid)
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
        if self.answer is None:
            items = turn.get("items")
            if isinstance(items, list):
                for item in items:
                    text = _extract_answer(item)
                    if text is not None:
                        self.answer = text
        if self.answer is None:
            raise _ProtocolError("Missing final agent message")
        self.completed = True
        assert self.writer is not None
        self.writer.close()


async def run_app_server(
    args: list[str],
    *,
    cwd: Path,
    environment: dict[str, str],
    secrets: Iterable[str],
    session_id: str | None,
    thread: dict,
    turn: dict,
    model: str | None,
    timeout: float,
    max_output_bytes: int,
    on_session_started: Callable[[str], None] | None,
    history: HistoryStore | None = None,
) -> CodingExecutionResult:
    """Execute one turn over stdio, retrying once only when startup fails before turn/start."""
    secret_values = tuple(secrets)
    for attempt in range(2):
        rpc = _Turn(session_id, thread, turn, on_session_started, history, secret_values)
        try:
            process = await run_cli_process(
                args, cwd=cwd, env=environment, timeout=timeout, timeout_kind="idle",
                grace=0, open_stdin=rpc.connect, stream_stdout=rpc.receive,
            )
        except _ProtocolError as exc:
            detail = str(exc) or "Unexpected RPC message"
            if not rpc.turn_submitted and attempt == 0:
                logger.warning("codex app-server startup failed before turn submission; retrying once")
                await asyncio.sleep(STARTUP_RETRY_DELAY)
                continue
            prefix = "Codex App Server startup failed" if not rpc.turn_submitted else "Codex App Server"
            return redact_execution_result(
                CodingExecutionResult(rpc.session_id, "", 1, f"{prefix}: {detail}"),
                secret_values,
            )
        if process.timed_out:
            timeout_detail = f"Codex: no new stdout/stderr for {timeout:g}s; execution timed out"
            logger.error(timeout_detail)
            return CodingExecutionResult(rpc.session_id, "", 124, timeout_detail, "timeout")
        if process.overflow:
            return CodingExecutionResult(
                rpc.session_id, "", 1, "Codex execution output exceeded byte limit", "output_limit",
            )
        if len((rpc.answer or "").encode()) > max_output_bytes:
            return CodingExecutionResult(
                rpc.session_id, "", 1, "Codex final answer exceeded byte limit", "output_limit",
            )
        if not rpc.completed or process.exit_code:
            stderr_text = process.stderr.decode(errors="replace").strip()
            if not rpc.turn_submitted and attempt == 0:
                logger.warning("codex app-server exited before turn submission (exit={}); retrying once",
                               process.exit_code)
                await asyncio.sleep(STARTUP_RETRY_DELAY)
                continue
            logger.error("codex exit={}", process.exit_code)
            if not rpc.turn_submitted:
                base = "Codex App Server startup failed"
            elif not rpc.completed:
                base = "Codex App Server disconnected after turn submission"
            else:
                base = "Codex App Server exited unexpectedly"
            detail = f"{base}: {stderr_text}" if stderr_text else base
            return redact_execution_result(
                CodingExecutionResult(rpc.session_id, "", process.exit_code or 1, detail),
                secret_values,
            )
        return redact_execution_result(
            CodingExecutionResult(rpc.session_id, rpc.answer or "", 0, model=model),
            secret_values,
        )
    raise AssertionError("unreachable")
