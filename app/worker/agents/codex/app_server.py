"""Stdio JSON-RPC protocol driver for one isolated Codex App Server execution."""

from __future__ import annotations

import asyncio
import json
import re
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field

from loguru import logger
from pydantic import ValidationError

from app.domain.steps import TaskSteps, UpdateSteps
from app.worker.agent_models import CodingExecutionResult, SessionUnavailable
from app.worker.agents.base import CliCodingAgent
from app.worker.agents.cli_launcher import CliLauncher
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.history_store import HistoryStore
from app.worker.native_history import CODEX_THREAD_ID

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

CHECKLIST_UPDATES = (
    "Give each step a short public title with an action verb and a specific target or outcome. "
    "Break complex steps into independently trackable subtasks using the optional children array. "
    "Include explicit verification steps that name what to check and the expected result. "
    "When the user adds or changes requirements, update the checklist before doing that work. "
    "Mark each step in_progress before starting it. Call update_steps as soon as each step finishes. "
    "Mark a parent done only when its required subtasks are complete. "
    "Before calling open_pr or ending the turn, check every status against actual progress "
    "and correct any discrepancies."
)

_UPDATE_STEPS = {
    "type": "function",
    "name": "update_steps",
    "description": (
        "Show progress for multi-step coding work. Send the full ordered checklist, including "
        "subtasks, when starting, changing steps or revising the plan. "
        f"{CHECKLIST_UPDATES} "
        "Each call replaces all steps. Send [] to withdraw. Skip for simple requests."
    ),
    "inputSchema": UpdateSteps.model_json_schema(),
}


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
    task_steps: TaskSteps | None
    pending: int = 1
    turn_submitted: bool = False
    turn_id: str | None = None
    answer: str | None = None
    completed: bool = False
    buffer: bytearray = field(default_factory=bytearray)
    writer: asyncio.StreamWriter | None = None

    def connect(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        capabilities: dict = {"optOutNotificationMethods": list(_OPT_OUT_NOTIFICATIONS)}
        if self.task_steps:
            capabilities["experimentalApi"] = True
        self.send("initialize", {
            "clientInfo": {"name": "agentflow", "version": "1"},
            "capabilities": capabilities,
        })

    def send(self, method: str, params: dict) -> None:
        request: dict = {"method": method, "params": params}
        if method != "initialized":
            request["id"] = self.pending
        self.write(request)

    def write(self, request: dict) -> None:
        assert self.writer is not None
        if self.writer.is_closing():
            return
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
                if "id" in message and message.get("method") == "item/tool/call":
                    self.tool_call(message)
                elif "id" in message:
                    self.response(message)
                elif self.turn_id and message.get("method") in ("item/completed", "turn/completed"):
                    await self.event(message)
            except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                raise _ProtocolError from None

    def tool_call(self, message: dict) -> None:
        """Reply on the server's request ID without advancing the client handshake."""
        params = message["params"]
        if (not isinstance(params, dict) or not self.turn_id or params["turnId"] != self.turn_id
                or params["threadId"] != self.session_id or params.get("namespace") is not None
                or params["tool"] != _UPDATE_STEPS["name"] or type(message["id"]) not in (str, int)
                or not isinstance(params["callId"], str) or not params["callId"]):
            raise _ProtocolError("Unexpected dynamic tool request")
        # A resumed thread can still advertise the function without a current grant.
        outcome = None
        try:
            if self.task_steps:
                outcome = self.task_steps.update(params["arguments"])
            text = outcome.model_dump_json() if outcome else "Task updates are unavailable"
        except ValidationError:
            text = "Invalid steps. Supply the complete list of titles and statuses."
        self.write({"id": message["id"], "result": {
            "success": outcome is not None, "contentItems": [{"type": "inputText", "text": text}],
        }})

    def response(self, message: dict) -> None:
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
            if self.session_id:
                self.send("thread/resume", self.thread)
            elif self.task_steps:
                self.send("thread/start", {**self.thread, "dynamicTools": [_UPDATE_STEPS]})
            else:
                self.send("thread/start", self.thread)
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
    args: list[str], *, launcher: CliLauncher, environment: dict[str, str],
    secrets: Iterable[str],
    session_id: str | None, thread: dict, turn: dict, model: str | None, timeout: float,
    max_output_bytes: int, on_session_started: Callable[[str], None] | None, history: HistoryStore | None = None,
    task_steps: TaskSteps | None = None,
) -> CodingExecutionResult:
    """Execute one turn over stdio, retrying once only when startup fails before turn/start."""
    secret_values = tuple(secrets)
    for attempt in range(2):
        rpc = _Turn(session_id, thread, turn, on_session_started, history, CodexHistoryConverter(secret_values), task_steps)
        try:
            process = await launcher.run(
                args, env=environment, timeout=timeout,
                grace=0, open_stdin=rpc.connect, stream_stdout=rpc.receive,
            )
        except _ProtocolError as exc:
            code, reason, detail = 1, "Codex App Server", str(exc) or "Unexpected RPC message"
        else:
            if process.timed_out:
                timed_out = CliCodingAgent.idle_timeout("Codex", rpc.session_id, timeout)
                logger.error(timed_out.failure_detail)
                return timed_out
            answer = rpc.answer or ""
            if process.overflow:
                return CliCodingAgent.output_limit("Codex", rpc.session_id)
            if len(answer.encode()) > max_output_bytes:
                return CodingExecutionResult(rpc.session_id, "", 1, "Codex final answer exceeded byte limit", "output_limit")
            if rpc.completed and not process.exit_code:
                return CodingExecutionResult(rpc.session_id, answer, 0, model=model)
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
        return CodingExecutionResult(rpc.session_id, "", code, failure)
    raise AssertionError("unreachable")
