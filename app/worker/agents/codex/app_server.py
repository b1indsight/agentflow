"""One isolated Codex App Server connection per AgentFlow execution."""

import asyncio
import json
import re
import tempfile
from collections.abc import Callable
from pathlib import Path

from app.contracts.conversation import CODEX_THREAD_ID
from app.domain.models import CodingExecutionContext, CodingExecutionResult, SessionUnavailable
from app.worker.agents.base import AgentPrompt, cli_prompt, redact_execution_result
from app.worker.agents.cli_process import run_cli_process
from app.worker.agents.codex import CODEX_BIN, CodexAgent, _codex_environment, _mcp_args
from app.worker.workspace.credentials import credential_values, github_environment, write_images


class _ProtocolError(Exception):
    pass


class _Turn:
    """Drive a single turn. Only the matching terminal event can commit its answer."""

    def __init__(
        self, session_id: str | None, thread: dict, turn: dict,
        report: Callable[[str], None] | None,
    ):
        self.session_id = session_id
        self.thread = thread
        self.turn = turn
        self.report = report
        self.pending = 1
        self.turn_id: str | None = None
        self.answer: str | None = None
        self.completed = False
        self.buffer = bytearray()

    def connect(self, writer: asyncio.StreamWriter) -> None:
        self.writer = writer
        self.send("initialize", {"clientInfo": {"name": "agentflow", "version": "1"}})

    def send(self, method: str, params: dict) -> None:
        request: dict = {"method": method, "params": params}
        if method != "initialized":
            request["id"] = self.pending
        self.writer.write(json.dumps(request).encode() + b"\n")

    def receive(self, chunk: bytes) -> None:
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
                    self.event(message["method"], message["params"])
            except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                raise _ProtocolError from None

    def response(self, message: dict) -> None:
        # This noninteractive backend never grants server-initiated approval requests.
        if "method" in message or message["id"] != self.pending or not self.pending:
            raise _ProtocolError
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
            if not re.fullmatch(CODEX_THREAD_ID, sid) or (self.session_id and sid != self.session_id):
                raise _ProtocolError
            self.session_id = sid
            if self.report:
                self.report(sid)
            self.pending = 3
            self.send("turn/start", {"threadId": sid, **self.turn})
        else:
            self.turn_id = result["turn"]["id"]
            if not isinstance(self.turn_id, str) or not self.turn_id:
                raise _ProtocolError
            self.pending = 0

    def event(self, method: str, params: dict) -> None:
        if params["threadId"] != self.session_id:
            return
        if method == "item/completed":
            item = params["item"]
            if (params["turnId"] == self.turn_id and item["type"] == "agentMessage"
                    and item.get("phase") != "commentary" and isinstance(item["text"], str)):
                self.answer = item["text"]
        elif params["turn"]["id"] == self.turn_id:
            if params["turn"]["status"] != "completed":
                error = params["turn"].get("error") or {}
                raise _ProtocolError(error.get("message") or "Turn did not complete")
            if self.answer is None:
                raise _ProtocolError("Missing final agent message")
            self.completed = True
            self.writer.close()


class CodexAppServerAgent(CodexAgent):
    backend = "codex-app-server"

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None = None,
        output_schema: Path | None = None, context: CodingExecutionContext | None = None,
        model: str | None = None, effort: str | None = None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        self._require_trusted_host()
        thread: dict = {"cwd": str(cwd), "approvalPolicy": "never", "sandbox": "danger-full-access"}
        if session_id is not None:
            model, effort = await self._resume_settings(session_id, model, effort)
            thread["threadId"] = session_id
            # Keep long histories out of the bounded RPC stream.
            thread["excludeTurns"] = True
        if model is not None:
            thread["model"] = model
        args = [CODEX_BIN, "app-server", *_mcp_args(context),
                "-c", 'shell_environment_policy.inherit="all"']
        environment = _codex_environment(context=context)
        with tempfile.TemporaryDirectory(prefix="agentflow-app-server-") as directory:
            root = Path(directory)
            inputs = [{"type": "text", "text": cli_prompt(prompt)}]
            if context:
                if context.github:
                    environment.update(github_environment(context.github, root, environment))
                inputs.extend({"type": "localImage", "path": str(path)}
                              for path in write_images(context.images, root))
            turn: dict = {"input": inputs}
            if effort is not None:
                turn["effort"] = effort
            if output_schema is not None:
                turn["outputSchema"] = json.loads(output_schema.read_bytes())
            rpc = _Turn(session_id, thread, turn, context.on_session_started if context else None)
            try:
                process = await run_cli_process(
                    args, cwd=cwd, env=environment, timeout=self.timeout, timeout_kind="idle",
                    grace=0, open_stdin=rpc.connect, stream_stdout=rpc.receive,
                )
            except _ProtocolError as exc:
                detail = str(exc) or "Unexpected RPC message"
                return redact_execution_result(
                    CodingExecutionResult(rpc.session_id, "", 1, f"Codex App Server: {detail}"),
                    credential_values(environment),
                )
        if process.timed_out:
            return CodingExecutionResult(rpc.session_id, "", 124, "Codex App Server idle timeout", "timeout")
        if process.overflow or len((rpc.answer or "").encode()) > max_output_bytes:
            return CodingExecutionResult(rpc.session_id, "", 1, "Codex output exceeded byte limit", "output_limit")
        if not rpc.completed or process.exit_code:
            return CodingExecutionResult(rpc.session_id, "", process.exit_code or 1,
                                         "Codex App Server exited unexpectedly")
        return redact_execution_result(
            CodingExecutionResult(rpc.session_id, rpc.answer or "", 0, model=model),
            credential_values(environment),
        )
