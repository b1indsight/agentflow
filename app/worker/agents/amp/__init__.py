"""Worker CodingAgent adapter for locally supervised Amp threads."""

from __future__ import annotations

import asyncio
import json
import os
import stat
import sys
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar, Literal

from loguru import logger
from pydantic import JsonValue, TypeAdapter, ValidationError

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import (
    ConversationFailure,
)
from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.turn_content import add_backend_instructions
from app.worker.agent_models import CodingExecutionContext, CodingExecutionResult
from app.worker.agents.amp.history import MAX_RECOVERY, AmpHistory, Capture
from app.worker.agents.base import (
    CliCodingAgent,
    CliRunContext,
    ExecutionAccess,
    write_images,
)
from app.worker.agents.cli_process import ProcessResult as AmpProcessResult
from app.worker.agents.cli_process import run_cli_process
from app.worker.agents.history_file import AmpAttachmentURL
from app.worker.agents.model_catalog import read_model_catalog
from app.worker.native_history import HistoryPage, HistoryQuery, SessionId
from app.worker.permissions import FULL_ACCESS, PermissionProfile
from app.worker.transfer import WorkerFileService
from app.worker.workspace.git_identity import disables_amp_coauthor

_SESSION_ID = TypeAdapter(SessionId)
AMP_BIN = "amp"
EXPORT_TIMEOUT = 20
_AMP_READ_ONLY_TOOLS = ("Read", "Grep", "glob", "Glob", "view_media")


def _write_restricted_settings(
    run_directory: Path, environment: Mapping[str, str], access: ExecutionAccess,
) -> Path:
    source = (
        Path(environment["AMP_SETTINGS_FILE"]) if environment.get("AMP_SETTINGS_FILE")
        else Path(environment["XDG_CONFIG_HOME"]) / "amp/settings.json" if environment.get("XDG_CONFIG_HOME")
        else Path(environment["HOME"]) / ".config/amp/settings.json" if environment.get("HOME")
        else None
    )
    settings: dict[str, Any] = {}
    if source and source.is_file():
        try:
            loaded = json.loads(source.read_text(encoding="utf-8"))
            if isinstance(loaded, dict):
                settings = dict(loaded)
        except (OSError, ValueError):
            pass
    settings.pop("amp.mcpServers", None)
    settings["amp.dangerouslyAllowAll"] = False
    allow = [] if access == "no_tools" else [{"tool": t, "action": "allow"} for t in _AMP_READ_ONLY_TOOLS]
    settings["amp.permissions"] = [*allow, {"tool": "*", "action": "reject"}]
    target = run_directory / "settings.json"
    with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w", encoding="utf-8") as f:
        json.dump(settings, f, ensure_ascii=False)
    return target


def amp_environment(
    source: Mapping[str, str] | None = None,
    context: CodingExecutionContext | None = None,
) -> dict[str, str]:
    """Inherit native CLI/MCP configuration, then inject only current task capabilities."""
    return AmpCodingAgent._environment(source, context)


class _AmpStream:
    """Single-pass incremental JSONL parser for one Amp CLI execution."""

    def __init__(
        self,
        expected: str | None,
        *,
        require_shell: bool = True,
        capture: Capture | None = None,
        on_session_started: Callable[[str], None] | None = None,
    ) -> None:
        self._expected = expected
        self._require_shell = require_shell
        self._capture = capture
        self._on_session_started = on_session_started
        self._buffer = bytearray()
        self._init_seen = False
        self.initialized = False
        self.initialized_thread: str | None = None
        self.session_id: str | None = expected
        self._final: dict[str, Any] | None = None
        self._error_detail: str | None = None
        self._halted = False

    def feed(self, chunk: bytes) -> None:
        if not chunk or self._halted:
            return
        parts = chunk.split(b"\n")
        for part in parts[:-1]:
            self._buffer.extend(part)
            line = bytes(self._buffer)
            self._buffer.clear()
            self._consume_line(line)
            if self._halted:
                return
        self._buffer.extend(parts[-1])

    def finish(self) -> None:
        if self._buffer:
            line = bytes(self._buffer)
            self._buffer.clear()
            self._consume_line(line)

    def _fail_stream(self, detail: str) -> None:
        if self._error_detail is None:
            self._error_detail = detail
        self._halted = True
        self._buffer.clear()
        if self._capture is not None:
            self._capture.fail()

    def _record_protocol_error(self, detail: str) -> None:
        if self._error_detail is None:
            self._error_detail = detail
        if self._capture is None or self._capture.failed:
            self._halted = True
            self._buffer.clear()

    def _consume_line(self, line: bytes) -> None:
        if not line.strip() or self._halted:
            return
        try:
            event = json.loads(line)
        except (ValueError, UnicodeDecodeError, RecursionError):
            # Store only the sanitized detail string so malformed multi-MiB lines are released.
            self._fail_stream("invalid Amp event stream")
            return
        if not isinstance(event, dict):
            self._fail_stream("invalid Amp event order")
            return
        if self._error_detail is not None:
            # Keep capturing valid events on a verified thread so turn-scoped
            # redactions survive into checkpoint.protected for later repair.
            if self._capture is not None:
                self._capture.event(event)
                if self._capture.failed:
                    self._halted = True
                    self._buffer.clear()
            return
        if self._final is not None:
            self._record_protocol_error("invalid Amp event order")
            if self._capture is not None:
                self._capture.event(event)
            return
        kind = event.get("type")
        if not isinstance(kind, str):
            if not self._init_seen:
                self._fail_stream("invalid Amp event stream")
            else:
                self._record_protocol_error("invalid Amp event stream")
            return
        if not self._init_seen:
            self._init_seen = True
            if kind != "system" or event.get("subtype") != "init":
                self._fail_stream("Amp stream must begin with initialization")
                return
            try:
                thread_id = _SESSION_ID.validate_python(event.get("session_id"), strict=True)
            except ValidationError:
                self._fail_stream("invalid Amp event stream")
                return
            raw_tools = event.get("tools")
            tools = (
                raw_tools
                if isinstance(raw_tools, list) and all(isinstance(tool, str) for tool in raw_tools)
                else None
            )
            if not thread_id.startswith("T-") or (self._expected and thread_id != self._expected):
                if tools is not None:
                    self.initialized = True
                    self._fail_stream("Amp returned a different thread")
                else:
                    self._fail_stream("invalid Amp initialization fields")
                return
            if self._expected is None:
                self.initialized_thread = thread_id
                if self._on_session_started:
                    self._on_session_started(thread_id)
            self.session_id = thread_id
            if self._capture is not None:
                self._capture.event(event)
            if tools is None:
                self._record_protocol_error("invalid Amp initialization fields")
                return
            self.initialized = True
            if self._require_shell and "shell_command" not in tools:
                self._record_protocol_error("Amp thread has no native shell; cannot execute coding tasks")
            return
        if kind == "system" and event.get("subtype") == "init":
            self._record_protocol_error("duplicate Amp initialization")
            return
        if kind == "result":
            try:
                _SESSION_ID.validate_python(event.get("session_id"), strict=True)
            except ValidationError:
                self._record_protocol_error("invalid Amp event stream")
                if self._capture is not None:
                    self._capture.event(event)
                return
            if (
                not isinstance(event.get("subtype"), str)
                or type(event.get("is_error")) is not bool
                or (event.get("result") is not None and not isinstance(event["result"], str))
                or not isinstance(event.get("error", ""), str)
            ):
                self._record_protocol_error("invalid Amp result fields")
            else:
                self._final = event
        elif kind not in {"system", "user", "assistant"}:
            self._record_protocol_error("unknown Amp stream event")
        if self._capture is not None:
            self._capture.event(event)

    def outcome(self, process: AmpProcessResult, timeout: float) -> CodingExecutionResult:
        """Only an intact matching init/final pair can carry a successful final answer."""
        self.finish()
        detail = self._error_detail
        if detail is None:
            if not self.initialized or self._final is None or self._final["session_id"] != self.session_id:
                detail = "incomplete or mismatched Amp result"
            elif process.timed_out or process.overflow:
                detail = "incomplete Amp process"
            elif process.exit_code or self._final["is_error"] or self._final["subtype"] != "success":
                return CodingExecutionResult(
                    session_id=self.session_id, last_message="", exit_code=process.exit_code or 1,
                    failure_detail=self._final.get("error") or "Amp execution failed",
                )
            else:
                answer = self._final.get("result")
                if isinstance(answer, str):
                    return CodingExecutionResult(session_id=self.session_id, last_message=answer, exit_code=0)
                detail = "invalid Amp event stream"
        # Do not expose validation inputs or raw JSON: they may contain thinking or credentials.
        if process.timed_out:
            return CliCodingAgent.idle_timeout("Amp", self.session_id, timeout)
        if process.overflow:
            result = CliCodingAgent.output_limit("Amp", self.session_id, process.exit_code or 1)
        else:
            result = CodingExecutionResult(self.session_id, "", process.exit_code or 1, detail)
        if not self.initialized and process.stderr.strip():
            result.failure_detail = (
                f"{result.failure_detail}: {process.stderr.decode(errors='replace').strip()}"
            )
        return result


class AmpCodingAgent(CliCodingAgent):
    """Adapt coding requests to Amp threads; executor retains schema and VCS authority."""

    backend = "amp"
    display_name = "Amp"
    trusted_host_requirement = "Amp trusted-host execution"
    extra_env: ClassVar[Mapping[str, str]] = MappingProxyType({"AMP_SKIP_UPDATE_CHECK": "1"})

    def __init__(self, *, trusted_host: bool = False, timeout: float = 1200.0,
                 max_output_bytes: int = 8 * 1024 * 1024, permissions: PermissionProfile = FULL_ACCESS,
                 history_root: Path | None = None):
        super().__init__(
            trusted_host=trusted_host, timeout=timeout,
            max_output_bytes=max_output_bytes, permissions=permissions,
        )
        self._history = AmpHistory(history_root) if history_root else None

    async def discover_models(self) -> list[CatalogModel]:
        def parse(row: dict) -> CatalogModel | None:
            caps = row["capabilities"]
            if not isinstance(caps["tools"], bool):
                raise TypeError
            if not caps["tools"]:
                return None
            return CatalogModel(id=row["id"], displayName=row["displayName"], efforts=caps["efforts"])

        command = [AMP_BIN, "plugins", "show-agent-options", "--json", "--log-file", os.devnull]
        return await read_model_catalog(command, amp_environment(), parse)

    @staticmethod
    def _export(session_id: str, consume: Callable[[bytes], None]) -> bool:
        result = asyncio.run(AmpCodingAgent.run_process(
            ["threads", "export", session_id, "--log-file", os.devnull], env=amp_environment(),
            timeout=EXPORT_TIMEOUT, max_stdout=MAX_RECOVERY, stream_stdout=consume,
        ))
        if result.timed_out:
            raise ConversationFailure("query_timeout")
        if result.overflow:
            raise ConversationFailure("history_limit")
        if result.exit_code:
            if result.stderr.strip() == f"Thread https://ampcode.com/threads/{session_id} does not exist.".encode():
                return False
            raise ConversationFailure("history_unreadable")
        return True

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        """Read a native thread without granting permission to execute coding tasks."""
        if self._history is None:
            raise ConversationFailure("history_unreadable")
        return self._history.query(query, self._export)

    async def register_file(
        self, source: Path | str, files: WorkerFileService, *, session_id: str | None = None,
    ) -> str:
        """Register native attachments lazily; local paths use the common identity checks."""
        if isinstance(source, Path):
            if session_id is not None:
                # Native attachments have an owner, but Amp cannot verify a local checkout.
                raise FileFailure("file_not_found")
            return await super().register_file(source, files, session_id=session_id)
        try:
            attachment = AmpAttachment(url=source)
            return await files.register_console(attachment.model_dump(mode="json"), self.backend)
        except ValidationError:
            raise FileFailure("file_unreadable") from None

    async def read_file(self, source: dict[str, JsonValue], *, root: Path) -> bytes:
        """Read a native attachment with this backend's sign-in, or use the local default."""
        if "url" not in source:
            return await super().read_file(source, root=root)
        try:
            attachment = AmpAttachment.model_validate(source)
        except ValidationError:
            raise FileFailure("file_unreadable") from None
        return await attachment.read(root)

    @staticmethod
    async def archive_thread(thread_id: str) -> bool:
        """Hide the specified Amp thread without changing an execution's result."""
        try:
            result = await AmpCodingAgent.run_process(
                ["threads", "archive", thread_id, "--log-file", os.devnull], timeout=20,
            )
            if not (result.exit_code or result.timed_out or result.overflow):
                return True
        except OSError:
            pass  # Missing CLI or unavailable host: cleanup remains best effort.
        logger.warning("Could not archive Amp thread {}", thread_id)
        return False

    @staticmethod
    async def run_process(
        args: list[str], *, cwd: Path | None = None, env: dict[str, str] | None = None,
        input_text: str | None = None, timeout: float = 1200,
        max_stdout: int = 8 * 1024 * 1024,
        timeout_kind: Literal["total", "idle"] = "total",
        max_file_bytes: int | None = None,
        stream_stdout: Callable[[bytes], None] | None = None,
    ) -> AmpProcessResult:
        """Supervise coding, read-only exports and downloads with bounded pipes and cleanup.

        Prompts travel on stdin, never argv. Coding selects idle time since the
        last nonempty stdout/stderr read; read-only calls retain total deadlines.
        Downloads impose a kernel file-size limit before exec, without an unsafe
        preexec_fn in this multithreaded worker. Coding authorization stays in _run.
        """
        command = [AMP_BIN, *args]
        if max_file_bytes is not None:
            command = [
                sys.executable, "-c",
                ("import os,resource,sys; n=int(sys.argv[1]); "
                "resource.setrlimit(resource.RLIMIT_FSIZE,(n,n)); "
                "os.execvpe(sys.argv[2],sys.argv[2:],os.environ)"),
                str(max_file_bytes), *command,
            ]
        return await run_cli_process(
            command, cwd=cwd, env=env if env is not None else amp_environment(),
            input_data=input_text, timeout=timeout, max_stdout=max_stdout, timeout_kind=timeout_kind,
            stream_stdout=stream_stdout,
        )

    def _validate_session_id(self, session_id: str) -> CodingExecutionResult | None:
        # Never select a recent thread or silently migrate another backend's session.
        try:
            thread_id = _SESSION_ID.validate_python(session_id, strict=True)
        except ValidationError:
            thread_id = ""
        if not thread_id.startswith("T-"):
            raise ValueError("resume requires an explicit Amp thread ID")
        return None

    async def _run_cli(
        self, prompt: str, cwd: Path, *, session_id: str | None,
        output_schema: Path | None, context: CodingExecutionContext | None,
        model: str | None, effort: str | None, run: CliRunContext,
    ) -> CodingExecutionResult:
        """Adapt a native thread while the common lifecycle owns final-answer validation."""
        # Port zero replaces any saved/user flow endpoint without exposing an old
        # broker or its token; it preserves the existing no-broker behavior.
        mcp = {"flow": ({"url": run.mcp_url, "headers": {"Authorization": "Bearer ${AGENTFLOW_MCP_TOKEN}"}}
                        if run.mcp_url is not None else {"url": "http://127.0.0.1:0/mcp"})}
        persistent = session_id is not None or (context is not None and context.keep_session)
        extra = ""
        if persistent:
            extra += ("\n\nFor this worker thread, opt out of automatic GitHub follow-ups. "
                       "Do not subscribe this thread to PR or CI events; AgentFlow delivers review feedback "
                       "as a separate assignment. If an existing subscription sends an event, continue the "
                       "current assignment. If you already returned its result, repeat that result unchanged.")
        if output_schema is not None:
            extra += ("\n\nReturn exactly one JSON value matching this JSON Schema as your final answer. "
                       "Do not wrap it in Markdown or add explanatory text.\n" + output_schema.read_text())
        if context and context.images:
            paths = write_images(context.images, run.run_dir)
            extra += "\n\nView the attached task images with view_media:\n" + "\n".join(map(str, paths))
        prompt = add_backend_instructions(prompt, extra)
        if context and context.github and await disables_amp_coauthor(cwd):
            run.environment["AMP_DISABLE_AMP_COAUTHOR_TRAILER"] = "1"
        args = (["threads", "continue", session_id] if session_id else []) + [
            "--mcp-config", json.dumps(mcp), "--executor", "local",
            "--visibility", "private", "--no-ide", "--no-notifications",
            "--execute", "--stream-json", "--log-file", os.devnull,
        ]
        if run.access != "write":
            settings_path = _write_restricted_settings(run.run_dir, run.environment, run.access)
            args.extend(["--settings-file", str(settings_path)])
        # Only persistent coding assignments need to keep their native thread open across jobs.
        if persistent:
            args.append("--no-archive-after-execute")
        # Native continuation owns its model; only new threads use current settings.
        if session_id is None:
            args.extend(["--model", model] if model is not None else ["--mode", "low"])
            if effort is not None:
                args.extend(["--effort", effort])
        capture = (self._history.capture(session_id, prompt, run.secrets)
                   if self._history and persistent else None)
        stream = _AmpStream(
            session_id, require_shell=run.access == "write", capture=capture,
            on_session_started=context.on_session_started if context else None,
        )
        complete = False
        try:
            process = await AmpCodingAgent.run_process(
                args, cwd=cwd, env=run.environment, input_text=prompt,
                timeout=self.timeout, timeout_kind="idle", stream_stdout=stream.feed,
            )
        except asyncio.CancelledError:
            if session_id is None:
                if stream.initialized_thread is None:
                    stream.finish()
                if stream.initialized_thread is not None:
                    await AmpCodingAgent.archive_thread(stream.initialized_thread)
            raise
        else:
            stream.finish()
            if (
                not persistent
                and (process.timed_out or process.overflow or process.exit_code)
                and stream.initialized_thread is not None
            ):
                await AmpCodingAgent.archive_thread(stream.initialized_thread)
            result = stream.outcome(process, self.timeout)
            complete = result.exit_code == 0
            return result
        finally:
            if capture:
                capture.close(complete)


class AmpAttachment(AmpAttachmentURL):
    async def read(self, worker_root: Path) -> bytes:
        """Download on demand, bound disk writes before exec, and always remove the copy."""
        try:
            with tempfile.TemporaryDirectory(prefix=".amp-attachment-", dir=worker_root) as directory:
                target = Path(directory) / "attachment"
                result = await AmpCodingAgent.run_process(
                    ["files", "get", self.url, "-o", str(target), "--log-file", os.devnull],
                    env=amp_environment(), timeout=5, max_stdout=65536,
                    # One sentinel byte distinguishes oversize writes from an exact-limit file.
                    max_file_bytes=MAX_FILE_BYTES + 1,
                )
                # Amp stages downloads next to the destination before renaming them.
                if any(path.is_file() and path.stat().st_size > MAX_FILE_BYTES
                       for path in Path(directory).rglob("*")):
                    raise FileFailure("file_too_large")
                if result.timed_out:
                    raise FileFailure("query_timeout")
                if result.exit_code or result.overflow:
                    raise FileFailure("file_unreadable")
                if not stat.S_ISREG(target.lstat().st_mode):
                    raise FileFailure("file_unreadable")
                with target.open("rb") as stream:
                    content = stream.read(MAX_FILE_BYTES + 1)
                if len(content) > MAX_FILE_BYTES:
                    raise FileFailure("file_too_large")
                return content
        except OSError:
            raise FileFailure("file_unreadable") from None
