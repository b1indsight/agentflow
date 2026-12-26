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
from typing import Any, Literal

from loguru import logger
from pydantic import JsonValue, TypeAdapter, ValidationError

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import (
    ConversationFailure,
    HistoryPage,
    HistoryQuery,
    SessionId,
)
from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.contracts.turn_content import add_backend_instructions
from app.domain.models import CodingExecutionContext, CodingExecutionResult
from app.worker.agents.amp.history import MAX_RECOVERY, AmpHistory
from app.worker.agents.base import (
    AgentPrompt,
    CliCodingAgent,
    ExecutionAccess,
    cli_prompt,
    execution_access,
    mcp_endpoint,
    redact_execution_result,
)
from app.worker.agents.cli_process import ProcessResult as AmpProcessResult
from app.worker.agents.cli_process import run_cli_process
from app.worker.agents.history_file import AmpAttachmentURL
from app.worker.agents.model_catalog import read_model_catalog
from app.worker.permissions import FULL_ACCESS, PermissionProfile
from app.worker.transfer import WorkerFileService
from app.worker.workspace.credentials import (
    agent_environment,
    write_images,
)
from app.worker.workspace.git_identity import disables_amp_coauthor

_SESSION_ID = TypeAdapter(SessionId)
AMP_BIN = "amp"
EXPORT_TIMEOUT = 20
_AMP_READ_ONLY_PERMISSIONS: list[dict[str, str]] = [
    {"tool": "Read", "action": "allow"},
    {"tool": "Grep", "action": "allow"},
    {"tool": "glob", "action": "allow"},
    {"tool": "Glob", "action": "allow"},
    {"tool": "view_media", "action": "allow"},
    {"tool": "*", "action": "reject"},
]
_AMP_NO_TOOLS_PERMISSIONS: list[dict[str, str]] = [
    {"tool": "*", "action": "reject"},
]


def _amp_user_settings_path(environment: Mapping[str, str]) -> Path | None:
    explicit = environment.get("AMP_SETTINGS_FILE")
    if explicit:
        return Path(explicit)
    xdg = environment.get("XDG_CONFIG_HOME")
    if xdg:
        return Path(xdg) / "amp" / "settings.json"
    home = environment.get("HOME")
    if home:
        return Path(home) / ".config" / "amp" / "settings.json"
    return None


def _write_restricted_settings(
    run_directory: Path, environment: Mapping[str, str], access: ExecutionAccess,
) -> Path:
    settings: dict[str, Any] = {}
    source = _amp_user_settings_path(environment)
    if source is not None:
        try:
            if source.is_file():
                loaded = json.loads(source.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    settings = dict(loaded)
        except (OSError, ValueError):
            pass
    settings.pop("amp.mcpServers", None)
    settings["amp.dangerouslyAllowAll"] = False
    settings["amp.permissions"] = (
        _AMP_NO_TOOLS_PERMISSIONS if access == "no_tools" else _AMP_READ_ONLY_PERMISSIONS
    )
    target = run_directory / "settings.json"
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(settings, handle, ensure_ascii=False)
    return target


def amp_environment(
    source: Mapping[str, str] | None = None,
    context: CodingExecutionContext | None = None,
) -> dict[str, str]:
    """Inherit native CLI/MCP configuration, then inject only current task capabilities."""
    return agent_environment(source, context, backend="amp", extra={"AMP_SKIP_UPDATE_CHECK": "1"})


def _initialization(event: dict) -> tuple[str, list[str]]:
    if event.get("type") != "system" or event.get("subtype") != "init":
        raise ValueError("Amp stream must begin with initialization")
    thread_id = _SESSION_ID.validate_python(event.get("session_id"), strict=True)
    tools = event.get("tools")
    if not isinstance(tools, list) or not all(isinstance(tool, str) for tool in tools):
        raise ValueError("invalid Amp initialization fields")
    return thread_id, tools


def _outcome(
    process: AmpProcessResult, expected: str | None, timeout: float, *, require_shell: bool = True,
) -> CodingExecutionResult:
    """Only an intact matching init/final pair can carry a successful final answer."""
    session_id = expected
    try:
        initialized = False
        final: dict[str, Any] | None = None
        for line in process.stdout.split(b"\n"):
            if not line.strip():
                continue
            event = json.loads(line)
            if not isinstance(event, dict) or final is not None:
                raise ValueError("invalid Amp event order")
            kind = event.get("type")
            if not isinstance(kind, str):
                raise TypeError("invalid Amp event type")
            if not initialized:
                thread_id, tools = _initialization(event)
                initialized = True
                if not thread_id.startswith("T-") or (expected and thread_id != expected):
                    raise ValueError("Amp returned a different thread")
                session_id = thread_id
                if require_shell and "shell_command" not in tools:
                    raise ValueError("Amp thread has no native shell; cannot execute coding tasks")
            elif kind == "system" and event.get("subtype") == "init":
                raise ValueError("duplicate Amp initialization")
            elif kind == "result":
                _SESSION_ID.validate_python(event.get("session_id"), strict=True)
                if (not isinstance(event.get("subtype"), str)
                        or type(event.get("is_error")) is not bool
                        or (event.get("result") is not None and not isinstance(event["result"], str))
                        or not isinstance(event.get("error", ""), str)):
                    raise ValueError("invalid Amp result fields")
                final = event
            elif kind not in {"system", "user", "assistant"}:
                raise ValueError("unknown Amp stream event")
        if not initialized or final is None or final["session_id"] != session_id:
            raise ValueError("incomplete or mismatched Amp result")
        if process.timed_out or process.overflow:
            raise ValueError("incomplete Amp process")
        if process.exit_code or final["is_error"] or final["subtype"] != "success":
            return CodingExecutionResult(
                session_id=session_id, last_message="", exit_code=process.exit_code or 1,
                failure_detail=final.get("error") or "Amp execution failed",
            )
        answer = final.get("result")
        if not isinstance(answer, str):
            raise TypeError("Amp success has no final answer")
        return CodingExecutionResult(session_id=session_id, last_message=answer, exit_code=0)
    except (ValueError, TypeError, ValidationError, UnicodeDecodeError, RecursionError) as error:
        # Do not expose validation inputs or raw JSON: they may contain thinking or credentials.
        if process.timed_out:
            return CliCodingAgent.idle_timeout("Amp", session_id, timeout)
        if process.overflow:
            result = CliCodingAgent.output_limit("Amp", session_id, process.exit_code or 1)
        else:
            detail = str(error) if type(error) is ValueError else "invalid Amp event stream"
            result = CodingExecutionResult(session_id, "", process.exit_code or 1, detail)
        if not initialized and process.stderr.strip():
            result.failure_detail = f"{result.failure_detail}: {process.stderr.decode(errors='replace').strip()}"
        return result


async def _archive_initialized(stdout: bytes | bytearray) -> None:
    """An interrupted stream may contain only the init event."""
    try:
        event = json.loads(stdout.partition(b"\n")[0])
        if not isinstance(event, dict):
            return
        thread, _ = _initialization(event)
    except (ValueError, RecursionError):
        return
    if thread.startswith("T-"):
        await AmpCodingAgent.archive_thread(thread)


class AmpCodingAgent(CliCodingAgent):
    """Adapt coding requests to Amp threads; executor retains schema and VCS authority."""

    backend = "amp"
    display_name = "Amp"
    trusted_host_requirement = "Amp trusted-host execution"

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
        observe_stdout: Callable[[bytes], None] | None = None,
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
            observe_stdout=observe_stdout, stream_stdout=stream_stdout,
        )

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None = None,
        output_schema: Path | None = None, context: CodingExecutionContext | None = None,
        model: str | None = None, effort: str | None = None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        """Adapt a native thread while the common lifecycle owns final-answer validation."""
        access = execution_access(prompt, context)
        prompt = cli_prompt(prompt)
        if session_id is not None:
            # Never select a recent thread or silently migrate another backend's session.
            try:
                thread_id = _SESSION_ID.validate_python(session_id, strict=True)
            except ValidationError:
                thread_id = ""
            if not thread_id.startswith("T-"):
                raise ValueError("resume requires an explicit Amp thread ID")
        self._require_trusted_host()
        url, _ = mcp_endpoint(context)
        # Port zero replaces any saved/user flow endpoint without exposing an old
        # broker or its token; it preserves the existing no-broker behavior.
        mcp = {"flow": ({"url": url, "headers": {"Authorization": "Bearer ${AGENTFLOW_MCP_TOKEN}"}}
                        if url is not None else {"url": "http://127.0.0.1:0/mcp"})}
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
        with tempfile.TemporaryDirectory(prefix="agentflow-amp-") as directory:
            run_directory = Path(directory)
            if context and context.images:
                paths = write_images(context.images, run_directory)
                extra += "\n\nView the attached task images with view_media:\n" + "\n".join(map(str, paths))
            prompt = add_backend_instructions(prompt, extra)
            environment = amp_environment(context=context)
            secrets = self._prepare_environment(environment, context, run_directory)
            if context and context.github and await disables_amp_coauthor(cwd):
                environment["AMP_DISABLE_AMP_COAUTHOR_TRAILER"] = "1"
            args = (["threads", "continue", session_id] if session_id else []) + [
                "--mcp-config", json.dumps(mcp), "--executor", "local",
                "--visibility", "private", "--no-ide", "--no-notifications",
                "--execute", "--stream-json", "--log-file", os.devnull,
            ]
            if access != "write":
                settings_path = _write_restricted_settings(run_directory, environment, access)
                args.extend(["--settings-file", str(settings_path)])
            # Only persistent coding assignments need to keep their native thread open across jobs.
            if persistent:
                args.append("--no-archive-after-execute")
            # Native continuation owns its model; only new threads use current settings.
            if session_id is None:
                args.extend(["--model", model] if model is not None else ["--mode", "low"])
                if effort is not None:
                    args.extend(["--effort", effort])
            capture = (self._history.capture(session_id, prompt, secrets)
                       if self._history and persistent else None)
            init = bytearray()

            def observe(chunk: bytes) -> None:
                # Cancellation has no ProcessResult. Keep just the first, possibly split, line.
                if session_id is None and not init.endswith(b"\n"):
                    end = chunk.find(b"\n")
                    init.extend(chunk if end < 0 else chunk[:end + 1])
                if capture:
                    capture.feed(chunk)

            complete = False
            try:
                process = await AmpCodingAgent.run_process(args, cwd=cwd, env=environment, input_text=prompt,
                                                           timeout=self.timeout, timeout_kind="idle",
                                                           observe_stdout=observe)
            except asyncio.CancelledError:
                if session_id is None:
                    await _archive_initialized(init)
                raise
            else:
                # Only the init line is needed for cleanup, even if later events are malformed.
                if not persistent and (process.timed_out or process.overflow or process.exit_code):
                    await _archive_initialized(process.stdout)
                result = _outcome(process, session_id, self.timeout, require_shell=access == "write")
                if capture:
                    capture.feed(b"\n")
                complete = result.exit_code == 0
            finally:
                if capture:
                    capture.close(complete)
            return redact_execution_result(result, secrets)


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
