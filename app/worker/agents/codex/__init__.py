"""Codex coding execution and read-only native rollout history."""

from __future__ import annotations

import asyncio
import json
import re
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path

from loguru import logger

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import (
    CODEX_THREAD_ID,
    ConversationFailure,
    HistoryPage,
    HistoryQuery,
)
from app.contracts.files import FileFailure
from app.contracts.protocol.execution import AgentUsage
from app.contracts.protocol.tools import FORK_TIMEOUT_SECONDS, flow_tool_names
from app.domain.models import (
    CodingExecutionContext,
    CodingExecutionResult,
    SessionUnavailable,
)
from app.worker.agents.base import (
    AgentPrompt,
    CliCodingAgent,
    cli_prompt,
    mcp_endpoint,
    redact_execution_result,
)
from app.worker.agents.cli_process import run_cli_process
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.codex.usage import read_usage
from app.worker.agents.model_catalog import read_model_catalog
from app.worker.agents.permissions import FULL_ACCESS, PermissionProfile
from app.worker.transfer import WorkerFileService, resolve_session_file
from app.worker.workspace.credentials import (
    agent_environment,
    credential_values,
    github_environment,
    write_images,
)

CODEX_BIN = "codex"


def _codex_environment(
    source: Mapping[str, str] | None = None,
    context: CodingExecutionContext | None = None,
) -> dict[str, str]:
    """Inherit native CLI/MCP configuration, then inject only current task capabilities."""
    return agent_environment(source, context)


def _mcp_args(context: CodingExecutionContext | None) -> list[str]:
    """Replace saved flow MCP configuration with this run's capability or disable it."""
    url, _ = mcp_endpoint(context)
    if url is None:
        return ["-c", 'mcp_servers.flow={url="http://127.0.0.1", enabled=false}']
    config = (
        f'{{url={json.dumps(url)}, bearer_token_env_var="AGENTFLOW_MCP_TOKEN", '
        f'tool_timeout_sec={FORK_TIMEOUT_SECONDS + 10}, '
        f'enabled_tools={json.dumps(flow_tool_names())}, required=true, '
        'default_tools_approval_mode="approve"}'
    )
    return ["-c", f"mcp_servers.flow={config}"]


def _start_args(
    task: str,
    cwd: Path,
    *,
    trusted_host: bool,
    context: CodingExecutionContext | None = None,
) -> list[str]:
    """Build a full-access start command only after the operator's explicit opt-in."""

    if not trusted_host:
        raise RuntimeError(
            "Codex trusted-host full-access execution requires "
            "AGENTFLOW_TRUSTED_HOST_EXECUTION=true"
        )
    args = [
        CODEX_BIN,
        "exec",
        task,
        "--json",
        "-C",
        str(cwd),
        "-s",
        "danger-full-access",
        "--skip-git-repo-check",
    ]
    args.extend(_mcp_args(context))
    args.extend(["-c", 'shell_environment_policy.inherit="all"'])
    return args


class _ThreadObserver:
    """Use the first valid Codex thread for both early reporting and the terminal result."""

    def __init__(self, report: Callable[[str], None] | None) -> None:
        self.report = report
        self.partial = bytearray()
        self.session_id: str | None = None

    def __call__(self, chunk: bytes) -> None:
        if self.session_id:
            return
        lines = chunk.split(b"\n")
        for line in lines[:-1]:
            self.partial.extend(line)
            self.session_id = _thread_id(self.partial)
            self.partial.clear()
            if self.session_id:
                if self.report:
                    self.report(self.session_id)
                return
        self.partial.extend(lines[-1])

    def finish(self) -> str | None:
        # A final JSON record without a newline can only be consumed at EOF.
        return self.session_id or _thread_id(self.partial)


def _thread_id(line: bytearray) -> str | None:
    if not line.strip():
        return None
    try:
        event = json.loads(line)
    except (ValueError, RecursionError):
        return None
    if isinstance(event, dict) and event.get("type") == "thread.started":
        sid = event.get("thread_id")
        if isinstance(sid, str) and re.fullmatch(CODEX_THREAD_ID, sid):
            return sid
    return None


class CodexAgent(CliCodingAgent):
    """Adapt Codex coding requests and native history to the worker CodingAgent contract."""

    backend = "codex"
    display_name = "Codex"
    trusted_host_requirement = "Codex trusted-host full-access execution"

    def __init__(self, *, trusted_host: bool = False, timeout: float = 1200.0,
                 max_output_bytes: int = 8 * 1024 * 1024, permissions: PermissionProfile = FULL_ACCESS,
                 history_files: Path | None = None):
        super().__init__(
            trusted_host=trusted_host, timeout=timeout,
            max_output_bytes=max_output_bytes, permissions=permissions,
        )
        self._rollouts = CodexRollouts()
        self._history = CodexHistory(self._rollouts, history_files=history_files)

    async def discover_models(self) -> list[CatalogModel]:
        def parse(row: dict) -> CatalogModel | None:
            if row["visibility"] != "list":
                return None
            levels = row["supported_reasoning_levels"]
            if not isinstance(levels, list):
                raise TypeError
            return CatalogModel(id=row["slug"], displayName=row["display_name"],
                                efforts=[level["effort"] for level in levels])

        # Omit --bundled to use Codex's native refresh policy.
        return await read_model_catalog([CODEX_BIN, "debug", "models"], _codex_environment(), parse)

    async def read_usage(self, session_id: str) -> AgentUsage | None:
        async with asyncio.timeout(1):
            return await asyncio.to_thread(read_usage, self._rollouts, session_id)

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        """Read native rollout history independently of coding authorization."""
        return self._history.query(query)

    async def register_file(
        self, source: Path | str, files: WorkerFileService, *, session_id: str | None = None,
    ) -> str:
        """Resolve relative links against the Codex session before registering the file identity."""
        if session_id is not None and isinstance(source, Path) and not source.is_absolute():
            try:
                root = await asyncio.to_thread(self._history.working_directory, session_id)
            except FileNotFoundError:
                raise FileFailure("file_not_found") from None
            except (ConversationFailure, OSError, ValueError, RuntimeError):
                raise FileFailure("file_unreadable") from None
            source = await asyncio.to_thread(resolve_session_file, root, source)
        return await super().register_file(source, files)

    async def _resume_settings(
        self, session_id: str, model: str | None, effort: str | None,
    ) -> tuple[str | None, str | None]:
        if model is None:
            try:
                saved = await asyncio.to_thread(self._history.initial_model_settings, session_id)
            except (ConversationFailure, OSError, ValueError, RecursionError):
                # Let Codex handle unavailable/legacy history and classify missing sessions.
                logger.warning("Could not read the original Codex model settings for resume")
            else:
                if saved is not None:
                    model = saved.model
                    if effort is None:
                        effort = saved.effort
        return model, effort

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None = None,
        output_schema: Path | None = None, context: CodingExecutionContext | None = None,
        model: str | None = None, effort: str | None = None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        """Supervise Codex's native stream and bounded final-message file."""
        prompt = cli_prompt(prompt)
        self._require_trusted_host()
        if session_id is None:
            args = _start_args(prompt, cwd, trusted_host=self.trusted_host, context=context)
        else:
            # exec resume applies the new CLI process's config to the existing thread.
            model, effort = await self._resume_settings(session_id, model, effort)
            # An explicit exec directory overrides the saved session's working directory.
            # Replace saved capabilities for every process, including recovered sessions.
            args = [
                CODEX_BIN, "exec", "-C", str(cwd), "resume", session_id, prompt,
                "--json", "--skip-git-repo-check",
                "-c", 'sandbox_mode="danger-full-access"',
                *_mcp_args(context),
                "-c", 'shell_environment_policy.inherit="all"',
            ]
        if model is not None:
            args.extend(["--model", model])
        if effort is not None:
            args.extend(["-c", f"model_reasoning_effort={json.dumps(effort)}"])
        with tempfile.TemporaryDirectory(prefix="agentflow-coding-") as directory:
            run_directory = Path(directory)
            if context:
                for path in write_images(context.images, run_directory):
                    args.extend(["--image", str(path)])
            environment = _codex_environment(context=context)
            if context is not None and context.github is not None:
                environment.update(github_environment(context.github, run_directory, environment))
            last_file = run_directory / "last-message.txt"
            args += ["-o", str(last_file)]
            if output_schema is not None:
                args += ["--output-schema", str(output_schema)]

            logger.info("codex run started: resume={} output_schema={}", session_id is not None, output_schema is not None)
            thread = _ThreadObserver(context.on_session_started if context else None)
            process = await run_cli_process(
                args, cwd=cwd, env=environment, timeout=self.timeout, timeout_kind="idle", grace=0,
                observe_stdout=thread,
            )
            observed = thread.finish()
            interrupted_session = session_id or observed
            if process.timed_out:
                timeout_detail = f"Codex: no new stdout/stderr for {self.timeout:g}s; execution timed out"
                logger.error(timeout_detail)
                return CodingExecutionResult(session_id=interrupted_session, last_message="", exit_code=124,
                                             failure_detail=timeout_detail, failure_kind="timeout")
            if process.overflow:
                return CodingExecutionResult(session_id=interrupted_session, last_message="", exit_code=1,
                    failure_detail="Codex execution output exceeded byte limit", failure_kind="output_limit")

            sid = observed or session_id
            raw = b""
            if last_file.exists():
                with last_file.open("rb") as stream:
                    # The common final check cannot bound disk reads after native execution.
                    raw = stream.read(max_output_bytes + 1)
            if len(raw) > max_output_bytes:
                return CodingExecutionResult(session_id=sid, last_message="", exit_code=1,
                    failure_detail="Codex final answer exceeded byte limit", failure_kind="output_limit")
            last_message = raw.decode()
            stderr_text = process.stderr.decode(errors="replace") if process.exit_code else None
            if process.exit_code != 0:
                logger.error("codex exit={}", process.exit_code)
                # Only a complete pre-execution rejection permits fallback. Generic errors or
                # partial output may follow edits or a push and must not replay execution.
                error_lines = (stderr_text or "").strip().splitlines()
                if (session_id and not process.stdout.strip() and not last_message.strip() and error_lines
                        and error_lines[-1] == "Error: thread/resume: thread/resume failed: "
                        f"no rollout found for thread id {session_id} (code -32600)"):
                    raise SessionUnavailable("Codex rejected the saved session before execution")
            return redact_execution_result(
                CodingExecutionResult(
                    session_id=sid, last_message=last_message, exit_code=process.exit_code,
                    failure_detail=stderr_text, model=model,
                ),
                credential_values(environment),
            )
