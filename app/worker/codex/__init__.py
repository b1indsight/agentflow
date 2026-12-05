"""Codex coding execution and read-only native rollout history."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import tempfile
from collections.abc import Iterator, Mapping
from io import BytesIO
from itertools import chain
from pathlib import Path

from loguru import logger

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import ConversationFailure, HistoryItem, HistoryPage, HistoryQuery
from app.contracts.files import FileFailure
from app.domain.models import (
    CodingExecutionContext,
    CodingExecutionResult,
    SessionUnavailable,
)
from app.worker.codex.history import CodexHistory
from app.worker.coding_agent import AgentPrompt, CodingAgent, cli_prompt, resolve_session_file
from app.worker.execution.credentials import (
    credential_values,
    git_credential_environment,
    inherited_agent_environment,
    redact_agent_text,
)
from app.worker.execution.gh import github_environment
from app.worker.execution.idle import wait_for_inactivity
from app.worker.execution.input_images import write_images
from app.worker.execution.permissions import (
    FULL_ACCESS,
    PermissionProfile,
    require_supported_permissions,
)
from app.worker.execution.process_groups import process_groups, signal_groups
from app.worker.model_catalog import read_model_catalog
from app.worker.state.file_links import FileLinks
from app.worker.state.history_links import (
    FileRegistrar,
    apply_history_edits,
    history_link_spans,
    markdown_link_edits,
    register_history_links,
)

CODEX_BIN = "codex"


class _OutputLimit(Exception):
    pass


def _codex_environment(
    source: Mapping[str, str] | None = None,
    context: CodingExecutionContext | None = None,
) -> dict[str, str]:
    """Inherit native CLI/MCP configuration, then inject only current task capabilities."""

    environment = inherited_agent_environment(os.environ if source is None else source)
    if context is not None:
        environment.update(git_credential_environment(context.github))
        if context.mcp_token is not None:
            environment["AGENTFLOW_MCP_TOKEN"] = context.mcp_token.get_secret_value()
    return environment


def _mcp_args(context: CodingExecutionContext | None) -> list[str]:
    """Replace saved flow MCP configuration with this run's capability or disable it."""
    url = context.mcp_url if context is not None else None
    token = context.mcp_token if context is not None else None
    if (url is None) != (token is None):
        raise ValueError("worker MCP requires an endpoint and scoped token together")
    if url is None:
        return ["-c", 'mcp_servers.flow={url="http://127.0.0.1", enabled=false}']
    config = (
        f'{{url={json.dumps(url)}, bearer_token_env_var="AGENTFLOW_MCP_TOKEN", '
        'enabled_tools=["open_pr","request_user_input","search_flows"], required=true, default_tools_approval_mode="auto"}'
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


def _parse_thread_id(stdout: bytearray) -> str | None:
    for line in BytesIO(stdout):
        if not line.strip():
            continue
        try:
            evt = json.loads(line)
        except (ValueError, RecursionError):
            continue
        if isinstance(evt, dict) and evt.get("type") == "thread.started":
            sid = evt.get("thread_id")
            if isinstance(sid, str) and sid.strip():
                return sid
    return None


class CodexAgent(CodingAgent):
    """Adapt Codex coding requests and native history to the worker CodingAgent contract."""

    backend = "codex"

    def __init__(self, *, trusted_host: bool = False, timeout: float = 1200.0,
                 max_output_bytes: int = 8 * 1024 * 1024, permissions: PermissionProfile = FULL_ACCESS,
                 image_cache: Path | None = None):
        require_supported_permissions(permissions, agent="Codex")
        self.permissions = permissions
        self.trusted_host = trusted_host
        self.timeout = timeout
        self.max_output_bytes = max_output_bytes
        self._history = CodexHistory(image_cache=image_cache)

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

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        """Read native rollout history independently of coding authorization."""
        page, _ = self._history.query(query)
        return page

    async def read_linked_history(self, query: HistoryQuery, register: FileRegistrar, *, deadline: float) -> HistoryPage:
        """Read a rollout page and render its screenshot results with registered file URLs."""
        async with asyncio.timeout_at(deadline):
            page, images = await asyncio.to_thread(self._history.query, query)
        destinations = history_link_spans(page)
        links = await register_history_links(chain(
            (path for spans in destinations for path in spans.values()),
            (path for files in images.values() for path in files.values()),
        ), register, backend=self.backend, deadline=deadline)

        def edits() -> Iterator[tuple[HistoryItem, str]]:
            for item, spans in zip(page.items, destinations, strict=True):
                if files := images.get(item.id):
                    yield item, json.dumps({
                        "text": item.content.text,
                        "files": [{"name": name, "url": links.get(path)} for name, path in files.items()],
                    }, ensure_ascii=False)
                yield from markdown_link_edits(item, spans, links)

        return apply_history_edits(page, edits())

    def register_file(self, source: Path | str, files: FileLinks, *, session_id: str | None = None) -> str:
        """Resolve relative links against the Codex session before registering the file identity."""
        if session_id is not None and isinstance(source, Path) and not source.is_absolute():
            try:
                root = self._history.working_directory(session_id)
            except FileNotFoundError:
                raise FileFailure("file_not_found") from None
            except (ConversationFailure, OSError, ValueError, RuntimeError):
                raise FileFailure("file_unreadable") from None
            source = resolve_session_file(root, source)
        return super().register_file(source, files)

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None = None,
        output_schema: Path | None = None, context: CodingExecutionContext | None = None,
        model: str | None = None, effort: str | None = None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        """Supervise Codex's native stream and bounded final-message file."""
        prompt = cli_prompt(prompt)
        if not self.trusted_host:
            raise RuntimeError(
                "Codex trusted-host full-access execution requires "
                "AGENTFLOW_TRUSTED_HOST_EXECUTION=true"
            )
        if session_id is None:
            args = _start_args(prompt, cwd, trusted_host=self.trusted_host, context=context)
        else:
            # exec resume applies the new CLI process's config to the existing thread.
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
            # CLI 0.153.4 accepts config overrides on resume, but not start's -C/-s flags.
            # Replace saved capabilities for every process, including recovered sessions.
            args = [
                CODEX_BIN, "exec", "resume", session_id, prompt,
                "--json", "--skip-git-repo-check",
                "-c", f"cwd={json.dumps(str(cwd))}",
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
            proc = await asyncio.create_subprocess_exec(
                *args,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=environment,
                cwd=cwd,
                start_new_session=True,
            )
            stdout, stderr = bytearray(), bytearray()
            loop = asyncio.get_running_loop()
            last_activity = loop.time()

            async def read(stream: asyncio.StreamReader | None, buffer: bytearray) -> None:
                nonlocal last_activity
                assert stream is not None
                while chunk := await stream.read(65536):
                    last_activity = loop.time()
                    available = 8 * 1024 * 1024 - len(buffer)
                    buffer.extend(chunk[:available])
                    if len(chunk) > available:
                        raise _OutputLimit

            tasks = [asyncio.create_task(read(proc.stdout, stdout)),
                     asyncio.create_task(read(proc.stderr, stderr)),
                     asyncio.create_task(proc.wait())]
            io = asyncio.gather(*tasks)

            async def cleanup() -> None:
                # While the CLI is still alive, its shell may own a separate group.
                groups = (await asyncio.to_thread(process_groups, proc.pid)
                          if proc.returncode is None else {proc.pid})
                signal_groups(groups, signal.SIGKILL)
                for task in tasks:
                    if not task.done():
                        task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
                await asyncio.gather(io, return_exceptions=True)

                async def discard(stream: asyncio.StreamReader | None) -> None:
                    assert stream is not None
                    while await stream.read(8192):
                        pass

                # As in the Amp backend, replace bounded readers with discard readers.
                # Overflow can pause a pipe, so waiting for exit alone can never finish.
                draining = asyncio.gather(proc.wait(), discard(proc.stdout), discard(proc.stderr))
                try:
                    await asyncio.wait_for(draining, timeout=5)
                except TimeoutError:
                    logger.warning("Codex cleanup exceeded its limit after termination; a descendant may hold a pipe")
                finally:
                    draining.cancel()
                    await asyncio.gather(draining, return_exceptions=True)

            try:
                await wait_for_inactivity(io, timeout=self.timeout, last_activity=lambda: last_activity)
            except (TimeoutError, _OutputLimit) as error:
                sid = session_id or _parse_thread_id(stdout)
                if isinstance(error, TimeoutError):
                    timeout_detail = f"Codex: no new stdout/stderr for {self.timeout:g}s; execution timed out"
                    logger.error(timeout_detail)
                    return CodingExecutionResult(session_id=sid, last_message="", exit_code=124,
                                                 failure_detail=timeout_detail, failure_kind="timeout")
                return CodingExecutionResult(session_id=sid, last_message="", exit_code=1,
                    failure_detail="Codex execution output exceeded byte limit", failure_kind="output_limit")
            finally:
                stopping = asyncio.create_task(cleanup())
                cancelled = False
                while not stopping.done():
                    try:
                        await asyncio.shield(stopping)
                    except asyncio.CancelledError:
                        cancelled = True
                stopping.result()
                if cancelled:
                    raise asyncio.CancelledError

            sid = _parse_thread_id(stdout) or session_id
            raw = b""
            if last_file.exists():
                with last_file.open("rb") as stream:
                    # The common final check cannot bound disk reads after native execution.
                    raw = stream.read(max_output_bytes + 1)
            if len(raw) > max_output_bytes:
                return CodingExecutionResult(session_id=sid, last_message="", exit_code=1,
                    failure_detail="Codex final answer exceeded byte limit", failure_kind="output_limit")
            secrets = credential_values(environment)
            last_message = redact_agent_text(raw.decode(), secrets)
            detail = redact_agent_text(stderr.decode(errors="replace"), secrets) if proc.returncode else None
            if proc.returncode != 0:
                logger.error("codex exit={}", proc.returncode)
                # Only a complete pre-execution rejection permits fallback. Generic errors or
                # partial output may follow edits or a push and must not replay execution.
                error_lines = stderr.decode(errors="replace").strip().splitlines()
                if (session_id and not stdout.strip() and not last_message.strip() and error_lines
                        and error_lines[-1] == "Error: thread/resume: thread/resume failed: "
                        f"no rollout found for thread id {session_id} (code -32600)"):
                    raise SessionUnavailable("Codex rejected the saved session before execution")
            return CodingExecutionResult(
                session_id=sid, last_message=last_message, exit_code=proc.returncode or 0,
                failure_detail=detail[-4000:] if detail else None, model=model,
            )
