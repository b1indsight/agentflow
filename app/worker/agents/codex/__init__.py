"""Codex coding execution via App Server and read-only native rollout history."""

from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from itertools import chain
from pathlib import Path

from loguru import logger

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import ConversationFailure, HistoryPage, HistoryQuery
from app.contracts.files import FileFailure
from app.contracts.protocol.execution import AgentUsage
from app.contracts.protocol.tools import FORK_TIMEOUT_SECONDS, flow_tool_names
from app.domain.models import CodingExecutionContext, CodingExecutionResult
from app.worker.agents.base import AgentPrompt, CliCodingAgent, cli_prompt, mcp_endpoint
from app.worker.agents.codex.app_server import run_app_server
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.codex.usage import read_usage
from app.worker.agents.model_catalog import read_model_catalog
from app.worker.agents.recording import HistoryRecorder, RecordedHistoryPage, recorded_page
from app.worker.permissions import FULL_ACCESS, PermissionProfile
from app.worker.state.database import ExecutionStateError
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
    return agent_environment(source, context, backend="codex")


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


def _app_server_args(context: CodingExecutionContext | None = None) -> list[str]:
    """Build the per-execution App Server command line with task-scoped MCP overrides."""
    return [
        CODEX_BIN,
        "app-server",
        *_mcp_args(context),
        "-c",
        'shell_environment_policy.inherit="all"',
    ]


class CodexAgent(CliCodingAgent):
    """Adapt Codex coding requests (via App Server) and native rollout history to CodingAgent."""

    backend = "codex"
    display_name = "Codex"
    trusted_host_requirement = "Codex trusted-host full-access execution"

    def __init__(self, *, trusted_host: bool = False, timeout: float = 1200.0,
                 max_output_bytes: int = 8 * 1024 * 1024, permissions: PermissionProfile = FULL_ACCESS,
                 history_files: Path | None = None, recorder: HistoryRecorder | None = None):
        super().__init__(
            trusted_host=trusted_host, timeout=timeout,
            max_output_bytes=max_output_bytes, permissions=permissions,
        )
        self._recorder = recorder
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
        """Select the authoritative session source for direct and broker reads alike."""
        if self._recorder:
            try:
                recorded = recorded_page(self._recorder.store, query)
            except (sqlite3.Error, ExecutionStateError, OSError, ValueError) as error:
                raise ConversationFailure("history_unreadable") from error
            if recorded is not None:
                page, refs = recorded
                return RecordedHistoryPage(**page.model_dump(), attachments=refs)
        return self._history.query(query)

    async def register_file(
        self, source: Path | str, files: WorkerFileService, *, session_id: str | None = None,
    ) -> str:
        """Resolve relative links against the Codex session before registering the file identity."""
        if session_id is not None and isinstance(source, Path):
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

    @asynccontextmanager
    async def _recording(
        self, context: CodingExecutionContext | None, secrets: tuple[str, ...], *, resume: bool = False,
    ) -> AsyncIterator[Callable[[str, dict | None], None] | None]:
        """Drain completed events in order, including on cancellation, outside synchronous RPC reads."""
        recorder = self._recorder
        if not recorder or not context or not context.history_owner:
            yield None
            return
        binding, attempt_id = context.history_owner
        converter = CodexHistoryConverter(self._history, secrets)
        # run_cli_process already bounds the entire stdout stream per turn.
        queue: asyncio.Queue[dict | None] = asyncio.Queue()
        sid: str | None = None
        complete = False

        def record(thread: str, event: dict | None) -> None:
            nonlocal sid, complete
            sid = thread
            if event is None:
                # The synchronous RPC driver submits turn/start immediately after this callback.
                try:
                    recorder.store.start_session(thread, resume=resume)
                except ConversationFailure:
                    if not resume:
                        raise
                    # A previous interruption leaves history unavailable until explicit repair.
                    logger.warning("Resuming Flow {} with unavailable history", binding.flow_id)
                if context.on_session_started:
                    context.on_session_started(thread)
                return
            if event.get("method") == "turn/completed":
                complete = True
            queue.put_nowait(dict(event, received_at=datetime.now(UTC).isoformat()))

        async def consume() -> None:
            try:
                while event := await queue.get():
                    assert sid is not None
                    # A single RPC driver owns one thread. Coalesce ready notifications without
                    # delaying an isolated message until another event arrives.
                    events = [event]
                    finished = False
                    while not queue.empty():
                        following = queue.get_nowait()
                        if following is None:
                            finished = True
                            break
                        events.append(following)
                    thread = sid
                    items = chain.from_iterable(converter.convert(thread, message) for message in events)
                    await recorder.append(sid, items, binding=binding, attempt_id=attempt_id)
                    if finished:
                        break
                if sid is not None:
                    finish = recorder.store.finish_turn if complete else recorder.store.recording_failed
                    await asyncio.to_thread(finish, sid)
            except (ConversationFailure, OSError, ValueError, RuntimeError, sqlite3.Error) as error:
                if sid is not None:
                    try:
                        await asyncio.to_thread(recorder.store.recording_failed, sid)
                    except (OSError, ValueError, RuntimeError, sqlite3.Error):
                        logger.error("Could not persist history failure for Flow {}", binding.flow_id)
                logger.error("Stopped recording Codex history for Flow {} Attempt {} ({})",
                             binding.flow_id, attempt_id, type(error).__name__)

        consumer = asyncio.create_task(consume())
        try:
            yield record
        finally:
            queue.put_nowait(None)
            # A stop during the drain must not cancel the task owning the pending writes.
            cancelled = False
            while not consumer.done():
                try:
                    await asyncio.shield(consumer)
                except asyncio.CancelledError:
                    cancelled = True
            consumer.result()
            if cancelled:
                raise asyncio.CancelledError

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None = None,
        output_schema: Path | None = None, context: CodingExecutionContext | None = None,
        model: str | None = None, effort: str | None = None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        """Supervise one isolated Codex App Server stdio process per execution."""
        self._require_trusted_host()
        thread: dict = {"cwd": str(cwd), "approvalPolicy": "never", "sandbox": "danger-full-access"}
        if session_id is not None:
            model, effort = await self._resume_settings(session_id, model, effort)
            thread["threadId"] = session_id
            # Keep long histories out of the bounded RPC stream.
            thread["excludeTurns"] = True
        if model is not None:
            thread["model"] = model
        args = _app_server_args(context)
        environment = _codex_environment(context=context)
        with tempfile.TemporaryDirectory(prefix="agentflow-coding-") as directory:
            root = Path(directory)
            inputs: list[dict] = [{"type": "text", "text": cli_prompt(prompt)}]
            if context:
                if context.github is not None:
                    environment.update(github_environment(context.github, root, environment))
                inputs.extend({"type": "localImage", "path": str(path)}
                              for path in write_images(context.images, root))
            turn: dict = {"input": inputs}
            if effort is not None:
                turn["effort"] = effort
            if output_schema is not None:
                turn["outputSchema"] = json.loads(output_schema.read_bytes())
            logger.info("codex run started: resume={} output_schema={}",
                        session_id is not None, output_schema is not None)
            secrets = credential_values(environment)
            async with self._recording(context, secrets, resume=session_id is not None) as record:
                def started(sid: str) -> None:
                    if record is not None:
                        record(sid, None)
                    elif context and context.on_session_started:
                        context.on_session_started(sid)

                return await run_app_server(
                    args,
                    cwd=cwd,
                    environment=environment,
                    secrets=secrets,
                    record=record,
                    session_id=session_id,
                    thread=thread,
                    turn=turn,
                    model=model,
                    timeout=self.timeout,
                    max_output_bytes=max_output_bytes,
                    on_session_started=started,
                )
