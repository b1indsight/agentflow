"""Codex execution via App Server and attempt history from SQLite."""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import tempfile
from collections.abc import Mapping
from contextlib import closing, nullcontext
from pathlib import Path

from loguru import logger

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import (
    Attachment,
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
)
from app.contracts.protocol.execution import AgentUsage
from app.contracts.protocol.tools import FORK_TIMEOUT_SECONDS, flow_tool_names
from app.domain.models import CodingExecutionContext, CodingExecutionResult
from app.worker.agents.base import AgentPrompt, CliCodingAgent, cli_prompt, mcp_endpoint
from app.worker.agents.codex.app_server import run_app_server
from app.worker.agents.codex.converter import redact_text, redact_timestamp, redact_tool_name
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.codex.usage import read_usage
from app.worker.agents.history_file import (
    MAX_PAGE,
    HistoryPageBuilder,
    tool_summary,
    unsafe_call_id,
)
from app.worker.agents.history_store import HistoryStore
from app.worker.agents.model_catalog import read_model_catalog
from app.worker.permissions import FULL_ACCESS, PermissionProfile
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
                 history_store: HistoryStore | None = None):
        super().__init__(
            trusted_host=trusted_host, timeout=timeout,
            max_output_bytes=max_output_bytes, permissions=permissions,
        )
        self._history_store = history_store
        self._rollouts = CodexRollouts()
        self._history = CodexHistory(self._rollouts)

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
        if not self._history_store or not query.attempt_id:
            return HistoryPage(session_id=query.session_id, status="not_found")
        offset, identity = query.position
        source = f"attempt:{query.attempt_id}"
        if identity is not None and identity != source:
            raise ConversationFailure("cursor_invalid")
        secrets = credential_values(os.environ)
        page = HistoryPageBuilder(query, MAX_PAGE)
        try:
            store = self._history_store
            if not query.read_only:
                rows = store.export_jsonl(query.attempt_id, offset=offset, limit=query.limit + 1, with_attachments=True)
            else:
                lines = store.export_jsonl(query.attempt_id, offset=offset, limit=query.limit + 1)
                rows = ((line, []) for line in lines)
            with closing(rows):
                for raw, saved in rows:
                    if page.at_limit:
                        return page.finish(offset, source, has_more=True)
                    item = HistoryItem.model_validate_json(raw)
                    item.id = f"{query.session_id}:recorded:{offset + 1}"
                    item.timestamp = redact_timestamp(item.timestamp, secrets)
                    if unsafe_call_id(item.call_id, secrets):
                        item = tool_summary(item.id, item.timestamp, result=item.kind == "tool_result")
                    else:
                        content = item.content
                        content.text = redact_text(content.text, secrets)
                        if content.name:
                            content.name = redact_tool_name(content.name, secrets)
                        if content.arguments:
                            content.arguments = redact_text(content.arguments, secrets)
                        item._attachments = [Attachment(ref.handle, redact_text(ref.name, secrets), ref.media_type, ref.link)
                                             for ref in saved if ref.link in content.text]
                    if not page.try_append(item):
                        if offset == query.position[0]:
                            raise ConversationFailure("history_limit")
                        return page.finish(offset, source, has_more=True)
                    offset += 1
        except (OSError, ValueError, TypeError, OverflowError, sqlite3.Error) as error:
            raise ConversationFailure("history_unreadable") from error
        if not offset and identity is None:
            return HistoryPage(session_id=query.session_id, status="not_found")
        return page.finish(offset, source, has_more=False)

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
        """Supervise one isolated Codex App Server stdio process per execution."""
        self._require_trusted_host()
        with tempfile.TemporaryDirectory(prefix="agentflow-coding-") as directory:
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
            store = self._history_store
            owner = context.history_owner if context else None
            recording = store.recording(*owner) if store and owner else nullcontext(None)

            async with recording as writer:
                return await run_app_server(
                    args,
                    cwd=cwd,
                    environment=environment,
                    secrets=secrets,
                    history=writer,
                    session_id=session_id,
                    thread=thread,
                    turn=turn,
                    model=model,
                    timeout=self.timeout,
                    max_output_bytes=max_output_bytes,
                    on_session_started=context.on_session_started if context else None,
                )
