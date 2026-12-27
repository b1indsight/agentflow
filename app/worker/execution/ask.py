"""Single-turn agent execution after the caller authorizes the backend and directory."""

import json
from collections.abc import Callable
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TypedDict, overload

from pydantic import JsonValue

from app.contracts.protocol.ask import WorkspaceAskInput, WorkspaceAskOutput
from app.domain.inference_models import (
    InferenceOutput,
    InferenceTask,
)
from app.domain.models import CodingExecutionContext, CodingExecutionResult
from app.worker.agents.base import AgentPrompt, CodingAgent


class AskExecutionError(Exception):
    """Keep the adapter failure local until the owning Job maps it to a public error."""

    def __init__(self, run: CodingExecutionResult) -> None:
        super().__init__("Ask execution failed")
        self.run = run


class AskOutputFields(TypedDict):
    request_id: str
    request_digest: str
    text: str
    adapter_version: str
    model: str | None


@overload
async def run_ask(
    agent: CodingAgent, request: InferenceTask, cwd: Path, *, model: str | None, effort: str | None,
) -> InferenceOutput: ...


@overload
async def run_ask(
    agent: CodingAgent, request: WorkspaceAskInput, cwd: Path, *,
    model: str | None, effort: str | None, skill_dirs: tuple[Path, ...] = (),
    record: Callable[[CodingExecutionResult], None] | None = None,
) -> WorkspaceAskOutput: ...


async def run_ask(
    agent: CodingAgent, request: InferenceTask | WorkspaceAskInput, cwd: Path, *,
    model: str | None, effort: str | None, skill_dirs: tuple[Path, ...] = (),
    record: Callable[[CodingExecutionResult], None] | None = None,
) -> InferenceOutput | WorkspaceAskOutput:
    """Run one Ask and project its result after recording any workspace invocation."""
    prompt: AgentPrompt = request.messages
    schema: Path | dict[str, JsonValue] | None = request.output_schema
    context = None
    with ExitStack() as cleanup:
        if isinstance(request, WorkspaceAskInput):
            # Only preparation uses a verbatim prompt. Message lists prohibit repository reads.
            message, = request.messages
            prompt = message.content
            context = CodingExecutionContext(
                images=tuple(request.images), skill_dirs=skill_dirs, keep_session=False,
                read_only=True,
            )
            if request.output_schema is not None:
                # A schema dict would cause the adapter to write into the read-only checkout.
                directory = cleanup.enter_context(TemporaryDirectory(prefix="agentflow-ask-schema-"))
                schema = Path(directory) / "output-schema.json"
                schema.write_text(json.dumps(request.output_schema, ensure_ascii=False, allow_nan=False),
                                  encoding="utf-8")
        run = await agent.start(
            prompt, cwd, output_schema=schema, context=context, model=model, effort=effort,
            max_output_bytes=request.max_output_bytes, timeout_seconds=request.timeout_seconds,
        )
    if record is not None:
        record(run)
    if run.exit_code or run.failure_kind is not None:
        raise AskExecutionError(run)
    fields = AskOutputFields(
        request_id=request.request_id, request_digest=request.digest, text=run.last_message,
        adapter_version=agent.adapter_version, model=run.model,
    )
    if isinstance(request, WorkspaceAskInput):
        return WorkspaceAskOutput(**fields, session_id=run.session_id)
    return InferenceOutput(**fields)
