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
    InferenceError,
    InferenceFailure,
    InferenceOutput,
    InferenceTask,
)
from app.domain.models import CodingBackend, CodingExecutionContext, CodingExecutionResult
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


class AskRunner:
    """Run both prepared and standalone Ask inputs with one agent invocation lifecycle."""

    def __init__(
        self, context: Callable[[ExitStack, CodingBackend | None], tuple[CodingAgent, Path]] | None = None,
    ) -> None:
        self.context = context

    @overload
    async def ask(
        self,
        request: InferenceTask, *, coding_agent: CodingBackend | None = None, model: str | None = None, effort: str | None = None,
    ) -> InferenceOutput: ...

    @overload
    async def ask(
        self,
        request: WorkspaceAskInput, *, agent: CodingAgent, cwd: Path,
        model: str | None, effort: str | None, skill_dirs: tuple[Path, ...] = (),
        record: Callable[[CodingExecutionResult], None] | None = None,
    ) -> WorkspaceAskOutput: ...

    async def ask(
        self,
        request: InferenceTask | WorkspaceAskInput, *, agent: CodingAgent | None = None, cwd: Path | None = None,
        coding_agent: CodingBackend | None = None,
        model: str | None = None, effort: str | None = None, skill_dirs: tuple[Path, ...] = (),
        record: Callable[[CodingExecutionResult], None] | None = None,
    ) -> InferenceOutput | WorkspaceAskOutput:
        """Run one Ask and project its result after recording any workspace invocation."""
        prompt: AgentPrompt = request.messages
        schema: Path | dict[str, JsonValue] | None = request.output_schema
        context = None
        with ExitStack() as cleanup:
            if isinstance(request, InferenceTask):
                if self.context is None:
                    raise InferenceError(InferenceFailure(code="configuration"))
                agent, cwd = self.context(cleanup, coding_agent)
            if agent is None or cwd is None:
                raise ValueError("Ask requires an authorized agent and working directory")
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
            if isinstance(request, InferenceTask):
                raise InferenceError(InferenceFailure(
                    code="execution_timeout" if run.failure_kind == "timeout" else run.failure_kind or "backend_error",
                    retry_after_seconds=run.retry_after_seconds,
                ), backend=agent.adapter_version)
            raise AskExecutionError(run)
        fields = AskOutputFields(
            request_id=request.request_id, request_digest=request.digest, text=run.last_message,
            adapter_version=agent.adapter_version, model=run.model,
        )
        if isinstance(request, WorkspaceAskInput):
            return WorkspaceAskOutput(**fields, session_id=run.session_id)
        return InferenceOutput(**fields)
