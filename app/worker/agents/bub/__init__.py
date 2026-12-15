"""One isolated bub completion; credentials never enter generic task or result models."""

import os
import sys
from importlib.metadata import PackageNotFoundError, version
from pathlib import Path
from tempfile import TemporaryDirectory

from pydantic import BaseModel, Field, JsonValue, SecretStr

from app.contracts.catalog import CatalogModel
from app.contracts.conversation import HistoryPage, HistoryQuery
from app.domain.inference_models import (
    MAX_INPUT_BYTES,
    MAX_OUTPUT_BYTES,
    InferenceFailure,
    InferenceMessage,
)
from app.domain.json import strict_json
from app.domain.models import CodingExecutionContext, CodingExecutionResult, SessionUnavailable
from app.worker.agents.base import AgentPrompt, CodingAgent
from app.worker.agents.cli_process import run_cli_process


class Completion(BaseModel, extra="forbid"):
    """Private child input. Job identity and deadlines belong to the parent worker."""

    messages: list[InferenceMessage] = Field(min_length=1, max_length=64)
    output_schema: dict[str, JsonValue] | None
    max_output_bytes: int = Field(ge=0, le=MAX_OUTPUT_BYTES)


class BubCodingAgent(CodingAgent):
    """Stateless, tool-free backend. Only its isolated child loads the model SDK."""

    backend = "bub"
    trusted_host = None
    adapter_version = "bub-0.4.1/v1"
    max_output_bytes = MAX_OUTPUT_BYTES

    def __init__(self, *, model: str = "", api_key: SecretStr | None = None,
                 api_base: str | None = None) -> None:
        self.model, self.api_key, self.api_base = model.strip(), api_key, api_base

    @property
    def configured(self) -> bool:
        """Any supplied setting enables preflight; only a complete configuration can register."""
        return bool(self.model or (self.api_key and self.api_key.get_secret_value().strip())
                    or (self.api_base and self.api_base.strip()))

    def configuration_failure(self) -> InferenceFailure | None:
        parts = self.model.split(":", 1)
        if (len(parts) != 2 or not all(part.strip() for part in parts)
                or not self.api_key or not self.api_key.get_secret_value().strip()):
            return InferenceFailure(code="configuration")
        try:
            if version("bub") != "0.4.1":
                return InferenceFailure(code="configuration")
        except PackageNotFoundError:
            return InferenceFailure(code="configuration")
        return None

    async def discover_models(self) -> list[CatalogModel]:
        return []  # No model selection or discovery; the host pins the model at startup.

    async def read_usage(self, session_id: str) -> None:
        return None

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        return HistoryPage(session_id=query.session_id, status="unsupported")

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None,
        output_schema: Path | None, context: CodingExecutionContext | None,
        model: str | None, effort: str | None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        if session_id is not None:
            raise SessionUnavailable("bub has no resumable sessions")
        if (context is not None or effort is not None or model not in (None, self.model)
                or self.configuration_failure() is not None):
            return CodingExecutionResult(None, "", 1, failure_kind="configuration")
        try:
            request = Completion.model_validate({
                "messages": [{"role": "user", "content": prompt}] if isinstance(prompt, str) else prompt,
                "output_schema": strict_json(output_schema.read_bytes()) if output_schema else None,
                "max_output_bytes": min(max_output_bytes, MAX_OUTPUT_BYTES),
            }).model_dump_json().encode()
            if len(request) > MAX_INPUT_BYTES:
                return CodingExecutionResult(None, "", 1, failure_kind="configuration")
        except ValueError:
            return CodingExecutionResult(None, "", 1, failure_kind="configuration")
        assert self.api_key is not None
        env = {
            "PATH": os.defpath, "LANG": "C.UTF-8",
            "AGENTFLOW_JUDGE_MODEL": self.model,
            "AGENTFLOW_JUDGE_API_KEY": self.api_key.get_secret_value(),
        }
        if self.api_base:
            env["AGENTFLOW_JUDGE_API_BASE"] = self.api_base
        with TemporaryDirectory(prefix="agentflow-inference-", dir=cwd) as directory:
            env["BUB_HOME"] = directory
            # Bound concurrent pipes, allowing JSON escaping overhead on the answer envelope.
            process = await run_cli_process(
                [sys.executable, "-I", "-m", "app.worker.agents.bub"], cwd=Path(directory), env=env,
                input_data=request, max_stdout=MAX_OUTPUT_BYTES * 6 + 4096, max_stderr=16_000,
                grace=0, start_new_session=False,
            )
        if process.timed_out:
            return CodingExecutionResult(None, "", 124, failure_kind="timeout")
        if process.overflow:
            return CodingExecutionResult(None, "", 1, failure_kind="output_limit")
        if process.exit_code != 0:
            return CodingExecutionResult(None, "", 1, failure_kind="backend_error")
        try:
            data = strict_json(process.stdout)
            if isinstance(data, str) and data.strip():
                return CodingExecutionResult(None, data, 0, model=self.model)
            failure = InferenceFailure.model_validate(data)
            return CodingExecutionResult(None, "", 1, failure_kind=failure.code,
                                         retry_after_seconds=failure.retry_after_seconds)
        except ValueError:
            return CodingExecutionResult(None, "", 1, failure_kind="invalid_response")
