"""Execute one Antigravity CLI print-mode turn in the caller's workspace."""

import json
import os
import tempfile
from pathlib import Path
from typing import get_args
from uuid import UUID

from app.contracts.catalog import AgyEffort, CatalogModel
from app.contracts.conversation import HistoryPage, HistoryQuery
from app.domain.json import strict_json
from app.domain.models import CodingExecutionContext, CodingExecutionResult
from app.worker.coding_agent import AgentPrompt, CodingAgent, cli_prompt
from app.worker.execution.agy_history import read_agy_history
from app.worker.execution.cli_process import ProcessResult, run_cli_process
from app.worker.execution.credentials import (
    credential_values,
    git_credential_environment,
    inherited_agent_environment,
    redact_agent_text,
)
from app.worker.execution.gh import github_environment
from app.worker.execution.input_images import write_images
from app.worker.execution.prompts import add_backend_instructions
from app.worker.model_catalog import CatalogUnavailable, read_catalog_output


def _conversation_id(value: object) -> str:
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise ValueError("invalid agy conversation ID")
    return value


def _result(process: ProcessResult, expected: str | None, *, schema: bool) -> CodingExecutionResult:
    """Accept one complete init/result pair from the requested native conversation."""
    lines = (strict_json(line) for line in process.stdout.splitlines() if line.strip())
    native = None
    session = expected
    try:
        init = next(lines, None)
        if isinstance(init, dict) and init.get("event") == "init":
            candidate = _conversation_id(init.get("conversation_id"))
            if expected is None or expected == f"agy-{candidate}":
                native, session = candidate, f"agy-{candidate}"
    except (ValueError, RecursionError):
        pass  # A truncated init cannot establish a new session on failure.
    if process.timed_out:
        return CodingExecutionResult(session, "", 124, "agy exceeded the idle timeout", "timeout")
    if process.overflow:
        return CodingExecutionResult(session, "", 1, "agy output exceeded the byte limit", "output_limit")
    if process.exit_code:
        detail = process.stderr.decode(errors="replace").strip() or "agy exited unsuccessfully"
        return CodingExecutionResult(session, "", process.exit_code, detail, "backend_error")
    if native is None:
        return CodingExecutionResult(expected, "", 1, "Invalid agy session initialization", "invalid_response")
    try:
        final = None
        for event in lines:
            if not isinstance(event, dict) or final is not None:
                raise ValueError
            if event.get("event") == "step_update":
                step = event.get("step_update")
                if not isinstance(step, dict) or step.get("conversation_id") != native:
                    raise ValueError
                continue
            if event.get("event") != "result" or not isinstance(event.get("result"), dict):
                raise ValueError
            final = event["result"]
        if final is None or final.get("conversation_id") != native:
            raise ValueError
        if final.get("status") != "SUCCESS":
            error = final.get("error")
            detail = error if isinstance(error, str) and error else "agy did not complete the turn"
            return CodingExecutionResult(session, "", 1, detail, "backend_error")
        answer = (json.dumps(final["structured_output"], ensure_ascii=False, allow_nan=False)
                  if schema else final.get("response"))
        if not isinstance(answer, str):
            raise TypeError
        return CodingExecutionResult(session, answer, 0)
    except (KeyError, TypeError, ValueError, RecursionError):
        return CodingExecutionResult(expected, "", 1, "Invalid agy result stream", "invalid_response")


class AgyAgent(CodingAgent):
    """Use agy -p for starts and --conversation for explicit, same-backend resumes."""

    backend = "agy"

    def __init__(self, *, trusted_host: bool = False, timeout: float = 1200.0):
        self.trusted_host = trusted_host
        self.timeout = timeout

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        return read_agy_history(query)

    async def discover_models(self) -> list[CatalogModel]:
        """Group the tiered slugs from `agy models` into base models for --model and --effort."""
        models: dict[str, CatalogModel] = {}
        try:
            output = await read_catalog_output(["agy", "models"], inherited_agent_environment(os.environ))
            for row in output.decode().splitlines():
                if not row.strip():
                    continue
                slug, label = row.strip().split(maxsplit=1)
                base, _, tier = slug.rpartition("-")
                suffix = f" ({tier})"
                adjustable = bool(base and tier in get_args(AgyEffort) and label.lower().endswith(suffix))
                key = base if adjustable else slug
                if key not in models:
                    models[key] = CatalogModel(id=key, displayName=label[:-len(suffix)] if adjustable else label,
                                               efforts=[])
                if adjustable and tier not in models[key].efforts:
                    models[key].efforts.append(tier)
            return list(models.values())
        except (OSError, ValueError):
            raise CatalogUnavailable("agy model catalog unavailable") from None

    async def _run(
        self, prompt: AgentPrompt, cwd: Path, *, session_id: str | None,
        output_schema: Path | None, context: CodingExecutionContext | None,
        model: str | None, effort: str | None, max_output_bytes: int,
    ) -> CodingExecutionResult:
        if not self.trusted_host:
            raise RuntimeError("agy trusted-host execution requires AGENTFLOW_TRUSTED_HOST_EXECUTION=true")
        args = ["agy", "--output-format", "stream-json", "--dangerously-skip-permissions",
                "--disable-slash-commands"]
        if session_id is not None:
            prefix, _, native = session_id.partition("-")
            try:
                if prefix != "agy":
                    raise ValueError
                args.extend(["--conversation", _conversation_id(native)])
            except ValueError:
                return CodingExecutionResult(session_id, "", 1, "Expected an agy session ID", "configuration")
        if output_schema is not None:
            args.extend(["--json-schema", str(output_schema.absolute())])
        if model is not None:
            args.extend(["--model", model])
        if effort is not None:
            args.extend(["--effort", effort])

        environment = inherited_agent_environment(os.environ)
        text = cli_prompt(prompt)
        with tempfile.TemporaryDirectory(prefix="agentflow-agy-") as directory:
            run = Path(directory)
            secrets = list(credential_values(environment))
            if context:
                if (context.mcp_url is None) != (context.mcp_token is None):
                    raise ValueError("worker MCP requires an endpoint and scoped token together")
                if context.github:
                    environment.update(git_credential_environment(context.github.token))
                    environment.update(github_environment(context.github, run, environment))
                    secrets.append(context.github.token.get_secret_value())
                if context.mcp_token is not None:
                    token = context.mcp_token.get_secret_value()
                    secrets.append(token)
                    # agy discovers .agents/mcp_config.json in additional workspace roots.
                    # Never stage job credentials or replace the project's own MCP configuration.
                    config = run / "tools" / ".agents"
                    config.mkdir(parents=True)
                    (config / "mcp_config.json").write_text(json.dumps({"mcpServers": {"flow": {
                        "serverUrl": context.mcp_url, "headers": {"Authorization": f"Bearer {token}"},
                    }}}))
                    args.extend(["--add-dir", str(config.parent)])
                if context.images:
                    images = run / "images"
                    images.mkdir()
                    paths = write_images(context.images, images)
                    args.extend(["--add-dir", str(images)])
                    extra = "\n\nRead the supplied task images:\n" + "\n".join(map(str, paths))
                    text = add_backend_instructions(text, extra)
            try:
                process = await run_cli_process([*args, "-p", text], cwd=cwd, env=environment,
                                                timeout=self.timeout, timeout_kind="idle")
            except FileNotFoundError:
                return CodingExecutionResult(session_id, "", 1, "agy executable unavailable", "configuration")
            result = _result(process, session_id, schema=output_schema is not None)
            result.last_message = redact_agent_text(result.last_message, secrets)
            if result.failure_detail:
                result.failure_detail = redact_agent_text(result.failure_detail, secrets)[-4000:]
            return result
