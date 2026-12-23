"""Execute one Antigravity CLI print-mode turn in the caller's workspace."""

import asyncio
import json
import tempfile
from pathlib import Path
from uuid import UUID

from pydantic import JsonValue

from app.contracts.catalog import MODEL_EFFORTS, CatalogModel
from app.contracts.conversation import HistoryPage, HistoryQuery
from app.contracts.protocol.execution import AgentUsage
from app.domain.json import strict_json
from app.domain.models import CodingExecutionContext, CodingExecutionResult, SessionUnavailable
from app.worker.agents.agy.history import agy_working_directory, history_cursor, read_agy_history
from app.worker.agents.agy.usage import read_usage
from app.worker.agents.base import (
    AgentPrompt,
    CliCodingAgent,
    cli_prompt,
    mcp_endpoint,
    redact_execution_result,
)
from app.worker.agents.cli_process import ProcessResult, run_cli_process
from app.worker.agents.model_catalog import CatalogUnavailable, read_catalog_output
from app.worker.transfer import WorkerFileService, resolve_session_file
from app.worker.workspace.credentials import (
    agent_environment,
    credential_values,
    github_environment,
    write_images,
)
from app.worker.workspace.prompts import add_backend_instructions


def _conversation_id(value: object) -> str:
    if not isinstance(value, str) or str(UUID(value)) != value:
        raise ValueError("invalid agy conversation ID")
    return value


def _result(process: ProcessResult, expected: str | None, *, schema: bool, timeout: float) -> CodingExecutionResult:
    """Accept one complete init/result pair from the requested native conversation."""
    lines = (strict_json(line) for line in process.stdout.split(b"\n") if line.strip())
    native = None
    session = expected
    first = None
    try:
        first = next(lines, None)
        if isinstance(first, dict) and first.get("event") == "init":
            candidate = _conversation_id(first.get("conversation_id"))
            if expected is None or expected == f"agy-{candidate}":
                native, session = candidate, f"agy-{candidate}"
    except (ValueError, RecursionError):
        pass  # A truncated init cannot establish a new session on failure.
    if process.timed_out:
        detail = f"Agy: no new stdout/stderr for {timeout:g}s; execution timed out"
        return CodingExecutionResult(session, "", 124, detail, "timeout")
    if process.overflow:
        return CodingExecutionResult(session, "", 1, "Agy execution output exceeded byte limit", "output_limit")
    if process.exit_code:
        detail = process.stderr.decode(errors="replace").strip() or "agy exited unsuccessfully"
        # Only agy's single pre-init, zero-turn rejection proves the executor may safely
        # start a replacement. A later error can follow a push or other tool side effect.
        if expected and b"\n" not in process.stdout.strip() and isinstance(first, dict):
            rejection = first.get("result")
            requested = expected.removeprefix("agy-")
            missing = f'conversation "{requested}" not found'
            if (first.get("event") == "result" and isinstance(rejection, dict)
                    and rejection.get("conversation_id") == requested
                    and rejection.get("status") == "ERROR" and type(rejection.get("num_turns")) is int
                    and rejection["num_turns"] == 0 and rejection.get("error") == missing
                    and detail == f"error: {missing}"):
                raise SessionUnavailable("agy rejected the saved conversation before execution")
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


class AgyAgent(CliCodingAgent):
    """Use agy -p for starts and --conversation for explicit, same-backend resumes."""

    backend = "agy"
    display_name = "Agy"
    trusted_host_requirement = "agy trusted-host execution"

    async def read_usage(self, session_id: str) -> AgentUsage | None:
        return await read_usage(session_id)

    history_cursor = staticmethod(history_cursor)

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        return read_agy_history(query)

    async def register_file(
        self, source: Path | str, files: WorkerFileService, *, session_id: str | None = None,
    ) -> str:
        if session_id and isinstance(source, Path) and not source.is_absolute():
            root = await asyncio.to_thread(agy_working_directory, session_id)
            source = await asyncio.to_thread(resolve_session_file, root, source)
        return await super().register_file(source, files, session_id=session_id)

    async def discover_models(self) -> list[CatalogModel]:
        """Group the tiered slugs from `agy models` into base models for --model and --effort."""
        models: dict[str, CatalogModel] = {}
        try:
            output = await read_catalog_output(["agy", "models"], agent_environment())
            for row in output.decode().splitlines():
                if not row.strip():
                    continue
                slug, label = row.strip().split(maxsplit=1)
                base, _, tier = slug.rpartition("-")
                suffix = f" ({tier})"
                adjustable = bool(base and tier in MODEL_EFFORTS and label.lower().endswith(suffix))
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
        self._require_trusted_host()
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
        if session_id is None and model is not None:
            args.extend(["--model", model])
        if session_id is None and effort is not None:
            args.extend(["--effort", effort])

        environment = agent_environment(context=context, include_mcp_token=False)
        text = cli_prompt(prompt)
        with tempfile.TemporaryDirectory(prefix="agentflow-agy-") as directory:
            run = Path(directory)
            secrets = list(credential_values(environment))
            url, token = mcp_endpoint(context)
            # Supply the reserved server for every turn, including answer-only inference.
            # Keep its token out of argv, the checkout and the user's permanent configuration.
            flow: dict[str, JsonValue] = {"serverUrl": "http://127.0.0.1:0/mcp", "disabled": True}
            if token is not None and url is not None:
                secrets.append(token)
                flow = {"serverUrl": url, "headers": {"Authorization": f"Bearer {token}"}}
            config = run / "tools" / ".agents"
            config.mkdir(parents=True)
            (config / "mcp_config.json").write_text(json.dumps({"mcpServers": {"flow": flow}}))
            args.extend(["--add-dir", str(config.parent)])
            if context:
                if context.github:
                    environment.update(github_environment(context.github, run, environment))
                    secrets.append(context.github.token.get_secret_value())
                if context.images:
                    images = run / "images"
                    images.mkdir()
                    paths = write_images(context.images, images)
                    args.extend(["--add-dir", str(images)])
                    extra = "\n\nRead the supplied task images:\n" + "\n".join(map(str, paths))
                    text = add_backend_instructions(text, extra)
                for skill_dir in dict.fromkeys(context.skill_dirs):
                    args.extend(["--add-dir", str(skill_dir)])
            init = bytearray()
            report = context.on_session_started if context and session_id is None else None

            def observe(chunk: bytes) -> None:
                """Only the first complete init event may identify an active transcript."""
                nonlocal report
                if not report:
                    return
                if not init:
                    chunk = chunk.lstrip()
                prefix, newline, _ = chunk.partition(b"\n")
                init.extend(prefix)
                if not newline:
                    return
                callback, report = report, None
                try:
                    event = strict_json(bytes(init))
                    if isinstance(event, dict) and event.get("event") == "init":
                        callback("agy-" + _conversation_id(event.get("conversation_id")))
                except (ValueError, RecursionError):
                    return  # _result handles malformed or incomplete output after exit.

            try:
                process = await run_cli_process([*args, "-p", text], cwd=cwd, env=environment,
                                                timeout=self.timeout, timeout_kind="idle", observe_stdout=observe)
            except FileNotFoundError:
                return CodingExecutionResult(session_id, "", 1, "agy executable unavailable", "configuration")
            result = _result(process, session_id, schema=output_schema is not None, timeout=self.timeout)
            return redact_execution_result(result, secrets)
