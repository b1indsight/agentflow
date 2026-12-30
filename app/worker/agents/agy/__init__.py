"""Execute one Antigravity CLI print-mode turn in the caller's workspace."""

import asyncio
import json
from pathlib import Path

from pydantic import JsonValue

from app.contracts.catalog import MODEL_EFFORTS, CatalogModel
from app.contracts.conversation import HistoryPage, HistoryQuery
from app.contracts.protocol.execution import AgentUsage
from app.contracts.turn_content import add_backend_instructions
from app.domain.json import strict_json
from app.domain.models import CodingExecutionContext, CodingExecutionResult, SessionUnavailable
from app.worker.agents.agy.history import (
    agy_working_directory,
    parse_agy_session_id,
    read_agy_history,
)
from app.worker.agents.agy.usage import read_usage
from app.worker.agents.base import (
    CliCodingAgent,
    CliRunContext,
    ExecutionAccess,
    write_images,
)
from app.worker.agents.cli_process import ProcessResult, run_cli_process
from app.worker.agents.model_catalog import CatalogUnavailable, read_catalog_output
from app.worker.transfer import WorkerFileService, resolve_session_file


def _restricted_agy_settings(access: ExecutionAccess) -> dict[str, JsonValue]:
    deny: list[JsonValue] = ["write_file(*)", "command(*)", "read_url(*)", "execute_url(*)", "mcp(*)"]
    if access == "no_tools":
        deny.insert(0, "read_file(*)")
    return {
        "agentMode": "", "toolPermission": "request-review",
        "allowNonWorkspaceAccess": False, "enableTerminalSandbox": True,
        "permissions": {"allow": [], "ask": [], "deny": deny},
    }


def _result(process: ProcessResult, expected: str | None, *, schema: bool, timeout: float) -> CodingExecutionResult:
    """Accept one complete init/result pair from the requested native conversation."""
    lines = (strict_json(line) for line in process.stdout.split(b"\n") if line.strip())
    native = None
    session = expected
    first = None
    try:
        first = next(lines, None)
        if isinstance(first, dict) and first.get("event") == "init":
            raw_id = first.get("conversation_id")
            candidate = parse_agy_session_id(f"agy-{raw_id}") if isinstance(raw_id, str) else None
            if candidate is not None and (expected is None or expected == f"agy-{candidate}"):
                native, session = candidate, f"agy-{candidate}"
    except (ValueError, RecursionError):
        pass  # A truncated init cannot establish a new session on failure.
    if process.timed_out:
        return CliCodingAgent.idle_timeout("Agy", session, timeout)
    if process.overflow:
        return CliCodingAgent.output_limit("Agy", session)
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
    include_mcp_token = False

    async def read_usage(self, session_id: str) -> AgentUsage | None:
        return await read_usage(session_id)

    def read_history(self, query: HistoryQuery) -> HistoryPage:
        return read_agy_history(query)

    async def register_file(
        self, source: Path | str, files: WorkerFileService, *, session_id: str | None = None,
    ) -> str:
        if session_id and isinstance(source, Path):
            root = await asyncio.to_thread(agy_working_directory, session_id)
            source = await asyncio.to_thread(resolve_session_file, root, source)
        return await super().register_file(source, files, session_id=session_id)

    async def discover_models(self) -> list[CatalogModel]:
        """Group the tiered slugs from `agy models` into base models for --model and --effort."""
        models: dict[str, CatalogModel] = {}
        try:
            output = await read_catalog_output(["agy", "models"], self._environment())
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

    def _validate_session_id(self, session_id: str) -> CodingExecutionResult | None:
        if parse_agy_session_id(session_id) is None:
            return CodingExecutionResult(session_id, "", 1, "Expected an agy session ID", "configuration")
        return None

    async def _run_cli(
        self, prompt: str, cwd: Path, *, session_id: str | None,
        output_schema: Path | None, context: CodingExecutionContext | None,
        model: str | None, effort: str | None, run: CliRunContext,
    ) -> CodingExecutionResult:
        args = ["agy", "--output-format", "stream-json", "--disable-slash-commands"]
        if run.access == "write":
            args.append("--dangerously-skip-permissions")
        if session_id is not None:
            native = parse_agy_session_id(session_id)
            assert native is not None
            args.extend(["--conversation", native])
        if output_schema is not None:
            args.extend(["--json-schema", str(output_schema.absolute())])
        if session_id is None and model is not None:
            args.extend(["--model", model])
        if session_id is None and effort is not None:
            args.extend(["--effort", effort])
        if run.access != "write":
            settings_path = run.run_dir / "settings.json"
            settings_path.write_text(
                json.dumps(_restricted_agy_settings(run.access), ensure_ascii=False), encoding="utf-8",
            )
            args.extend(["--sandbox", "--settings", str(settings_path)])
        # Supply the reserved server for every turn, including answer-only inference.
        # Keep its token out of argv, the checkout and the user's permanent configuration.
        flow: dict[str, JsonValue] = {"serverUrl": "http://127.0.0.1:0/mcp", "disabled": True}
        if run.mcp_token is not None and run.mcp_url is not None:
            flow = {"serverUrl": run.mcp_url, "headers": {"Authorization": f"Bearer {run.mcp_token}"}}
        config = run.run_dir / "tools" / ".agents"
        config.mkdir(parents=True)
        (config / "mcp_config.json").write_text(json.dumps({"mcpServers": {"flow": flow}}))
        args.extend(["--add-dir", str(config.parent)])
        text = prompt
        if context:
            if context.images:
                images = run.run_dir / "images"
                images.mkdir()
                paths = write_images(context.images, images)
                args.extend(["--add-dir", str(images)])
                extra = "\n\nRead the supplied task images:\n" + "\n".join(map(str, paths))
                text = add_backend_instructions(text, extra)
            for skill_dir in dict.fromkeys(context.skill_dirs):
                args.extend(["--add-dir", str(skill_dir)])
        process = await run_cli_process(
            [*args, "-p", text], cwd=cwd, env=run.environment, permissions=run.permissions,
            timeout=self.timeout, timeout_kind="idle",
        )
        return _result(process, session_id, schema=output_schema is not None, timeout=self.timeout)
