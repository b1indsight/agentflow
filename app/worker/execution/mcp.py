"""Assignment-scoped MCP endpoint hosted in the worker process."""

from __future__ import annotations

import asyncio
import hmac
import json
import secrets
import socket
from collections.abc import Generator
from contextlib import contextmanager
from typing import Protocol, Self
from uuid import uuid4

import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from pydantic import SecretStr

from app.contracts.protocol.tools import (
    CreateFlow,
    FlowCommand,
    FlowCommandOutcome,
    FlowInfo,
    FlowSearchPage,
    FlowSearchQuery,
    ForkFlow,
    GetFlowInfo,
    MergeOutcome,
    MergePR,
    SendCodingCommand,
)
from app.domain.delivery_models import DeliveryReceipt
from app.worker.workspace.vcs import VcsExecutionContext, VcsOutcome, verify_pushed_outcome

_COMMANDS: dict[str, tuple[type[FlowCommand], str]] = {
    "create_flow": (CreateFlow, "Create a Flow with an optional base branch and coding model. Returns flow_id."),
    "fork_flow": (
        ForkFlow,
        (
            "Summarize requirements and start an independent Flow on the original base branch. "
            "Use the recorded starting commit when available. "
            "Only the source Flow's current Attempt is available. Defaults to its latest message. "
            "Use through for an inclusive literal excerpt. If ambiguous, ask the user "
            "to choose, then replace through with through_item_id. A unique selection waits for creation and returns flow_id."
        ),
    ),
    "send_coding_command": (
        SendCodingCommand,
        "Queue a coding instruction by Flow ID, including across repositories and installations. Returns flow_id.",
    ),
}


class FlowToolCaller(Protocol):
    async def get_flow_info(self, query: GetFlowInfo) -> FlowInfo: ...

    async def merge(self, query: MergePR) -> MergeOutcome: ...

    async def flow_command(self, command: FlowCommand) -> FlowCommandOutcome: ...

    async def search_flows(self, query: FlowSearchQuery) -> FlowSearchPage: ...

    async def call_tool(
        self, name: str, arguments: dict[str, object], *,
        call_id: str | None = None, vcs_outcome: VcsOutcome,
    ) -> DeliveryReceipt: ...


class _EmbeddedServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self) -> Generator[None, None, None]:
        # Leave process signals to the worker's host so it can join execution cleanup.
        yield


class WorkerMCP:
    """Serve assignment-scoped tools through one execution and revoke access on exit."""

    def __init__(
        self, caller: FlowToolCaller, vcs_context: VcsExecutionContext, *,
        allow_open_pr: bool = True, allow_commands: bool = True,
    ) -> None:
        self.available_tools = {"request_user_input"}
        if allow_open_pr:
            self.available_tools.update(("open_pr", "search_flows"))
        if allow_commands:
            self.available_tools.update(_COMMANDS)
            self.available_tools.update(("get_flow_info", "merge_pr"))
        self.caller = caller
        self.vcs_context = vcs_context
        self.token = SecretStr(secrets.token_urlsafe(32))
        self.url = ""
        self.last_call_id: str | None = None
        self.last_result: DeliveryReceipt | None = None
        self.last_vcs_outcome: VcsOutcome | None = None
        self.input_request: str | None = None
        self._delivery_lock = asyncio.Lock()
        app = FastAPI(openapi_url=None, docs_url=None, redoc_url=None)
        app.add_api_route("/mcp", self._handle, methods=["POST", "GET", "DELETE"])
        self._server = _EmbeddedServer(uvicorn.Config(
            app, log_config=None, access_log=False, lifespan="off", ws="none",
            timeout_graceful_shutdown=0,
        ))
        self._task: asyncio.Task[None] | None = None
        self._socket: socket.socket | None = None

    async def __aenter__(self) -> Self:
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            self._socket.bind(("127.0.0.1", 0))
            self.url = f"http://127.0.0.1:{self._socket.getsockname()[1]}/mcp"
            self._task = asyncio.create_task(self._server.serve(sockets=[self._socket]))
            async with asyncio.timeout(5):
                while not self._server.started:
                    if self._task.done():
                        await self._task
                        raise RuntimeError("worker MCP server did not start")
                    await asyncio.sleep(0.01)
        except BaseException:
            await self.__aexit__()
            raise
        return self

    async def __aexit__(self, *exc: object) -> None:
        self._server.should_exit = True
        if self._task is not None:
            await self._task
        if self._socket is not None:
            self._socket.close()

    async def _handle(self, request: Request) -> Response:
        origin = self.url.removesuffix("/mcp")
        if (request.headers.get("host") != origin.removeprefix("http://")
                or request.headers.get("origin") not in (None, origin)):
            return Response(status_code=403)
        if not hmac.compare_digest(request.headers.get("authorization", ""),
                                   f"Bearer {self.token.get_secret_value()}"):
            return Response(status_code=401)
        if request.method != "POST":
            return Response(status_code=405, headers={"Allow": "POST"})
        if request.headers.get("mcp-protocol-version", "2025-03-26") not in {
            "2025-03-26", "2025-06-18", "2025-11-25",
        }:
            return Response(status_code=400)
        request_id: str | int | None = None
        try:
            data = await request.json()
            if not isinstance(data, dict) or data.get("jsonrpc") != "2.0":
                raise ValueError("expected a JSON-RPC 2.0 message")
            request_id = data.get("id")
            if request_id is None:
                return Response(status_code=202)
            if type(request_id) not in (str, int):
                request_id = None
                raise ValueError("invalid request ID")
            result = await self._dispatch(data)
            return JSONResponse({"jsonrpc": "2.0", "id": request_id, "result": result})
        except (ValueError, TypeError) as exc:
            return JSONResponse({"jsonrpc": "2.0", "id": request_id,
                                 "error": {"code": -32602, "message": str(exc)}})

    def _require_unfinished(self) -> None:
        if self.last_result or self.input_request:
            raise ValueError("a completion tool already succeeded")

    async def _dispatch(self, request: dict) -> dict:
        method = request.get("method")
        if method == "initialize":
            return {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {"listChanged": False}},
                "serverInfo": {"name": "agentflow", "version": "0.0.1"},
                "instructions": "Call open_pr only after committing and pushing the Flow branch.",
            }
        if method == "ping":
            return {}
        if method == "tools/list":
            tools = [{
                "name": "open_pr",
                "description": "Verify the pushed Flow branch and open or reuse its pull request.",
                "inputSchema": {
                    "type": "object",
                    "properties": {"title": {"type": "string"}, "body": {"type": "string"}},
                    "required": ["title", "body"], "additionalProperties": False,
                },
            }, {
                "name": "request_user_input",
                "description": "Yield the current coding job without opening a PR. Describe the pending action or delegated work; no reply is required.",
                "inputSchema": {"type": "object", "properties": {"message": {"type": "string", "minLength": 1, "maxLength": 4000}},
                                "required": ["message"], "additionalProperties": False},
            }, {
                "name": "search_flows",
                "description": (
                    "Search task summaries in this assignment's repository. Combine title or ID text "
                    "with repo:, is:active|archived, status:queued|running|review|blocked|archived, "
                    "issue:<number>, or pr:<number>. Empty q lists tasks. To continue, pass the "
                    "same q and the returned next_cursor as cursor."
                ),
                "annotations": {"readOnlyHint": True},
                "inputSchema": FlowSearchQuery.model_json_schema(),
            }, {
                "name": "get_flow_info",
                "description": "Get a same-repository Flow's branch, PR, commit IDs and whether you can merge it.",
                "annotations": {"readOnlyHint": True},
                "inputSchema": GetFlowInfo.model_json_schema(),
            }, {
                "name": "merge_pr",
                "description": (
                    "Merge a reviewed PR head into your own work branch. Check the returned state. "
                    "Local files are unchanged. Preserve local work when syncing. This does not complete the turn."
                ),
                "inputSchema": MergePR.model_json_schema(),
            }]
            tools.extend(
                {"name": name, "description": description, "inputSchema": schema.model_json_schema()}
                for name, (schema, description) in _COMMANDS.items()
            )
            available = [tool for tool in tools if tool["name"] in self.available_tools]
            return {"tools": sorted(available, key=lambda tool: str(tool["name"]))}
        params = request.get("params")
        if method != "tools/call" or not isinstance(params, dict):
            raise ValueError("unknown MCP method or tool")
        arguments = params.get("arguments")
        name = params.get("name")
        if not isinstance(name, str) or name not in self.available_tools:
            raise ValueError("unknown MCP method or tool")
        if name in ("search_flows", "get_flow_info", "merge_pr") or name in _COMMANDS:
            try:
                if name == "get_flow_info":
                    self._require_unfinished()
                    info = await self.caller.get_flow_info(GetFlowInfo.model_validate(arguments))
                    self._require_unfinished()
                    data = info.model_dump(mode="json")
                elif name == "merge_pr":
                    async with self._delivery_lock:
                        self._require_unfinished()
                        merged = await self.caller.merge(MergePR.model_validate(arguments))
                        data = merged.model_dump(mode="json")
                elif name == "search_flows":
                    page = await self.caller.search_flows(FlowSearchQuery.model_validate(arguments))
                    data = page.model_dump(mode="json")
                else:
                    schema, _ = _COMMANDS[name]
                    command_result = await self.caller.flow_command(schema.model_validate(arguments))
                    if isinstance(command_result, int):
                        data = {"flow_id": command_result}
                    else:
                        data = {"state": "ambiguous", "candidates": [
                            {"item_id": item.id, "role": item.role, "timestamp": item.timestamp,
                             "excerpt": item.content.text} for item in command_result
                        ]}
            except (RuntimeError, OSError) as exc:
                return {"isError": True, "content": [{"type": "text", "text": str(exc)}]}
            return {"content": [{"type": "text", "text": json.dumps(data, ensure_ascii=False)}],
                    "structuredContent": data}
        pause = name == "request_user_input"
        if (not isinstance(arguments, dict) or set(arguments) != ({"message"} if pause else {"title", "body"})
                or any(not isinstance(value, str) for value in arguments.values())):
            raise ValueError("invalid completion tool arguments")
        try:
            async with self._delivery_lock:
                if self.input_request is not None or (pause and self.last_result is not None):
                    raise ValueError("a completion tool already succeeded")
                if pause:
                    message = arguments["message"].strip()
                    if not 1 <= len(message) <= 4000:
                        raise ValueError("message must contain 1–4000 characters")
                    self.input_request = message
                    return {"content": [{"type": "text", "text": "Pause recorded. Return the final coding result."}]}
                outcome = await verify_pushed_outcome(self.vcs_context)
                if self.last_result is None:
                    call_id = uuid4().hex
                    result = await self.caller.call_tool("flow.open_pr", arguments, call_id=call_id, vcs_outcome=outcome)
                    self.last_call_id, self.last_result, self.last_vcs_outcome = call_id, result, outcome
                elif outcome != self.last_vcs_outcome:
                    raise ValueError("VCS outcome changed after flow.open_pr")
                else:
                    result = self.last_result
            payload = result.model_dump(mode="json")
            return {"content": [{"type": "text", "text": json.dumps(payload)}], "structuredContent": payload}
        except (RuntimeError, ValueError) as exc:
            return {"isError": True, "content": [{"type": "text", "text": str(exc)}]}
