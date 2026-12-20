"""FastAPI endpoints for GitHub webhooks and the internal worker connection."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import re
from collections.abc import Coroutine
from contextlib import asynccontextmanager
from pathlib import Path as FilePath
from typing import Any

import anyio
from fastapi import (
    Depends,
    FastAPI,
    Header,
    HTTPException,
    Path,
    Query,
    Request,
    Response,
    WebSocket,
)
from loguru import logger
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import FileResponse, JSONResponse, RedirectResponse
from starlette.websockets import WebSocketState

from app.contracts.console import ConsoleFailure
from app.contracts.conversation import ConversationFailure, ConversationPage
from app.contracts.files import FileFailure
from app.controler.config import ServerSettings
from app.controler.http.console import router as console_router
from app.controler.runtime import ServerRuntime
from app.controler.workers.transport import serve_worker
from app.controler.workflow.service import FlowReadOnly
from app.persistence.webhooks import DeliveryConflict


def verify_signature(secret: str, body: bytes, signature_header: str | None) -> bool:
    if not signature_header or not re.fullmatch(r"sha256=[0-9a-f]{64}", signature_header):
        return False
    expected = "sha256=" + hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header)


def _reject_json_constant(value: str) -> None:
    raise ValueError("non-finite JSON number")


async def _wait_for_disconnect(request: Request, cancel_scope: anyio.CancelScope) -> None:
    """Consume the GET request stream until the caller disconnects."""
    with cancel_scope:
        while (await request.receive())["type"] != "http.disconnect":
            pass


async def _require_owner(request: Request) -> None:
    runtime: ServerRuntime = request.app.state.runtime
    assertions = request.headers.getlist("cf-access-jwt-assertion")
    request.state.owner_expires_at = await runtime.access.authenticate(assertions[0] if len(assertions) == 1 else None)


def create_app(runtime: ServerRuntime | None = None) -> FastAPI:
    """Create the HTTP app; construct the default runtime when its lifespan starts."""

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        active_runtime = runtime if runtime is not None else ServerRuntime(ServerSettings())  # type: ignore[call-arg]
        application.state.runtime = active_runtime
        application.state.metrics = active_runtime.metrics
        active_runtime.startup()
        logger.info("AgentFlow control plane up on {}:{}", active_runtime.settings.host, active_runtime.settings.port)
        try:
            yield
        finally:
            await active_runtime.shutdown()

    application = FastAPI(title="AgentFlow", lifespan=lifespan)
    application.include_router(console_router, dependencies=[Depends(_require_owner)])

    @application.exception_handler(ConsoleFailure)
    async def console_failure(request: Request, error: ConsoleFailure) -> Response:
        return JSONResponse({"detail": error.code}, status_code=error.status,
                            headers={"Cache-Control": "no-store"})

    @application.exception_handler(FlowReadOnly)
    async def history_conflict(request: Request, error: Exception) -> Response:
        return JSONResponse({"detail": str(error)}, status_code=409, headers={"Cache-Control": "no-store"})

    @application.exception_handler(DatabaseError)
    @application.exception_handler(PoolTimeout)
    async def database_failure(request: Request | WebSocket, error: Exception) -> Response | None:
        if isinstance(request, WebSocket):
            logger.bind(event="worker_disconnected", reason_code="database_unavailable").opt(
                exception=error,
            ).error("")
            if request.application_state is not WebSocketState.DISCONNECTED:
                await request.close(code=1011)
            return None
        return JSONResponse({"detail": "database_unavailable"}, status_code=503,
                            headers={"Cache-Control": "no-store"})

    @application.middleware("http")
    async def observe_request(request: Request, call_next: RequestResponseEndpoint) -> Response:
        response = await call_next(request)
        if request.url.path.startswith(("/api/", "/console")):
            response.headers["Cache-Control"] = "no-store"
            response.headers["X-Content-Type-Options"] = "nosniff"
            response.headers["Referrer-Policy"] = "no-referrer"
        if request.url.path.startswith("/console"):
            response.headers["Content-Security-Policy"] = (
                "default-src 'self'; script-src 'self'; style-src 'self'; "
                "img-src 'self' blob: data: https: http:; "
                "connect-src 'self'; object-src 'none'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
            )
        if request.url.path == "/webhook":
            request.app.state.metrics.request(response.status_code)
            logger.bind(event="webhook_received", reason_code="ok" if response.status_code == 202 else "unspecified",
                        delivery_id=request.headers.get("x-github-delivery", "")).info("")
        return response

    @application.get("/console", dependencies=[Depends(_require_owner)], include_in_schema=False)
    async def console_redirect() -> Response:
        return RedirectResponse("/console/")

    @application.get("/console/{asset:path}", dependencies=[Depends(_require_owner)], include_in_schema=False)
    async def console_static(asset: str) -> Response:
        # Authenticate before filesystem access and conditional responses; no unprotected mount.
        directory = FilePath(__file__).resolve().parent.parent / "console_static"
        path = (directory / (asset or "index.html")).resolve()
        if not path.is_relative_to(directory.resolve()) or not path.is_file():
            raise HTTPException(503 if not asset else 404, "console_assets_unavailable" if not asset else "asset_not_found")
        return FileResponse(path)

    async def _run_until_disconnect[T](request: Request, coro: Coroutine[Any, Any, T]) -> tuple[bool, T | None]:
        # Starlette's receive middleware uses AnyIO scopes; level cancellation is
        # needed so cancelling the watcher cannot be swallowed by its nested scope.
        query: asyncio.Task[T] = asyncio.create_task(coro)
        disconnect_scope = anyio.CancelScope()
        disconnected = asyncio.create_task(_wait_for_disconnect(request, disconnect_scope))
        try:
            await asyncio.wait({query, disconnected}, return_when=asyncio.FIRST_COMPLETED)
            return (True, query.result()) if query.done() else (False, None)
        finally:
            query.cancel()
            disconnect_scope.cancel()
            await asyncio.gather(query, disconnected, return_exceptions=True)

    @application.get("/api/flows/{flow_id}/conversation", response_model=ConversationPage,
                     dependencies=[Depends(_require_owner)])
    async def conversation(
        request: Request,
        response: Response,
        flow_id: int = Path(gt=0),
        cursor: str | None = Query(default=None, min_length=1, max_length=2048),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> ConversationPage | Response:
        runtime: ServerRuntime = request.app.state.runtime
        headers = {"Cache-Control": "no-store"}
        try:
            done, page = await _run_until_disconnect(request, runtime.conversations.read(flow_id, cursor, limit))
            if not done:
                return Response(status_code=499, headers=headers)
            response.headers.update(headers)
            assert page is not None
            return page
        except ConversationFailure as exc:
            status = {"flow_not_found": 404, "worker_unavailable": 503, "query_timeout": 504,
                      "query_busy": 503, "cursor_invalid": 409}.get(exc.code, 502)
            raise HTTPException(status, exc.code, headers=headers) from exc
        except (DatabaseError, PoolTimeout) as exc:
            raise HTTPException(503, "database_unavailable", headers=headers) from exc

    @application.get("/api/files/{link_id}/markdown-links", dependencies=[Depends(_require_owner)])
    async def markdown_links(request: Request, link_id: str) -> Response:
        runtime: ServerRuntime = request.app.state.runtime
        try:
            done, links = await _run_until_disconnect(request, runtime.files.markdown_links(link_id))
            if not done:
                return Response(status_code=499)
            return Response(json.dumps(links), media_type="application/json", headers={"Cache-Control": "no-store"})
        except FileFailure as exc:
            raise HTTPException(404 if exc.code == "file_not_found" else 502, exc.code) from None
        except (DatabaseError, PoolTimeout) as exc:
            raise HTTPException(503, "database_unavailable") from exc

    @application.get("/api/files/{link_id}", dependencies=[Depends(_require_owner)])
    async def file_content(request: Request, link_id: str) -> Response:
        runtime: ServerRuntime = request.app.state.runtime
        try:
            done, content = await _run_until_disconnect(request, runtime.files.read(link_id))
            if not done:
                return Response(status_code=499)
            assert content is not None
            etag = f'"{hashlib.sha256(content).hexdigest()}"'
            validators = request.headers.get("if-none-match", "")
            if validators.strip() == "*" or any(
                tag.strip().removeprefix("W/") == etag for tag in validators.split(",")
            ):
                return Response(status_code=304, headers={"ETag": etag})
            return Response(content, media_type="application/octet-stream", headers={
                "ETag": etag,
                "Content-Disposition": "attachment",
                "Content-Security-Policy": "sandbox; default-src 'none'",
            })
        except FileFailure as exc:
            status = {"file_not_found": 404, "file_changed": 409, "file_too_large": 413,
                      "worker_unavailable": 503, "query_busy": 503,
                      "query_timeout": 504}.get(exc.code, 502)
            raise HTTPException(status, exc.code) from None

    @application.get("/metrics")
    async def metrics(request: Request) -> Response:
        runtime: ServerRuntime = request.app.state.runtime
        token = runtime.settings.metrics_token
        if token is None or not token.get_secret_value():
            return Response(status_code=404)
        expected = "Bearer " + token.get_secret_value()
        if not hmac.compare_digest(request.headers.get("authorization", "").encode(), expected.encode()):
            return Response(status_code=401)
        return Response(request.app.state.metrics.render(), media_type="text/plain; version=0.0.4; charset=utf-8")

    @application.get("/readyz")
    async def readyz(request: Request) -> Response:
        runtime: ServerRuntime = request.app.state.runtime
        ready = await runtime.ready()
        return Response(status_code=200 if ready else 503, content="ready" if ready else "not ready")

    @application.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @application.post("/webhook")
    async def webhook(
        request: Request,
        x_github_event: str = Header(default=""),
        x_github_delivery: str = Header(default=""),
        x_hub_signature_256: str | None = Header(default=None),
    ) -> Response:
        runtime: ServerRuntime = request.app.state.runtime
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > runtime.settings.webhook_max_body_bytes:
                return Response(status_code=413)
            body.extend(chunk)
        if not verify_signature(
            runtime.settings.github_webhook_secret, bytes(body), x_hub_signature_256
        ):
            return Response(status_code=401, content="bad signature")
        if (not re.fullmatch(r"[A-Za-z0-9_-]{1,200}", x_github_delivery)
                or not re.fullmatch(r"[a-z_]{1,100}", x_github_event)):
            return Response(status_code=400)
        try:
            payload = json.loads(body, parse_constant=_reject_json_constant)
        except (ValueError, UnicodeError, RecursionError):
            return Response(status_code=400)
        if not isinstance(payload, dict):
            return Response(status_code=400)
        try:
            await runtime.receive_webhook(
                x_github_event, x_github_delivery, payload, hashlib.sha256(body).hexdigest(),
            )
        except DeliveryConflict:
            return Response(status_code=409)
        except (DatabaseError, PoolTimeout):
            logger.warning("webhook receipt unavailable")
            return Response(status_code=503)
        return Response(status_code=202)

    @application.websocket("/internal/workers/connect")
    async def worker_connect(socket: WebSocket) -> None:
        runtime: ServerRuntime = socket.app.state.runtime
        await serve_worker(
            socket, authenticate=runtime.workers.authenticate_worker, serve=runtime.serve_worker_session,
        )

    return application


app = create_app()
