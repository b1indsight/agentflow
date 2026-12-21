"""Owner-only console HTTP; all blocking database units run outside the event loop."""

import base64
from collections.abc import Callable
from functools import partial
from typing import Annotated
from uuid import uuid4

from fastapi import APIRouter, Depends, Path, Query, Request
from fastapi.responses import Response, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from app.communication.requests import ReplyRejected, server_request_reply
from app.communication.session import SessionClosed
from app.contracts.catalog import MODEL_EFFORTS, CatalogGroup
from app.contracts.console import (
    ActivityPage,
    AppendAgentTaskRequest,
    ArchiveBatch,
    ArchivePreview,
    ArchivePreviewRequest,
    ArchiveRequest,
    ArchiveResult,
    ArchiveSkip,
    ArchiveTarget,
    ConsoleFailure,
    ContentPage,
    CreateFlowRequest,
    ExternalDependency,
    FlowDetail,
    FlowPage,
    FlowTarget,
    FlowTargetPage,
    InferenceNoticePage,
    JobPage,
    Phase,
    RepositoryPage,
    ResumeRequest,
    RetryRequest,
    UpdateSettingsRequest,
    UpdateSkillRepositoryRequest,
    UpdateWorkerAgentRequest,
    WorkerAgentSetting,
    WorkerAgentSettings,
)
from app.contracts.input_images import decode_image
from app.contracts.protocol.common import call_header
from app.contracts.protocol.workspace import WorkspaceDiffQuery, WorkspaceDiffResult
from app.contracts.turn import TurnContext
from app.controler.runtime import ServerRuntime
from app.controler.workers.catalog import read_catalog
from app.controler.workflow.archive_tree import ArchiveScope
from app.controler.workflow.creation import FlowService
from app.controler.workflow.service import AgentTaskRejected, RetryRejected
from app.domain.models import (
    CodingBackend,
    CodingModelSettings,
    DeliveryState,
    Flow,
    FlowState,
    WorkspaceBinding,
    WorkspacePatch,
)
from app.github import GitHubError, GitHubErrorKind, Issue, Repository
from app.github import repositories as repo_api
from app.persistence.activity import ActivityStore, AgentInputStore, InferenceNoticeStore
from app.persistence.flows import FlowStore
from app.persistence.workers import SettingsConflict, SettingsStore, TextSetting, WorkerStore

router = APIRouter(prefix="/api")
FlowId = Annotated[int, Path(gt=0)]
Cursor = Annotated[str | None, Query(min_length=1, max_length=4096)]


def _runtime(request: Request) -> ServerRuntime:
    return request.app.state.runtime


Runtime = Annotated[ServerRuntime, Depends(_runtime)]


class _TargetCursor(BaseModel):
    """Resume one bounded inventory page, anchored by installation identity."""

    model_config = ConfigDict(extra="forbid", strict=True)
    installation_page: int = Field(default=1, gt=0)
    installation_id: int | None = Field(default=None, gt=0)
    repository_page: int = Field(default=1, gt=0)

    def encode(self) -> str:
        return base64.urlsafe_b64encode(self.model_dump_json().encode()).decode()


def _github_failure(error: GitHubError) -> ConsoleFailure:
    statuses = {
        GitHubErrorKind.AUTHENTICATION: 403, GitHubErrorKind.PERMISSION: 403,
        GitHubErrorKind.NOT_FOUND: 404, GitHubErrorKind.VALIDATION: 422,
        GitHubErrorKind.CONFLICT: 409, GitHubErrorKind.RATE_LIMITED: 429,
    }
    return ConsoleFailure(f"github_{error.kind.value}", statuses.get(error.kind, 503))


@router.get("/flow-targets", response_model=FlowTargetPage)
async def flow_targets(runtime: Runtime, cursor: Cursor = None) -> FlowTargetPage:
    """Read at most one installation page and one repository page; no GitHub writes."""
    try:
        position = _TargetCursor.model_validate_json(
            base64.b64decode(cursor, altchars=b"-_", validate=True)
        ) if cursor else _TargetCursor()
    except ValueError as error:
        raise ConsoleFailure("cursor_invalid") from error
    following: _TargetCursor | None = None
    items: list[FlowTarget] = []
    try:
        installations = await runtime.github.fetch_installations(page=position.installation_page)
        identities = [item.installation_id for item in installations.items]
        if position.installation_id is not None and position.installation_id not in identities:
            raise ConsoleFailure("cursor_invalid")
        if installations.items:
            index = identities.index(position.installation_id) if position.installation_id else 0
            installation = installations.items[index]
            repositories = await repo_api.fetch_repositories(installation, page=position.repository_page)
            items = [FlowTarget(repo=repo.full_name, installation_id=installation.installation_id)
                     for repo in repositories.items]
            if repositories.next_cursor is not None:
                following = _TargetCursor(
                    installation_page=position.installation_page,
                    installation_id=installation.installation_id,
                    repository_page=int(repositories.next_cursor),
                )
            elif index + 1 < len(identities):
                following = _TargetCursor(installation_page=position.installation_page,
                                          installation_id=identities[index + 1])
        if following is None and installations.next_cursor is not None:
            following = _TargetCursor(installation_page=int(installations.next_cursor))
    except GitHubError as error:
        raise _github_failure(error) from error
    return FlowTargetPage(items=items, next_cursor=following.encode() if following else None,
                          has_more=following is not None)


@router.get("/flows", response_model=FlowPage)
async def flows(
    runtime: Runtime,
    q: str = Query(default="", max_length=2000),
    phase: Phase | None = None,
    cursor: Cursor = None,
    limit: int = Query(default=50, ge=1, le=100),
) -> FlowPage:
    return await runtime.console.db(
        partial(runtime.console_store.flows, q=q, phase=phase, cursor=cursor, limit=limit)
    )


@router.get("/repos", response_model=RepositoryPage)
async def repos(
    runtime: Runtime, cursor: Cursor = None, limit: int = Query(default=100, ge=1, le=100)
) -> RepositoryPage:
    return await runtime.console.db(partial(runtime.console_store.repos, cursor=cursor, limit=limit))


@router.get("/flow-events", response_class=StreamingResponse)
async def events(request: Request, runtime: Runtime) -> StreamingResponse:
    frames = runtime.flow_events.frames(request.state.owner_expires_at, request.headers.get("last-event-id"))
    return StreamingResponse(frames, media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})


@router.get("/flows/{flow_id}", response_model=FlowDetail)
async def detail(runtime: Runtime, flow_id: FlowId, sync: bool = True) -> FlowDetail:
    store = runtime.console_store
    if sync:
        await runtime.console.db(partial(store.request_sync, flow_id))
    return await runtime.console.db(partial(store.detail, flow_id))


@router.get("/flows/{flow_id}/workspace-diff")
async def workspace_patch(runtime: Runtime, flow_id: FlowId, previous: bool = False) -> WorkspacePatch:
    """Read the live allocation at click time. Only the controller supplies the ownership fence."""

    def destination() -> tuple[str, WorkspaceBinding]:
        with runtime.database.read_snapshot() as tx:
            flows = FlowStore(tx)
            flow = flows.get_flow(flow_id)
            execution = flows.get_flow_execution(flow_id)
            if flow is None or flow.history_only or execution is None or execution.released_at is not None:
                raise ConsoleFailure("workspace_unavailable", 410)
            return execution.worker_id, WorkspaceBinding(
                repository=flow.repo, flow_id=flow_id, workspace=execution.workspace, generation=execution.generation,
            )

    worker_id, binding = await runtime.console.db(destination)
    peer = runtime.gateway.get(worker_id)
    if peer is None or peer.session.epoch is None:
        raise ConsoleFailure("worker_unavailable", 503)
    call = WorkspaceDiffQuery(**call_header(), method="worker.workspace_diff", binding=binding, previous=previous)
    try:
        reply, _ = await server_request_reply(peer, call, WorkspaceDiffResult, timeout=10)
    except (SessionClosed, ReplyRejected, TimeoutError):
        raise ConsoleFailure("worker_unavailable", 503) from None
    if reply.error is not None:
        raise ConsoleFailure(reply.error, 503 if reply.error == "query_busy" else 409)
    assert reply.counts is not None and reply.patch is not None
    return WorkspacePatch(counts=reply.counts, patch=reply.patch.decode("utf-8", errors="replace"))


def _require_same_origin_json(request: Request) -> None:
    """Protect console writes, including behind TLS and Host-rewriting proxies."""
    origin = request.headers.get("origin")
    fetch_site = request.headers.get("sec-fetch-site")
    # Browser-controlled Fetch Metadata survives proxy TLS termination and Host rewriting.
    # Fall back to Origin comparison when there is no explicit same-origin signal.
    if fetch_site not in (None, "same-origin", "none") or (
        fetch_site != "same-origin"
        and origin is not None
        and origin != str(request.base_url).rstrip("/")
    ):
        raise ConsoleFailure("cross_origin_request", 403)
    if (
        request.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        != "application/json"
    ):
        raise ConsoleFailure("json_required", 415)


@router.get("/settings", include_in_schema=False)
async def settings(runtime: Runtime) -> CodingModelSettings:
    return await runtime.console.db(SettingsStore(runtime.database).get)


@router.get("/settings/model-catalog")
async def model_catalog(runtime: Runtime) -> dict[CodingBackend, CatalogGroup]:
    return await read_catalog(runtime.gateway, runtime.worker_sessions, shared_settings=True)


async def skill_repository(runtime: Runtime) -> str | None:
    return await runtime.console.db(partial(SettingsStore(runtime.database).get_value, TextSetting.SKILL_REPOSITORY))


async def update_skill_repository(runtime: Runtime, body: UpdateSkillRepositoryRequest) -> str | None:
    repo = None
    if body.target is not None:
        installation = runtime.github.installation(body.target.installation_id)
        try:
            await Repository(installation, body.target.repo).verify_installation()
            repository = await repo_api.fetch_repository(installation, body.target.repo)
        except GitHubError as error:
            raise _github_failure(error) from error
        if repository.archived:
            raise ConsoleFailure("repository_archived", 422)
        repo = repository.full_name
    try:
        await runtime.console.db(partial(
            SettingsStore(runtime.database).set_value, TextSetting.SKILL_REPOSITORY, repo, expected=body.expected_repository,
        ))
    except SettingsConflict as error:
        raise ConsoleFailure("settings_conflict") from error
    runtime.request_skill_sync()
    return repo


@router.put("/settings", include_in_schema=False, dependencies=[Depends(_require_same_origin_json)])
async def update_settings(runtime: Runtime, body: UpdateSettingsRequest) -> CodingModelSettings:
    store = SettingsStore(runtime.database)
    legacy = [
        (agent, model_attr, effort_attr, (getattr(entry, model_attr), effort))
        for agent, entry in body.models.items()
        for model_attr, effort_attr in (("model", "effort"), ("utility_model", "utility_effort"))
        if (effort := getattr(entry, effort_attr)) is not None and effort not in MODEL_EFFORTS
    ]
    try:
        if legacy:
            # A full-form save can echo an old effort when editing another backend or utility choice.
            saved = await runtime.console.db(store.get)
            if saved.revision != body.expected_revision:
                raise SettingsConflict
            if any(
                (prev := saved.models.get(agent)) is None
                or (getattr(prev, model_attr), getattr(prev, effort_attr)) != pair
                for agent, model_attr, effort_attr, pair in legacy
            ):
                raise ConsoleFailure("unsupported_model_effort", 422)
        return await runtime.console.db(partial(
            store.update, body.models, expected_revision=body.expected_revision,
        ))
    except SettingsConflict as error:
        raise ConsoleFailure("settings_conflict") from error


async def worker_agents(runtime: Runtime) -> WorkerAgentSettings:
    workers = await runtime.console.db(WorkerStore(runtime.database).list_workers)
    return WorkerAgentSettings(workers=[
        WorkerAgentSetting(name=w.name, worker_id=w.worker_id, coding_agent=w.coding_agent,
                           allowed_coding_agents=w.allowed_coding_agents or [w.coding_agent],
                           default_coding_agent=w.default_coding_agent)
        for w in workers if w.execute and w.coding_agent is not None
    ])


async def update_worker_agent(runtime: Runtime, body: UpdateWorkerAgentRequest) -> WorkerAgentSettings:
    try:
        await runtime.console.db(partial(WorkerStore(runtime.database).set_default_coding_agent,
                                        body.worker_id, body.default_coding_agent,
                                        expected=body.expected_default_coding_agent))
    except SettingsConflict as error:
        raise ConsoleFailure("settings_conflict") from error
    except ValueError as error:
        raise ConsoleFailure("unsupported_worker_agent", 422) from error
    return await worker_agents(runtime)


# Register concrete paths so FastAPI validates and documents each setting's own payload.
setting_values = APIRouter(prefix="/settings/values", tags=["settings"])
for key, read, write in (
    ("coding-models", settings, update_settings),
    ("worker-agents", worker_agents, update_worker_agent),
    ("skill-repository", skill_repository, update_skill_repository),
):
    setting_values.add_api_route(f"/{key}", read, methods=["GET"])
    setting_values.add_api_route(f"/{key}", write, methods=["PUT"], dependencies=[Depends(_require_same_origin_json)])
router.include_router(setting_values)


def _require_flow(runtime: ServerRuntime, flow_id: int) -> Flow:
    flow = FlowStore(runtime.database).get_flow(flow_id)
    if flow is None:
        raise ConsoleFailure("flow_not_found", 404)
    return flow


async def _run_flow_command(runtime: ServerRuntime, flow_id: int, action: Callable[[Flow], None]) -> FlowDetail:
    def command() -> FlowDetail:
        flow = _require_flow(runtime, flow_id)
        action(flow)
        return runtime.console_store.detail(flow_id)

    return await runtime.console.db(command)


@router.post("/flows", response_model=FlowDetail, status_code=201)
async def create_flow(request: Request, runtime: Runtime, body: CreateFlowRequest) -> FlowDetail:
    """Validate current GitHub access before atomically persisting input and INITIAL."""
    _require_same_origin_json(request)
    try:
        # Keep these read-only checks aligned with the admin CLI's flow create command.
        repository = await repo_api.fetch_repository(runtime.github.installation(body.installation_id), body.repo)
        if repository.archived:
            raise ConsoleFailure("repository_archived")
        if body.issue_number is not None:
            await Issue(repository, body.issue_number).refetch()
    except GitHubError as error:
        raise _github_failure(error) from error

    def command() -> FlowDetail:
        flow = FlowService(runtime.database).create_flow(
            repository.full_name, body.issue_number, body.installation_id,
            base_branch=body.base_branch,
            turn=TurnContext(source=f"user:{request.state.owner_sub}", request_id=str(uuid4()), notify=body.notify),
            task_content=body.task_content, images=body.images, coding_agent=body.coding_agent,
        )
        if flow is None:
            raise ConsoleFailure("flow_conflict")
        return runtime.console_store.detail(flow.id)

    return await runtime.console.db(command)


@router.post("/flows/{flow_id}/archive")
async def archive(request: Request, runtime: Runtime, flow_id: FlowId, body: ArchiveRequest) -> FlowDetail | ArchiveBatch:
    """Keep the single-Flow response for callers that did not confirm a descendant scope."""
    _require_same_origin_json(request)

    def command() -> FlowDetail | ArchiveBatch:
        flow = _require_flow(runtime, flow_id)
        try:
            batch = runtime.service.finish(
                flow, reason=body.reason, summary=body.summary, expected_attempt_id=body.expected_attempt_id,
                descendant_scope=body.scope,
            )
        except ValueError as error:
            raise ConsoleFailure("archive_scope_changed" if body.include_descendants else "archive_rejected") from error
        if batch is None:
            return runtime.console_store.detail(flow_id)
        return ArchiveBatch(results=[
            ArchiveResult(flow_id=f.id, attempt_id=f.required_attempt_id, lifecycle=f.state,
                          archive_reason=f.archive_reason) for f in batch
        ])

    return await runtime.console.db(command)


def _archive_preview(scope: ArchiveScope, titles: dict[int, str]) -> ArchivePreview:
    targets = []
    for key, flow in scope.targets.items():
        delivery = scope.deliveries.get(key)
        item = ArchiveTarget(
            flow_id=key, attempt_id=flow.required_attempt_id, state=flow.state,
            title=titles.get(key, f"Flow #{key}"), pr_number=delivery.pr_number if delivery else None,
            reasons=[], sources=scope.waiters.get(key, []),
        )
        if key in scope.selected:
            item.reasons.append("root" if key == scope.root.id else "descendant")
        if key in scope.waiters:
            item.reasons.append("dependency")
        if delivery and delivery.state is DeliveryState.MERGED:
            item.reasons.append("merged")
        targets.append(item)
    skipped = [
        ArchiveSkip(flow_id=key, attempt_id=f.required_attempt_id,
                    reason="archived" if f.state is FlowState.ARCHIVED else "finalizing")
        for key, f in scope.skipped.items()
    ]
    outside = scope.waiters.keys() - scope.selected
    warnings = [
        ExternalDependency(upstream_id=a, downstream_id=b,
                           effect="cancelled" if a in outside or b in outside else "unchanged")
        for a, b in scope.external
    ]
    return ArchivePreview(scope=scope.fingerprint(), targets=targets, skipped=skipped, external_dependencies=warnings)


@router.post("/flows/{flow_id}/archive/preview")
async def preview_archive(request: Request, runtime: Runtime, flow_id: FlowId,
                          body: ArchivePreviewRequest) -> ArchivePreview:
    _require_same_origin_json(request)

    def preview() -> ArchivePreview:
        try:
            scope = runtime.service.preview_archive_tree(flow_id, body.expected_attempt_id)
        except ValueError as error:
            raise ConsoleFailure("archive_scope_unavailable") from error
        return _archive_preview(scope, runtime.console_store.titles(list(scope.targets)))

    return await runtime.console.db(preview)


@router.post("/flows/{flow_id}/resume", response_model=FlowDetail)
async def resume(request: Request, runtime: Runtime, flow_id: FlowId, body: ResumeRequest) -> FlowDetail:
    """Explicit restoration is separate from retry and historical correction."""
    _require_same_origin_json(request)

    def action(flow: Flow) -> None:
        try:
            runtime.service.resume(
                flow, expected_attempt_id=body.expected_attempt_id, coding_agent=body.coding_agent,
            )
        except ValueError as error:
            raise ConsoleFailure("resume_rejected") from error

    return await _run_flow_command(runtime, flow_id, action)


@router.post("/flows/{flow_id}/retry", response_model=FlowDetail)
async def retry(request: Request, runtime: Runtime, flow_id: FlowId, body: RetryRequest) -> FlowDetail:
    """Request canonical retry, reporting refusal or no change without claiming execution."""
    _require_same_origin_json(request)

    def action(flow: Flow) -> None:
        try:
            accepted = runtime.service.retry(flow)
        except RetryRejected as error:
            raise ConsoleFailure(error.code, 404 if error.code == "flow_not_found" else 409) from error
        if not accepted:
            raise ConsoleFailure("retry_no_change")

    return await _run_flow_command(runtime, flow_id, action)


@router.post("/flows/{flow_id}/agent-tasks", response_model=FlowDetail)
async def append_agent_task(
    request: Request, runtime: Runtime, flow_id: FlowId, body: AppendAgentTaskRequest,
) -> FlowDetail:
    """Append one Agent task without creating a new Flow, branch, or PR."""
    _require_same_origin_json(request)

    def command() -> FlowDetail:
        try:
            turn = TurnContext(source=f"user:{request.state.owner_sub}", request_id=str(body.request_id),
                               notify=body.notify)
            runtime.service.append_agent_task(flow_id, body.instruction, turn.request_id, body.images, turn=turn)
        except AgentTaskRejected as error:
            code = str(error)
            raise ConsoleFailure(code, 404 if code == "flow_not_found" else 409) from error
        return runtime.console_store.detail(flow_id)

    return await runtime.console.db(command)


@router.get("/flows/{flow_id}/jobs", response_model=JobPage)
async def jobs(
    runtime: Runtime, flow_id: FlowId, cursor: Cursor = None, limit: int = Query(default=50, ge=1, le=100),
) -> JobPage:
    return await runtime.console.db(partial(runtime.console_store.jobs, flow_id, cursor=cursor, limit=limit))


@router.get("/flows/{flow_id}/inference-notices", response_model=InferenceNoticePage)
async def inference_notices(
    runtime: Runtime,
    flow_id: FlowId,
    cursor: Cursor = None,
    snapshot: int | None = Query(default=None, ge=0),
    limit: int = Query(default=20, ge=1, le=100),
) -> InferenceNoticePage:
    return await runtime.console.db(partial(
        InferenceNoticeStore(runtime.database).page, flow_id, cursor=cursor, snapshot=snapshot, limit=limit,
    ))


@router.get("/flows/{flow_id}/input-images/{digest}")
async def input_image(
    runtime: Runtime, flow_id: FlowId, digest: Annotated[str, Path(pattern="^[a-f0-9]{64}$")],
) -> Response:
    """Serve the original upload without putting image bytes in conversation pages."""
    def read() -> tuple[str, bytes]:
        images = AgentInputStore(runtime.database).images_for(flow_id, f"image:{digest}")
        if not images:
            raise ConsoleFailure("image_not_found", 404)
        return decode_image(images[0])

    kind, data = await runtime.console.db(read)
    return Response(data, media_type=f"image/{kind}", headers={"Content-Security-Policy": "sandbox; default-src 'none'"})


@router.get("/flows/{flow_id}/activity", response_model=ActivityPage)
async def activity(
    request: Request,
    runtime: Runtime,
    flow_id: FlowId,
    backward: bool = False,
    cursor: Cursor = None,
    snapshot: int | None = Query(default=None, ge=0),
    since: int | None = Query(default=None, ge=0),
    refresh: bool = False,
    parent: str | None = Query(default=None, min_length=1, max_length=512),
    limit: int = Query(default=20, ge=1, le=50),
) -> ActivityPage:
    if refresh:
        await runtime.console.db(partial(runtime.console_store.request_sync, flow_id, active_only=False))
    page = await runtime.console.db(partial(
        ActivityStore(runtime.database).page, flow_id,
        backward=backward, cursor=cursor, snapshot=snapshot, since=since, parent=parent, limit=limit,
    ))
    for item in page.items:
        if item.source == "workflow_result" and item.metadata.get("recipient") == f"user:{request.state.owner_sub}":
            item.title = "给你的结果"
    return page


@router.get("/flows/{flow_id}/activity/versions", response_model=ActivityPage)
async def versions(
    runtime: Runtime,
    flow_id: FlowId,
    key: str = Query(min_length=1, max_length=512),
    cursor: Cursor = None,
    snapshot: int | None = Query(default=None, ge=0),
    limit: int = Query(default=20, ge=1, le=50),
) -> ActivityPage:
    return await runtime.console.db(partial(
        ActivityStore(runtime.database).versions, flow_id, key, cursor=cursor, snapshot=snapshot, limit=limit,
    ))


@router.get("/flows/{flow_id}/activity/content", response_model=ContentPage)
async def content(
    runtime: Runtime,
    flow_id: FlowId,
    key: str = Query(min_length=1, max_length=512),
    version: int = Query(gt=0),
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=16384, ge=1, le=16384),
    compare: bool = False,
) -> ContentPage:
    """Page archived body text, or return a complete patch with compare=true (offset must be zero)."""
    return await runtime.console.db(partial(
        ActivityStore(runtime.database).content, flow_id, key, version, offset, limit, compare=compare,
    ))
