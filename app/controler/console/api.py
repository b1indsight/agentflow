"""Owner-only console HTTP; all blocking database units run outside the event loop."""

import asyncio
import base64
from functools import partial
from typing import Annotated

from fastapi import APIRouter, Depends, Path, Query, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from app.communication.requests import ReplyRejected, request_reply
from app.communication.session import SessionClosed
from app.contracts.catalog import MODEL_EFFORTS, CatalogGroup
from app.contracts.console import (
    ActivityPage,
    AppendAgentTaskRequest,
    ArchiveRequest,
    ConsoleFailure,
    ContentPage,
    CreateFlowRequest,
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
from app.contracts.protocol import (
    ServerMessage,
    WorkspaceDiffQuery,
    WorkspaceDiffResult,
    call_header,
    message_header,
)
from app.controler.runtime import ServerRuntime
from app.controler.workers.catalog import read_catalog
from app.controler.workflow.service import AgentTaskRejected, ControlService, RetryRejected
from app.domain.models import (
    MAX_WORKSPACE_DIFF_BYTES,
    CodingModelSettings,
    WorkspaceBinding,
    WorkspacePatch,
)
from app.github import GitHubError, GitHubErrorKind, Issue, Repository
from app.github import repositories as repo_api
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from app.persistence.flows import FlowStore
from app.persistence.inference_notices import InferenceNoticeStore
from app.persistence.settings import SettingsConflict, SettingsStore, TextSetting
from app.persistence.workers import WorkerStore

router = APIRouter(prefix="/api")
FlowId = Annotated[int, Path(gt=0)]
Cursor = Annotated[str | None, Query(min_length=1, max_length=4096)]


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
async def flow_targets(request: Request, cursor: Cursor = None) -> FlowTargetPage:
    """Read at most one installation page and one repository page; no GitHub writes."""
    runtime: ServerRuntime = request.app.state.runtime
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
    request: Request,
    q: str = Query(default="", max_length=2000),
    phase: Phase | None = None,
    cursor: Cursor = None,
    limit: int = Query(default=50, ge=1, le=100),
) -> FlowPage:
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(
        partial(ConsoleStore(runtime.database).flows, q=q, phase=phase, cursor=cursor, limit=limit)
    )


@router.get("/repos", response_model=RepositoryPage)
async def repos(
    request: Request, cursor: Cursor = None, limit: int = Query(default=100, ge=1, le=100)
) -> RepositoryPage:
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(
        partial(ConsoleStore(runtime.database).repos, cursor=cursor, limit=limit)
    )


@router.get("/flow-events", response_class=StreamingResponse)
async def events(request: Request) -> StreamingResponse:
    runtime: ServerRuntime = request.app.state.runtime
    frames = runtime.flow_events.frames(request.state.owner_expires_at, request.headers.get("last-event-id"))
    return StreamingResponse(frames, media_type="text/event-stream", headers={"X-Accel-Buffering": "no"})


@router.get("/flows/{flow_id}", response_model=FlowDetail)
async def detail(request: Request, flow_id: FlowId, sync: bool = True) -> FlowDetail:
    runtime: ServerRuntime = request.app.state.runtime
    store = ConsoleStore(runtime.database)
    if sync:
        await runtime.console.db(partial(store.request_sync, flow_id))
    return await runtime.console.db(partial(store.detail, flow_id))


@router.get("/flows/{flow_id}/workspace-diff")
async def workspace_patch(request: Request, flow_id: FlowId) -> WorkspacePatch:
    """Read the live allocation at click time. Only the controller supplies the ownership fence."""
    runtime: ServerRuntime = request.app.state.runtime

    def destination() -> tuple[str, WorkspaceBinding]:
        with runtime.database.read_snapshot() as tx:
            flows = FlowStore(tx)
            flow = flows.get_flow(flow_id)
            execution = flows.get_flow_execution(flow_id)
            if flow is None or flow.history_only or execution is None or execution.released_at is not None:
                raise ConsoleFailure("workspace_unavailable", 410)
            return execution.worker_id, WorkspaceBinding(
                repository=flow.repo, flow_id=flow_id, slot_id=execution.workspace, generation=execution.generation,
            )

    worker_id, binding = await runtime.console.db(destination)
    peer = runtime.gateway.get(worker_id)
    if peer is None or peer.session.epoch is None:
        raise ConsoleFailure("worker_unavailable", 503)
    call = WorkspaceDiffQuery(**call_header(), method="worker.workspace_diff", binding=binding)
    try:
        reply, _ = await request_reply(peer, call, WorkspaceDiffResult,
                                       ServerMessage(**message_header(peer.session.epoch), control=None, payload=[call]),
                                       timeout=10)
    except (SessionClosed, ReplyRejected, TimeoutError):
        raise ConsoleFailure("worker_unavailable", 503) from None
    if reply.error is not None:
        raise ConsoleFailure(reply.error, 503 if reply.error == "query_busy" else 409)
    assert reply.diff is not None
    try:
        patch = base64.b64decode(reply.diff.patch_base64, validate=True)
        if len(patch) > MAX_WORKSPACE_DIFF_BYTES:
            raise ValueError("diff exceeds preview limit")
    except ValueError:
        raise ConsoleFailure("invalid_response", 502) from None
    return WorkspacePatch(counts=reply.diff, patch=patch.decode("utf-8", errors="replace"))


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
async def settings(request: Request) -> CodingModelSettings:
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(SettingsStore(runtime.database).get)


@router.get("/settings/model-catalog")
async def model_catalog(request: Request) -> dict[str, CatalogGroup]:
    runtime: ServerRuntime = request.app.state.runtime
    return await read_catalog(runtime.gateway, runtime.worker_sessions)


async def skill_repository(request: Request) -> str | None:
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(partial(SettingsStore(runtime.database).get_value, TextSetting.SKILL_REPOSITORY))


async def update_skill_repository(request: Request, body: UpdateSkillRepositoryRequest) -> str | None:
    runtime: ServerRuntime = request.app.state.runtime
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
async def update_settings(request: Request, body: UpdateSettingsRequest) -> CodingModelSettings:
    runtime: ServerRuntime = request.app.state.runtime
    store = SettingsStore(runtime.database)
    legacy_coding = {
        agent: (entry.model, entry.effort)
        for agent, entry in body.models.items()
        if entry.effort is not None and entry.effort not in MODEL_EFFORTS
    }
    legacy_utility = {
        agent: (entry.utility_model, entry.utility_effort)
        for agent, entry in body.models.items()
        if entry.utility_effort is not None and entry.utility_effort not in MODEL_EFFORTS
    }
    try:
        if legacy_coding or legacy_utility:
            # A full-form save can echo an old effort when editing another backend or utility choice.
            saved = await runtime.console.db(store.get)
            if saved.revision != body.expected_revision:
                raise SettingsConflict
            if any(
                (prev := saved.models.get(agent)) is None or (prev.model, prev.effort) != pair
                for agent, pair in legacy_coding.items()
            ) or any(
                (prev := saved.models.get(agent)) is None
                or (prev.utility_model, prev.utility_effort) != pair
                for agent, pair in legacy_utility.items()
            ):
                raise ConsoleFailure("unsupported_model_effort", 422)
        return await runtime.console.db(partial(
            store.update, body.models, expected_revision=body.expected_revision,
        ))
    except SettingsConflict as error:
        raise ConsoleFailure("settings_conflict") from error


async def worker_agents(request: Request) -> WorkerAgentSettings:
    runtime: ServerRuntime = request.app.state.runtime
    workers = await runtime.console.db(WorkerStore(runtime.database).list_workers)
    return WorkerAgentSettings(workers=[
        WorkerAgentSetting(worker_id=w.worker_id, coding_agent=w.coding_agent,
                           allowed_coding_agents=w.allowed_coding_agents or [w.coding_agent],
                           default_coding_agent=w.default_coding_agent)
        for w in workers if w.execute and w.coding_agent is not None
    ])


async def update_worker_agent(request: Request, body: UpdateWorkerAgentRequest) -> WorkerAgentSettings:
    runtime: ServerRuntime = request.app.state.runtime
    try:
        await runtime.console.db(partial(WorkerStore(runtime.database).set_default_coding_agent,
                                        body.worker_id, body.default_coding_agent,
                                        expected=body.expected_default_coding_agent))
    except SettingsConflict as error:
        raise ConsoleFailure("settings_conflict") from error
    except ValueError as error:
        raise ConsoleFailure("unsupported_worker_agent", 422) from error
    runtime.gateway.wake_all()
    return await worker_agents(request)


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


@router.post("/flows", response_model=FlowDetail, status_code=201)
async def create_flow(request: Request, body: CreateFlowRequest) -> FlowDetail:
    """Validate current GitHub access before atomically persisting input and INITIAL."""
    _require_same_origin_json(request)
    runtime: ServerRuntime = request.app.state.runtime
    try:
        # Keep these read-only checks aligned with the admin CLI's flow create command.
        repository = await repo_api.fetch_repository(runtime.github.installation(body.installation_id), body.repo)
        if repository.archived:
            raise ConsoleFailure("repository_archived")
        if body.issue_number is not None:
            await Issue(repository, body.issue_number).refetch()
    except GitHubError as error:
        raise _github_failure(error) from error
    loop = asyncio.get_running_loop()

    def notify_jobs() -> None:
        loop.call_soon_threadsafe(runtime.gateway.wake_all)

    def command() -> FlowDetail:
        flow = ControlService(
            database=runtime.database,
            jobs_available=notify_jobs,
        ).create_flow(repository.full_name, body.issue_number, body.installation_id,
                      task_content=body.task_content, images=body.images, coding_agent=body.coding_agent)
        if flow is None:
            raise ConsoleFailure("flow_conflict")
        return ConsoleStore(runtime.database).detail(flow.id)

    return await runtime.console.db(command)


@router.post("/flows/{flow_id}/archive", response_model=FlowDetail)
async def archive(request: Request, flow_id: FlowId, body: ArchiveRequest) -> FlowDetail:
    """Request business finalization; a card cannot bypass stop or cleanup guards."""
    _require_same_origin_json(request)
    runtime: ServerRuntime = request.app.state.runtime
    loop = asyncio.get_running_loop()

    def notify_jobs() -> None:
        loop.call_soon_threadsafe(runtime.gateway.wake_all)

    def command() -> FlowDetail:
        flow = FlowStore(runtime.database).get_flow(flow_id)
        if flow is None:
            raise ConsoleFailure("flow_not_found", 404)
        try:
            ControlService(runtime.service.plugins, notify_jobs, database=runtime.database).finish(
                flow,
                reason=body.reason,
                summary=body.summary,
                expected_attempt_id=body.expected_attempt_id,
            )
        except ValueError as error:
            raise ConsoleFailure("archive_rejected") from error
        return ConsoleStore(runtime.database).detail(flow_id)

    return await runtime.console.db(command)


@router.post("/flows/{flow_id}/resume", response_model=FlowDetail)
async def resume(request: Request, flow_id: FlowId, body: ResumeRequest) -> FlowDetail:
    """Explicit restoration is separate from retry and historical correction."""
    _require_same_origin_json(request)
    runtime: ServerRuntime = request.app.state.runtime
    loop = asyncio.get_running_loop()

    def notify_jobs() -> None:
        loop.call_soon_threadsafe(runtime.gateway.wake_all)

    def command() -> FlowDetail:
        flow = FlowStore(runtime.database).get_flow(flow_id)
        if flow is None:
            raise ConsoleFailure("flow_not_found", 404)
        try:
            ControlService(database=runtime.database, jobs_available=notify_jobs).resume(
                flow, expected_attempt_id=body.expected_attempt_id, coding_agent=body.coding_agent
            )
        except ValueError as error:
            raise ConsoleFailure("resume_rejected") from error
        return ConsoleStore(runtime.database).detail(flow_id)

    return await runtime.console.db(command)


@router.post("/flows/{flow_id}/retry", response_model=FlowDetail)
async def retry(request: Request, flow_id: FlowId, body: RetryRequest) -> FlowDetail:
    """Request canonical retry, reporting refusal or no change without claiming execution."""
    _require_same_origin_json(request)
    runtime: ServerRuntime = request.app.state.runtime
    loop = asyncio.get_running_loop()

    def notify_jobs() -> None:
        # Schedule on the ASGI loop after commit, including after client disconnect.
        loop.call_soon_threadsafe(runtime.gateway.wake_all)

    def command() -> FlowDetail:
        flow = FlowStore(runtime.database).get_flow(flow_id)
        if flow is None:
            raise ConsoleFailure("flow_not_found", 404)
        service = ControlService(
            plugins=runtime.service.plugins,
            database=runtime.database,
            jobs_available=notify_jobs,
        )
        try:
            accepted = service.retry(flow)
        except RetryRejected as error:
            raise ConsoleFailure(
                error.code, 404 if error.code == "flow_not_found" else 409
            ) from error
        if not accepted:
            raise ConsoleFailure("retry_no_change")
        return ConsoleStore(runtime.database).detail(flow_id)

    return await runtime.console.db(command)


@router.post("/flows/{flow_id}/agent-tasks", response_model=FlowDetail)
async def append_agent_task(request: Request, flow_id: FlowId, body: AppendAgentTaskRequest) -> FlowDetail:
    """Append one Agent task without creating a new Flow, branch, or PR."""
    _require_same_origin_json(request)
    runtime: ServerRuntime = request.app.state.runtime
    loop = asyncio.get_running_loop()

    def notify_jobs() -> None:
        loop.call_soon_threadsafe(runtime.gateway.wake_all)

    def command() -> FlowDetail:
        service = ControlService(
            database=runtime.database,
            jobs_available=notify_jobs,
        )
        try:
            service.append_agent_task(flow_id, body.instruction, str(body.request_id), body.images)
        except AgentTaskRejected as error:
            code = str(error)
            raise ConsoleFailure(code, 404 if code == "flow_not_found" else 409) from error
        return ConsoleStore(runtime.database).detail(flow_id)

    return await runtime.console.db(command)


@router.get("/flows/{flow_id}/jobs", response_model=JobPage)
async def jobs(
    request: Request,
    flow_id: FlowId,
    cursor: Cursor = None,
    limit: int = Query(default=50, ge=1, le=100),
) -> JobPage:
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(
        partial(ConsoleStore(runtime.database).jobs, flow_id, cursor=cursor, limit=limit)
    )


@router.get("/flows/{flow_id}/inference-notices", response_model=InferenceNoticePage)
async def inference_notices(
    request: Request,
    flow_id: FlowId,
    cursor: Cursor = None,
    snapshot: int | None = Query(default=None, ge=0),
    limit: int = Query(default=20, ge=1, le=100),
) -> InferenceNoticePage:
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(partial(
        InferenceNoticeStore(runtime.database).page, flow_id,
        cursor=cursor, snapshot=snapshot, limit=limit,
    ))


@router.get("/flows/{flow_id}/activity", response_model=ActivityPage)
async def activity(
    request: Request,
    flow_id: FlowId,
    cursor: Cursor = None,
    snapshot: int | None = Query(default=None, ge=0),
    since: int | None = Query(default=None, ge=0),
    refresh: bool = False,
    parent: str | None = Query(default=None, min_length=1, max_length=512),
    limit: int = Query(default=20, ge=1, le=50),
) -> ActivityPage:
    runtime: ServerRuntime = request.app.state.runtime
    if refresh:
        await runtime.console.db(
            partial(ConsoleStore(runtime.database).request_sync, flow_id, active_only=False)
        )
    return await runtime.console.db(
        partial(
            ActivityStore(runtime.database).page,
            flow_id,
            cursor=cursor,
            snapshot=snapshot,
            since=since,
            parent=parent,
            limit=limit,
        )
    )


@router.get("/flows/{flow_id}/activity/versions", response_model=ActivityPage)
async def versions(
    request: Request,
    flow_id: FlowId,
    key: str = Query(min_length=1, max_length=512),
    cursor: Cursor = None,
    snapshot: int | None = Query(default=None, ge=0),
    limit: int = Query(default=20, ge=1, le=50),
) -> ActivityPage:
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(
        partial(
            ActivityStore(runtime.database).versions,
            flow_id,
            key,
            cursor=cursor,
            snapshot=snapshot,
            limit=limit,
        )
    )


@router.get("/flows/{flow_id}/activity/content", response_model=ContentPage)
async def content(
    request: Request,
    flow_id: FlowId,
    key: str = Query(min_length=1, max_length=512),
    version: int = Query(gt=0),
    offset: int = Query(default=0, ge=0),
    limit: int = Query(default=16384, ge=1, le=16384),
    compare: bool = False,
) -> ContentPage:
    """Page archived body text, or return a complete patch with compare=true (offset must be zero)."""
    runtime: ServerRuntime = request.app.state.runtime
    return await runtime.console.db(
        partial(
            ActivityStore(runtime.database).content,
            flow_id,
            key,
            version,
            offset,
            limit,
            compare=compare,
        )
    )
