"""Explicit simulated worker inventory for persistence tests, never a product fallback."""

from uuid import NAMESPACE_URL, uuid5

from app.contracts.protocol.common import PROTOCOL_VERSION
from app.domain.models import CodingBackend, JobKind, JobState, WorkerRecord, WorkspaceInventory
from app.persistence.database import required
from app.persistence.store import Store
from tests.flow_fixtures import enqueue_job


def register_worker(
    store: Store, worker_id: str, *, repo: str | None = None, epoch: str = "",
    coding_agent: CodingBackend = "codex",
    allowed_coding_agents: list[CodingBackend] | None = None,
) -> WorkerRecord:
    """Register a stable default directory and, when requested, one concrete repo slot."""
    worker = store.workers.worker_connected(
        worker_id, PROTOCOL_VERSION, epoch,
        workspace=uuid5(NAMESPACE_URL, worker_id + ":default").hex, repo_workspace_limit=2, coding_agent=coding_agent,
        allowed_coding_agents=allowed_coding_agents,
    )
    assert store.workers.report_workspace(worker_id, epoch, WorkspaceInventory(
        workspace=worker.workspace, repository=None, generation=1, flow_id=None,
    ))
    if repo is not None:
        workspace = uuid5(NAMESPACE_URL, worker_id + ":" + repo).hex
        existing = next((w for w in store.workers.list_workspaces(worker_id) if w.workspace == workspace), None)
        binding = store.flows.get_worker_execution(worker_id, workspace)
        assert store.workers.report_workspace(worker_id, epoch, WorkspaceInventory(
            workspace=workspace, repository=repo, generation=existing.generation if existing else 1,
            flow_id=binding.flow_id if binding else None,
        ))
    return worker


def report_settled(store: Store, job_id: int, *, epoch: str = "", stopped: bool = False) -> None:
    """Simulate a later inventory poll; it carries no ACK or release authority."""
    job = required(store.jobs.get_job(job_id))
    flow = required(store.flows.get_flow(job.required_flow_id))
    assert job.workspace is not None and job.generation is not None and job.assigned_worker_id is not None
    assert store.workers.report_workspace(job.assigned_worker_id, epoch, WorkspaceInventory(
        workspace=job.workspace, repository=flow.repo, generation=job.generation,
        flow_id=None if stopped else flow.id,
    ))


def bind_initial(store: Store, flow_id: int, worker_id: str = "w", *, epoch: str = "") -> None:
    """Bind a Flow to an available workspace slot via a completed INITIAL job."""
    init = enqueue_job(store, flow_id, JobKind.INITIAL)
    token = f"init-{init.id}"
    claimed = store.assignments.assign_job(worker_id, token, epoch)
    assert claimed is not None and claimed.id == init.id
    assert store.assignments.finish_assignment(init.id, worker_id, token, JobState.DONE, epoch)
    report_settled(store, init.id, epoch=epoch)
