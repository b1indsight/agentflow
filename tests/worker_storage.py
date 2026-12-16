"""Read persisted values for assertions about recovery and unrelated state."""

import json

from app.domain.models import PushCapability, WorkspaceBinding
from app.worker.state.database import SLOTS, WORKER_ID, KeyValue, transaction
from app.worker.state.execution import ExecutionState
from app.worker.workspace.skill import SkillService
from app.worker.workspace.workspace import Workspace
from app.worker.workspace.workspaces import RepositoryWorkspaces


async def prepare_workspace(
    pool: RepositoryWorkspaces, binding: WorkspaceBinding, *,
    base_branch: str = "main", remote: str = "origin", push_token: PushCapability | None = None,
    skills: SkillService | None = None,
) -> Workspace:
    """Run the manager lookup with an INITIAL task's authority."""
    return await pool.get(
        binding, initial_target=lambda: binding, base_branch=base_branch, remote=remote,
        push_token=push_token, skills=skills or SkillService.for_pool(pool),
    )


def journal_json(state: ExecutionState) -> str:
    record = state.load()
    assert record is not None
    return record.model_dump_json()


def kv_text(entry: KeyValue) -> str:
    value = entry.get()
    assert value is not None
    return value


def manifest_json(pool: RepositoryWorkspaces) -> str:
    with transaction(pool.root) as db:
        rows = dict(db.execute(
            "SELECT key,value FROM kv WHERE key GLOB 'workspace/*' OR key=? ORDER BY rowid", (WORKER_ID,),
        ))
    slots = [json.loads(rows.pop(key)) for key in list(rows) if key.startswith(SLOTS)]
    return json.dumps({"slots": slots, **rows})
