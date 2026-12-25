"""Read persisted values for assertions about recovery and unrelated state."""

import json
import sqlite3

from app.domain.models import PushCapability, WorkspaceBinding
from app.worker.state.database import SLOTS, WORKER_ID, KeyValue, transaction
from app.worker.state.execution import ExecutionState
from app.worker.workspace.skill import SkillService
from app.worker.workspace.workspaces import RepositoryWorkspaces, WorkspaceCheckout


async def prepare_workspace(
    pool: RepositoryWorkspaces, binding: WorkspaceBinding, *,
    base_branch: str = "main", remote: str = "origin", push_token: PushCapability | None = None,
    skills: SkillService | None = None,
) -> WorkspaceCheckout:
    """Run the manager lookup with an INITIAL task's authority."""
    return await pool.prepare(
        binding, current_target=lambda: binding, base_branch=base_branch, remote=remote,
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


def legacy_executions(db: sqlite3.Connection) -> None:
    """Restore the columns shared by the older schemas before simulating a downgrade."""
    db.execute("ALTER TABLE executions ADD COLUMN revision_phase TEXT")
    for name in ("fallback_consumed", "retire_after_ack", "cleanup_verified", "deleted"):
        db.execute(f"ALTER TABLE executions ADD COLUMN {name} INTEGER NOT NULL DEFAULT 0")
    db.execute("CREATE INDEX executions_active ON executions(flow_id) WHERE deleted=0")
