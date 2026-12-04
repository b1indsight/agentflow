"""Read persisted values for assertions about recovery and unrelated state."""

from app.worker.execution.workspaces import RepositoryWorkspaces
from app.worker.state.database import KeyValue
from app.worker.state.execution import ExecutionState


def journal_json(state: ExecutionState) -> str:
    record = state.load()
    assert record is not None
    return record.model_dump_json()


def kv_text(entry: KeyValue) -> str:
    value = entry.get()
    assert value is not None
    return value


def manifest_json(pool: RepositoryWorkspaces) -> str:
    return pool._load().model_dump_json()
