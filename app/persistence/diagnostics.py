"""Read-only diagnostics on an existing controller database."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import dataclass

from app.domain.flow_policy import ORIGIN_KINDS, ReplayStep, replay_flow, replay_steps
from app.persistence.activity import ActivityStore, FactDecodeFailure
from app.persistence.config import DatabaseSettings
from app.persistence.database import Database, require_current_schema, schema_relations
from app.persistence.flows import FlowStore


@contextmanager
def open_diagnostic_database() -> Iterator[Database]:
    """Yield one read-only repeatable-read transaction, checking schema without bootstrap or upgrades."""
    settings = DatabaseSettings()  # type: ignore[call-arg]
    with closing(Database(settings.database_url)) as db, db.read_snapshot() as tx:
        with tx.connection() as connection:
            require_current_schema(connection, schema_relations(connection))
        yield tx


@dataclass(frozen=True)
class FlowReplay:
    """A bounded walk with column names for drift at the current activity head only."""

    through_version: int
    steps: list[ReplayStep]
    differences: list[str] | None


def read_flow_replay(db: Database, flow_id: int, through_version: int | None) -> FlowReplay | None:
    """Read within open_diagnostic_database. Frozen history is skipped, missing evidence fails."""
    stored = FlowStore(db).get_flow(flow_id)
    if stored is None:
        raise ValueError("Flow does not exist")
    if stored.history_only:
        return None
    activity = ActivityStore(db)
    head = activity.activity_head(flow_id)
    through = head if through_version is None else through_version
    if through > head:
        raise ValueError(f"through-version {through} exceeds activity head {head}")
    try:
        facts = activity.versioned_flow_facts(flow_id, through)
    except FactDecodeFailure as error:
        # An earlier policy failure takes precedence over a later malformed row.
        if any(entry.fact.kind in ORIGIN_KINDS for entry in error.prefix):
            replay_flow(flow_id, error.prefix, task_content=stored.task_content)
        raise
    if not facts:
        snapshot = db.scalar(
            "SELECT version FROM console_activity WHERE flow_id=%s AND source='flow' AND kind='snapshot'",
            (flow_id,),
        )
        if snapshot is not None:
            raise ValueError(f"history available from snapshot v{snapshot} through v{head}")
    steps = list(replay_steps(flow_id, facts, task_content=stored.task_content))
    differences = None
    if through == head:
        differences = list(FlowStore.ledger_differences(steps[-1].after, stored))
    return FlowReplay(through, steps, differences)
