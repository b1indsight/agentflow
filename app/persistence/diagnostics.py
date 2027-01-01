"""Read-only diagnostics on an existing controller database."""

import logging
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from threading import get_ident
from time import monotonic

from psycopg import Connection, Error, sql

from app.domain.flow_policy import ORIGIN_KINDS, ReplayStep, replay_flow, replay_steps
from app.persistence.activity import ActivityStore, FactDecodeFailure
from app.persistence.config import DatabaseSettings
from app.persistence.database import Database, Row, require_current_schema, schema_relations
from app.persistence.flows import FlowStore


def limit_statement(connection: Connection[Row], deadline: float) -> None:
    """Charge schema checks and all batches to the same read deadline."""
    remaining = int((deadline - monotonic()) * 1000)
    if remaining <= 0:
        raise TimeoutError("snapshot timed out")
    connection.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(remaining))


@contextmanager
def open_diagnostic_database(database: Database | None = None, *, deadline: float | None = None) -> Iterator[Database]:
    """Yield one read-only repeatable-read transaction, checking schema without bootstrap or upgrades."""
    driver = logging.getLogger("psycopg")
    owner = get_ident()

    def other_threads(_record: logging.LogRecord) -> bool:
        # Driver debug logs may also echo credentials misparsed as host or port.
        return get_ident() != owner

    with ExitStack() as stack:
        # libpq can quote credentials in parse errors. Pool workers log connection
        # errors before callers can sanitize them, so open this single snapshot inline.
        driver.addFilter(other_threads)
        try:
            if database is None:
                settings = DatabaseSettings()  # type: ignore[call-arg]
                database = Database(settings.database_url, pooled=False)
            tx = stack.enter_context(database.read_snapshot())
        except (Error, ValueError, OverflowError):
            raise ValueError("invalid configuration or database connection failure") from None
        finally:
            driver.removeFilter(other_threads)
        with tx.connection() as connection:
            if deadline is not None:
                limit_statement(connection, deadline)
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
            replay_flow(flow_id, error.prefix, task_content=stored.task_content, trace_id=stored.trace_id)
        raise
    if not facts:
        snapshot = db.scalar(
            "SELECT version FROM console_activity WHERE flow_id=%s AND source='flow' AND kind='snapshot'",
            (flow_id,),
        )
        if snapshot is not None:
            raise ValueError(f"history available from snapshot v{snapshot} through v{head}")
    steps = list(replay_steps(flow_id, facts, task_content=stored.task_content, trace_id=stored.trace_id))
    differences = None
    if through == head:
        differences = list(FlowStore.ledger_differences(steps[-1].after, stored))
    return FlowReplay(through, steps, differences)
