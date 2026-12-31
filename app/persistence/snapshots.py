"""Stream controller state from one read-only PostgreSQL snapshot."""

from __future__ import annotations

import json
import os
from collections.abc import Generator, Iterator
from contextlib import closing
from hashlib import sha256
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic

from psycopg import Connection, sql

from app.persistence.activity import _NON_LEDGER_SQL
from app.persistence.database import (
    Database,
    Row,
    require_current_schema,
    required,
    schema_relations,
)
from app.snapshot_rows import ENTITIES
from app.snapshot_rows import Row as SnapshotRow
from app.snapshots import Header, encode_snapshot

_TIMEOUT_SECONDS = 120
_BATCH_SIZE = 512

# Historical bindings can predate the 32-hex inventory constraint. Keep
# equality across tables without exporting a possible directory name.
_WORKSPACE = """CASE WHEN r.workspace ~ '^[0-9a-f]{32}$' THEN r.workspace
                ELSE 'legacy-' || encode(sha256(convert_to(r.workspace,'UTF8')),'hex') END"""

# Project only fields in the portable contract. All other fields are plain columns
# on the named table, including composite identifiers. Never load bodies or tokens.
_JOINS = {
    "flows": f"""
        LEFT JOIN console_flows c ON c.flow_id=r.id
        LEFT JOIN (
            SELECT flow_id,max(version) AS fact_version FROM console_activity
            WHERE source='flow' AND kind NOT IN {_NON_LEDGER_SQL} GROUP BY flow_id
        ) ledger ON ledger.flow_id=r.id""",
    "scheduling_edges": """JOIN attempts s ON s.id=r.source_attempt
                            JOIN attempts t ON t.id=r.target_attempt""",
    "workers": """LEFT JOIN workers owner ON owner.worker_id=r.worker_id AND owner.repository IS NULL
                  LEFT JOIN flow_executions e ON e.worker_id=r.worker_id AND e.workspace=r.workspace
                    AND e.released_at IS NULL
                  LEFT JOIN jobs j ON j.id=r.current_job_id""",
    "events": "WHERE r.inbox_position IS NOT NULL",
    "result_applications": "JOIN jobs j ON j.id=r.job_id",
    "result_effects": "JOIN jobs j ON j.id=r.job_id",
    "review_versions": "JOIN attempts a ON a.id=r.attempt_id",
    "notify": "LEFT JOIN attempts a ON a.id=r.target_attempt",
}
_EXPRESSIONS = {
    "flows": {
        "activity_version": "c.activity_version",
        "fact_version": "ledger.fact_version",
        "depends_on": "r.depends_on::bigint[]",
        # Flow._default_children interprets NULL as the original self-link.
        "child_flow_ids": "COALESCE(r.child_flow_ids, ARRAY[r.id])",
    },
    "attempts": {"merged": "r.delivery_merged_at IS NOT NULL"},
    "scheduling_edges": {"source_flow_id": "s.flow_id", "target_flow_id": "t.flow_id"},
    "jobs": {
        "workspace": _WORKSPACE,
        "flow_id": "CASE WHEN r.kind='attempt_archive' THEN (r.payload->>'flow_id')::bigint ELSE r.flow_id END",
        "attempt_id": "CASE WHEN r.kind='attempt_archive' THEN (r.payload->>'attempt_id')::bigint ELSE r.attempt_id END",
        "started": "r.started_at IS NOT NULL",
        "authorized": "r.dispatch_authorized_at IS NOT NULL",
        "lease_expired": "CASE WHEN r.state='running' THEN r.lease_expires_at<=now() END",
        "recovery_expired": "CASE WHEN r.state='running' THEN r.recovery_deadline<=now() END",
        "result_received": "r.result_received_at IS NOT NULL",
        "result_applied": "r.result_applied_at IS NOT NULL",
    },
    "workers": {
        # The default slot can run a Flow-owned Ask without a workspace binding.
        "flow_id": "COALESCE(e.flow_id, j.flow_id)",
        "reported_generation": """CASE WHEN owner.status IN ('online','busy')
            AND r.inventory_epoch=owner.connection_epoch THEN r.reported_generation END""",
        "status": "owner.status",
        "draining": "owner.draining",
        "execute": "owner.execute",
        "repo_workspace_limit": "owner.repo_workspace_limit",
        "execution_limit": "owner.execution_limit",
        "last_seen_at": "owner.last_seen_at",
    },
    "flow_executions": {
        "workspace": _WORKSPACE,
        "released": "r.released_at IS NOT NULL",
        "recovery_expired": "CASE WHEN r.released_at IS NULL THEN r.recovery_deadline<=now() END",
    },
    "execution_stops": {"workspace": _WORKSPACE},
    "events": {"claim_expired": "r.claim_expires_at<=now()"},
    "result_applications": {
        "flow_id": "j.flow_id", "attempt_id": "j.attempt_id", "applied": "j.result_applied_at IS NOT NULL",
    },
    "result_effects": {
        "flow_id": "j.flow_id",
        "dispatched": "r.dispatched_at IS NOT NULL",
        "acknowledged": "r.receipt IS NOT NULL",
        "claim_expired": "r.claim_expires_at<=now()",
    },
    "review_versions": {
        "flow_id": "a.flow_id",
        "relayed": "r.relayed_at IS NOT NULL",
        "consumed": "r.consumed_at IS NOT NULL",
    },
    "notify": {
        "request_id": "r.request_id::text",
        "target_flow_id": "a.flow_id",
        "source_flow_id": "(r.payload->>'flow_id')::bigint",
        "claim_expired": "r.claim_expires_at<=now()",
    },
    "console_sync": {"claim_expired": "r.claim_until<=now()"},
}


def _query(entity: str) -> sql.SQL:
    """Only code-owned identifiers and expressions enter this query."""
    model = ENTITIES[entity]
    expressions = _EXPRESSIONS.get(entity, {})
    columns = {k: expressions.get(k, f"r.{k}") for k in model.model_fields}
    fields = ", ".join(f"{expr} AS {k}" for k, expr in columns.items())
    # Match Python tuple ordering even on locale-aware production databases.
    order = ", ".join(
        columns[k] + (' COLLATE "C"' if model.model_fields[k].annotation is str else "")
        for k in model.key
    )
    return sql.SQL(f"SELECT {fields} FROM {entity} r {_JOINS.get(entity, '')} ORDER BY {order}")


def _budget(connection: Connection[Row], deadline: float) -> None:
    remaining = int((deadline - monotonic()) * 1000)
    if remaining <= 0:
        raise TimeoutError("snapshot timed out")
    connection.execute(sql.SQL("SET LOCAL statement_timeout = {}").format(remaining))


def _rows(connection: Connection[Row], deadline: float) -> Iterator[tuple[str, SnapshotRow]]:
    for name, model in ENTITIES.items():
        _budget(connection, deadline)
        with connection.cursor(name="snapshot_rows") as cursor:
            cursor.execute(_query(name))
            while True:
                _budget(connection, deadline)
                batch = cursor.fetchmany(_BATCH_SIZE)
                if not batch:
                    break
                for row in batch:
                    yield name, model.model_validate(row)


def capture_snapshot(database: Database) -> Generator[bytes]:
    """Yield complete JSONL lines. Exhaust or close the iterator to release its transaction."""
    deadline = monotonic() + _TIMEOUT_SECONDS
    with database.read_snapshot() as tx, tx.connection() as connection:
        _budget(connection, deadline)
        connection.execute("SET LOCAL TIME ZONE 'UTC'")
        require_current_schema(connection, schema_relations(connection))
        # Exclude user, password and connection options. Recreating the schema
        # must not silently reuse the identity of the previous controller.
        info = connection.info
        identity = required(tx.one("""
            SELECT current_database(), current_schema(), 'flows'::regclass::oid AS relation,
                CASE WHEN has_function_privilege('pg_catalog.pg_control_system()', 'EXECUTE')
                     THEN (pg_catalog.pg_control_system()).system_identifier END AS cluster
        """))
        if identity["cluster"] is None:
            identity["endpoint"] = [info.host, info.port]
        header = Header(
            deployment=sha256(json.dumps(identity).encode()).hexdigest(),
            captured_at=tx.scalar("SELECT now()"),
        )
        yield from encode_snapshot(header, _rows(connection, deadline))
        _budget(connection, deadline)


def take_snapshot(database: Database, output: Path) -> None:
    """Publish a private file only after the read transaction and all writes succeed."""
    deadline = monotonic() + _TIMEOUT_SECONDS
    with NamedTemporaryFile(dir=output.parent, delete=False) as file:
        try:
            with closing(capture_snapshot(database)) as lines:
                file.writelines(lines)
            file.flush()
            os.fsync(file.fileno())
            file.close()
            if monotonic() >= deadline:
                raise TimeoutError("snapshot timed out")
            os.replace(file.name, output)
        finally:
            Path(file.name).unlink(missing_ok=True)
