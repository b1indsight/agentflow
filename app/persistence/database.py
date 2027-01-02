"""Shared PostgreSQL connections, transaction scope, lock ordering, readiness, and LISTEN."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from copy import copy
from datetime import datetime, timedelta
from typing import Any, Self, cast, overload

import psycopg
from loguru import logger
from psycopg import Connection, sql
from psycopg.abc import QueryNoTemplate as Query
from psycopg.conninfo import conninfo_to_dict
from psycopg.rows import RowFactory, class_row, dict_row
from psycopg_pool import ConnectionPool

from app.domain.models import WORKING_STATES, Flow, Job, utcnow
from app.persistence.attempt_upgrade import upgrade_attempt_history
from app.persistence.console_schema import (
    ACTIVITY_INDEXES,
    CONSOLE_ENQUEUE,
    CONSOLE_FACTS_VIEW,
    CONSOLE_NOTIFY,
    CONSOLE_REFRESH,
    CONSOLE_WORKER_CHANGED,
    OBSOLETE_ACTIVITY_INDEXES,
    SETTLEMENT_NOTIFY,
)
from app.persistence.schema import (
    BASE_BRANCH_UPGRADE,
    COLUMN_ADDITIONS,
    DISPATCH_NOTIFY,
    FILE_GRANTS,
    GITHUB_SYNC_UPGRADE,
    JOB_FLOW_KIND_INDEX,
    JOB_KIND_CONSTRAINT,
    MERGE_SCHEMA,
    NOTIFY_SCHEMA,
    NOTIFY_UPGRADE,
    PROVISION_INDEX,
    REVIEW_BATCH_JOB_INDEX,
    SCHEDULING_EDGE_UPGRADE,
    SCHEDULING_SCHEMA,
    SCHEMAS,
    SKILL_SYNC_INDEX,
    TASK_SCHEDULES,
    TRACE_SCHEMA,
    WEBHOOK_COMPLETION,
    WEBHOOK_INDEXES,
    WORKER_IDENTITIES,
)
from app.telemetry.tracing import TransactionSpans

Row = dict[str, Any]
_Params = Sequence[Any] | Mapping[str, Any]


def enum_values_sql(values: Iterable[str]) -> str:
    """Render fixed domain constants for SQL predicates at module load time."""
    return "(" + ",".join(sql.Literal(str(value)).as_string() for value in sorted(values)) + ")"


# Keep unused database columns out of both SELECT and RETURNING, including locked rows.
JOB_COLUMNS = ",".join(f"jobs.{name}" for name in Job.model_fields)
ALIASED_JOB_COLUMNS = ",".join(f"j.{name}" for name in Job.model_fields)

LIVE_FLOW_SQL = f"NOT f.history_only AND f.state IN {enum_values_sql(WORKING_STATES)} AND f.archive_reason IS NULL"


def stored_job_kind(kind: str) -> str:
    """Read pre-unification job labels in historical views and metrics."""
    return "coding" if kind in {"revision", "answer"} else kind


def required[Record](row: Record | None) -> Record:
    """Fail fast when an insert/read-back invariant is violated."""
    if row is None:
        raise RuntimeError("database insert did not produce a readable record")
    return row

FLOW_TABLES = frozenset({
    "runtime_settings", "flows", "attempts", "jobs", "workers", "worker_file_links",
    "flow_executions", "flow_tool_calls", "events", "execution_stops",
    "result_applications", "result_effects", "review_versions", "review_buffers",
    "review_batches", "github_sync_state", "project_destinations", "project_projections",
    "console_flows", "console_activity", "console_sync", "console_installation_backoff",
})

_V3_REQUIRED_COLUMNS = frozenset({
    ("flowtool_schema_version", "version"), ("flows", "history_only"), ("flows", "is_issue_owner"),
    ("attempts", "delivery_branch"), ("jobs", "attempt_id"), ("console_activity", "attempt_id"),
})

_SCHEMA_PROBES: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        ("SELECT 1 WHERE EXISTS (SELECT 1 FROM workers WHERE coding_agent='codex-app-server'"
         " OR default_coding_agent='codex-app-server'"
         " OR 'codex-app-server' = ANY(COALESCE(allowed_coding_agents, ARRAY[]::TEXT[])))"
         " OR EXISTS (SELECT 1 FROM attempts WHERE coding_agent='codex-app-server')"
         " OR EXISTS (SELECT 1 FROM jobs WHERE budget->>'coding_agent'='codex-app-server')"),
        (
            "UPDATE workers SET coding_agent='codex' WHERE coding_agent='codex-app-server'",
            "UPDATE workers SET default_coding_agent='codex' WHERE default_coding_agent='codex-app-server'",
            ("UPDATE workers SET allowed_coding_agents = ("
             "SELECT ARRAY(SELECT DISTINCT CASE WHEN item = 'codex-app-server' THEN 'codex' ELSE item END"
             " FROM unnest(allowed_coding_agents) AS item ORDER BY 1))"
             " WHERE allowed_coding_agents IS NOT NULL AND 'codex-app-server' = ANY(allowed_coding_agents)"),
            "UPDATE attempts SET coding_agent='codex' WHERE coding_agent='codex-app-server'",
            ("UPDATE jobs SET budget = jsonb_set(budget, '{coding_agent}', '\"codex\"'::jsonb)"
             " WHERE budget IS NOT NULL AND budget->>'coding_agent'='codex-app-server'"),
        ),
    ),
    *((
        (f"SELECT 1 FROM pg_constraint WHERE conrelid='{table}'::regclass"
         f" AND conname='{table}_{column}_check'"
         " AND (strpos(pg_get_constraintdef(oid), quote_literal('agy'))=0"
         " OR strpos(pg_get_constraintdef(oid), quote_literal('codex-app-server'))>0)"),
        ((f"ALTER TABLE {table} DROP CONSTRAINT {table}_{column}_check,"
          f" ADD CONSTRAINT {table}_{column}_check CHECK ({column} {condition})"),),
    ) for table, column, condition in (
        ("workers", "coding_agent", "IN ('codex','amp','agy')"),
        ("workers", "default_coding_agent", "IN ('codex','amp','agy')"),
        ("workers", "allowed_coding_agents", "<@ ARRAY['codex','amp','agy']"),
        ("attempts", "coding_agent", "IN ('codex','amp','agy')"),
    )),
    (
        "SELECT 1 FROM attempts WHERE delivery_state='waiting' LIMIT 1",
        (
            "UPDATE attempts SET awaiting_input=TRUE, delivery_state='none' WHERE delivery_state='waiting'",
            ("SELECT console_refresh(flow_id) FROM console_flows"
             " WHERE facts->>'delivery_state'='waiting' AND NOT (facts->>'history_only')::boolean"
             " ORDER BY flow_id"),
        ),
    ),
    (
        ("SELECT 1 WHERE strpos(pg_get_viewdef('console_facts'::regclass), 'a.awaiting_input') = 0"
         " OR strpos(pg_get_viewdef('console_facts'::regclass), quote_literal('awaiting_input')) = 0"
         " OR strpos(pg_get_viewdef('console_facts'::regclass), quote_literal('waiting')) > 0"
         " OR strpos(pg_get_viewdef('console_facts'::regclass), 'effect_failed') = 0"
         " OR strpos(pg_get_viewdef('console_facts'::regclass), quote_literal('verification_error')) = 0"
         " OR strpos(pg_get_viewdef('console_facts'::regclass), 'prerequisite') > 0"
         " OR NOT EXISTS (SELECT 1 FROM pg_trigger WHERE tgrelid='console_flows'::regclass"
         " AND tgname='console_notify_detail' AND tgenabled IN ('O','A'))"),
        (
            CONSOLE_FACTS_VIEW, CONSOLE_REFRESH, CONSOLE_NOTIFY,
            ("SELECT console_refresh(flow_id) FROM console_flows WHERE NOT (facts ? 'effect_failed')"
             " OR facts->>'error_code'='execution_error'"
             " OR (facts->>'action'='unknown' AND facts->>'delivery_state' IN ('none','waiting')"
             " AND NOT (facts->>'history_only')::boolean) ORDER BY flow_id"),
        ),
    ),
    (
        ("SELECT 1 WHERE strpos(pg_get_functiondef('console_worker_changed()'::regprocedure),"
         " 'e.released_at IS NULL') = 0 OR (SELECT count(*) FROM pg_trigger WHERE tgenabled IN ('O','A') AND"
         " ((tgrelid='execution_stops'::regclass AND tgname='console_stop_changed')"
         " OR (tgrelid='flow_executions'::regclass AND tgname='console_binding_released'))) <> 2"),
        (CONSOLE_ENQUEUE, CONSOLE_WORKER_CHANGED, SETTLEMENT_NOTIFY),
    ),
    (
        ("SELECT 1 FROM pg_trigger WHERE tgenabled IN ('O','A') AND"
         " ((tgrelid='jobs'::regclass AND tgname IN ('dispatch_enqueue','dispatch_requeue'))"
         " OR (tgrelid='execution_stops'::regclass AND tgname='dispatch_stop')) HAVING count(*) <> 3"),
        (DISPATCH_NOTIFY,),
    ),
)


def schema_relations(connection: Connection[Row]) -> dict[str, str]:
    return {
        row["relname"]: row["relkind"]
        for row in connection.execute(
            "SELECT relname,relkind FROM pg_class WHERE relnamespace=current_schema()::regnamespace"
        )
    }


def schema_columns(connection: Connection[Row]) -> set[tuple[str, str]]:
    return {
        (r["relname"], r["attname"])
        for r in connection.execute(
            "SELECT c.relname,a.attname FROM pg_class c JOIN pg_attribute a ON c.oid=a.attrelid"
            " WHERE c.relnamespace=current_schema()::regnamespace AND a.attnum>0 AND NOT a.attisdropped"
            " AND c.relkind IN ('r','p')"
        )
    }


def require_worker_key(connection: Connection[Row]) -> None:
    primary = connection.execute(
        "SELECT array_agg(a.attname::text ORDER BY k.ordinality) AS columns"
        " FROM pg_constraint c CROSS JOIN LATERAL unnest(c.conkey) WITH ORDINALITY k(attnum,ordinality)"
        " JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=k.attnum"
        " WHERE c.conrelid='workers'::regclass AND c.contype='p'"
    ).fetchone()
    if primary is None or primary["columns"] != ["worker_id", "workspace"]:
        raise ValueError(
            "expected workers primary key (worker_id, workspace); reconcile worker identities offline"
        )


_WORKER_JOB_INDEXES = {"ux_jobs_active_provision", "ux_jobs_active_skill_sync"}


def _pending_schema_updates(connection: Connection[Row], relations: dict[str, str]) -> list[str]:
    """Validate the v3 baseline before selecting updates for this installation."""
    tables = {name for name, kind in relations.items() if kind in ("r", "p")}
    upgrade_sync = "reconcile_checks" in tables
    if upgrade_sync:
        if "github_sync_state" in relations:
            raise ValueError("conflicting GitHub synchronization tables; inspect offline")
        tables.add("github_sync_state")
    if not (FLOW_TABLES | {"flowtool_schema_version"} <= tables and relations.get("console_facts") == "v"):
        raise ValueError(
            "expected Flow schema v3; inspect the database offline with scripts.migrate_flow_attempts"
        )
    columns = schema_columns(connection)
    if not (_V3_REQUIRED_COLUMNS <= columns
            and connection.execute("SELECT version FROM flowtool_schema_version").fetchall() == [{"version": 3}]):
        raise ValueError(
            "expected Flow schema v3; inspect the database offline with scripts.migrate_flow_attempts"
        )
    if (("jobs", "inference") in columns or ("review_batches", "ask_job_id") not in columns
            or not {("jobs", "budget"), ("jobs", "failure_consumed")} <= columns
            or "ux_jobs_ask_request" not in relations):
        raise ValueError("expected migrated Ask schema; run scripts.migrate_ask offline before startup")
    sync_table = "reconcile_checks" if upgrade_sync else "github_sync_state"
    sync_fields = {"flow_id", "source", "next_at", "last_success_at", "cursor",
                   "failures", "last_error", "scan_incomplete", "hint_version"}
    if not upgrade_sync:
        sync_fields.add("pending")
    if any((sync_table, field) not in columns for field in sync_fields):
        raise ValueError(f"incomplete {sync_table}; inspect offline")
    require_worker_key(connection)
    updates = [ddl for column, ddl in COLUMN_ADDITIONS.items() if column not in columns]
    if not connection.execute(
        "SELECT 1 FROM pg_constraint WHERE conrelid='events'::regclass"
        " AND conname='ck_event_completion' AND convalidated"
    ).fetchone():
        updates.append(WEBHOOK_COMPLETION)
    if not {"ix_webhook_active", "ix_webhook_retention"} <= relations.keys():
        updates.append(WEBHOOK_INDEXES)
    for index in ("ix_webhook_pending", "ix_webhook_order"):
        if index in relations:
            updates.append(f"DROP INDEX IF EXISTS {index}")
    if upgrade_sync:
        updates.append(GITHUB_SYNC_UPGRADE)
    if "scheduling_edges" not in tables or ("scheduling_waits", "recheck_until") not in columns:
        if "scheduling_edges" in tables:
            updates.append(SCHEDULING_EDGE_UPGRADE)
        updates.append(SCHEDULING_SCHEMA)
    if "task_schedules" not in tables:
        updates.append(TASK_SCHEDULES)
    if "notify" not in tables:
        updates.append(NOTIFY_SCHEMA)
    if "result_notifications" in tables:
        updates.append(NOTIFY_UPGRADE)
    if "worker_file_grants" not in tables:
        updates.append(FILE_GRANTS)
    if "pr_merge_writes" not in tables:
        updates.append(MERGE_SCHEMA)
        if "pr_merges" in tables:
            # Keep the no-replay guarantee when upgrading a pre-release Controller.
            updates.append(
                "INSERT INTO pr_merge_writes SELECT repo_id,number,request_id,attempt_id,node_id,"
                "base_ref,base_sha,head_sha,response_sha FROM pr_merges"
                " WHERE state IN ('sending','unknown','verified')"
            )
    if (not {"ix_console_activity_attempt_key", "ux_console_flow_evidence"} <= relations.keys()
            or connection.execute(OBSOLETE_ACTIVITY_INDEXES).fetchone()):
        updates.append(ACTIVITY_INDEXES)
    if not _WORKER_JOB_INDEXES <= relations.keys():
        # Adding target_worker_id and the Attempt history migration already install the constraint.
        if ("jobs", "target_worker_id") in columns and "worker_archive_job_identity" not in relations:
            updates.append(JOB_KIND_CONSTRAINT)
        updates.extend((PROVISION_INDEX, SKILL_SYNC_INDEX))
    if "ix_jobs_flow_kind" not in relations:
        updates.append(JOB_FLOW_KIND_INDEX)
    if ("flows", "priority") not in columns or ("flows", "depends_on") not in columns:
        updates.append(CONSOLE_REFRESH)
    if ("flows", "depends_on") not in columns:
        updates.append("SELECT console_refresh(id) FROM flows WHERE NOT history_only"
                       " AND child_flow_ids IS NOT NULL ORDER BY id")
    if "worker_identities" not in tables:
        updates.append(WORKER_IDENTITIES)
    if "ux_review_batch_job" not in relations:
        updates.append(REVIEW_BATCH_JOB_INDEX)
    if ("flows", "base_branch") not in columns or connection.execute(
        "SELECT 1 FROM pg_attribute WHERE attrelid='flows'::regclass AND attname='base_branch'"
        " AND NOT attisdropped AND NOT attnotnull"
    ).fetchone():
        updates.extend(BASE_BRANCH_UPGRADE)
    if not {("flows", "trace_id"), ("jobs", "trace_id")} <= columns:
        updates.append(TRACE_SCHEMA)
    for probe, ddl in _SCHEMA_PROBES:
        if connection.execute(probe).fetchone():
            updates.extend(ddl)
    return updates


def require_current_schema(connection: Connection[Row], relations: dict[str, str]) -> None:
    if "worker_archive_job_identity" in relations:
        raise ValueError("pending Attempt history upgrade on controller startup")
    if pending := _pending_schema_updates(connection, relations):
        raise ValueError(f"pending schema update: {pending[0]}")


class _WorkflowOwnershipChanged(Exception):
    """Retry discovery after rolling back just the locks taken by lock_workflow."""


def _valid_conninfo(database_url: str) -> bool:
    # libpq looks for the first raw @ before /, allowing ? in userinfo. Only
    # after that @ does ? start the query. A second raw @ in the host can
    # expose a password suffix during DNS resolution and pool retries.
    if re.match(r"postgres(?:ql)?://[^/@]*@[^/?@]*@", database_url):
        return False
    try:
        conninfo_to_dict(database_url)
    except (psycopg.Error, ValueError):
        # Raise in the caller so even __context__ cannot retain libpq's input.
        return False
    return True


class Database:
    """Own database resources independently of the services and repositories using them.

    A transaction yields a separate context bound to one connection; repositories built
    from it share that transaction and reject access after the context exits.
    Use pooled=False for one-shot reads that must handle connection failures synchronously.
    """

    def __init__(
        self,
        database_url: str,
        *,
        pooled: bool = True,
        clock: Callable[[], datetime] = utcnow,
        lease_duration: timedelta = timedelta(seconds=60),
        recovery_grace: timedelta = timedelta(seconds=300),
    ) -> None:
        if not _valid_conninfo(database_url):
            raise ValueError("invalid database connection string") from None
        self.database_url = database_url
        self.listener = ControllerListener(database_url)
        self._clock = clock
        self.lease_duration = lease_duration
        self.recovery_grace = recovery_grace
        self._bound_connection: Connection[Row] | None = None
        self._transaction_closed = False
        self.spans = TransactionSpans()
        self._read_snapshot = False
        self._pool = cast(
            ConnectionPool[Connection[Row]],
            ConnectionPool(
                conninfo=database_url,
                min_size=1,
                max_size=4,
                open=True,
                kwargs={"row_factory": dict_row},
            ),
        ) if pooled else None

    @contextmanager
    def connection(self) -> Iterator[Connection[Row]]:
        """Borrow the transaction's connection, or commit one standalone repository operation."""
        if self._transaction_closed:
            raise RuntimeError("transaction repository used outside its context")
        if self._bound_connection is not None:
            yield self._bound_connection
        elif self._pool is None:
            with psycopg.connect(self.database_url, row_factory=dict_row, connect_timeout=10) as connection:
                yield connection
        else:
            with self._pool.connection() as connection:
                yield connection

    @contextmanager
    def transaction(self) -> Iterator[Database]:
        """Yield an explicitly bound repository; exceptions roll back every operation in the unit.

        Build repositories from the yielded context to share its connection.
        The view shares the pool and configuration, not mutable transaction state with callers.
        No network await belongs inside this context.
        """
        bound = copy(self)
        bound.spans = TransactionSpans()
        committed = healthy = False
        try:
            with self.connection() as connection, connection.transaction():
                bound._bound_connection = connection
                yield bound
                # PostgreSQL treats COMMIT on an aborted transaction as ROLLBACK.
                healthy = connection.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
            committed = healthy
        finally:
            bound._transaction_closed = True
            bound.spans.finish(self.spans if self._bound_connection is not None else None, committed)

    @contextmanager
    def read_snapshot(self) -> Iterator[Database]:
        """Read authorization and paginated projections at one committed database state."""
        if self._read_snapshot:
            yield self
            return
        with self.transaction() as tx, tx.connection() as connection:
            connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            tx._read_snapshot = True
            yield tx

    def _tx_connection(self, reason: str) -> Connection[Row]:
        if self._bound_connection is None:
            raise RuntimeError(reason)
        return self._bound_connection

    def serialize_issue(self, repo: str, issue_number: int | None) -> None:
        """Serialize trigger/retry of the same issue, including creation before a Flow row exists."""
        connection = self._tx_connection("issue lock requires a workflow transaction")
        if issue_number is not None:
            connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
                (f"flowtool:{repo}#{issue_number}",),
            )

    def lock_start_graph(self, repo: str, installation_id: int | None, *, exclusive: bool) -> None:
        """Order cancellation against new edges and resumed waiters before taking row locks."""
        connection = self._tx_connection("start graph lock requires a transaction")
        key = (f"start-graph:{installation_id}:{repo}",)
        if exclusive:
            connection.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))", key)
        else:
            connection.execute("SELECT pg_advisory_xact_lock_shared(hashtextextended(%s, 0))", key)

    def lock_workflow(self, flow_id: int, *, share_flow_id: int | None = None) -> Flow | None:
        """Lock slot owners, then the writable Flow and optional read source in ID order."""
        return self.lock_workflows([flow_id], share_flow_id=share_flow_id).get(flow_id)

    def lock_workflows(self, flow_ids: list[int], *, share_flow_id: int | None = None) -> dict[int, Flow]:
        """Lock all slot owners before any Flow, including when cancellation spans several owners."""
        connection = self._tx_connection("workflow lock requires a transaction")
        # A and B can fork each other. A self-fork only needs the caller's write lock.
        # A distinct read source splits the ordered writes into at most two batches.
        shared = share_flow_id if share_flow_id not in flow_ids else None
        batches = [flow_ids] if shared is None else [
            [key for key in flow_ids if key < shared], [key for key in flow_ids if key > shared],
        ]
        owners = (
            "SELECT worker_id,workspace FROM workers WHERE worker_id IN"
            " (SELECT worker_id FROM flow_executions WHERE flow_id=ANY(%s))"
            " OR current_job_id IN (SELECT id FROM jobs WHERE flow_id=ANY(%s))"
        )
        while True:
            try:
                with connection.transaction():
                    locked = connection.execute(owners + " ORDER BY worker_id,workspace FOR UPDATE",
                                                (flow_ids, flow_ids)).fetchall()
                    flows: dict[int, Flow] = {}
                    for index, batch in enumerate(batches):
                        if index == 1:
                            connection.execute("SELECT id FROM flows WHERE id=%s FOR SHARE", (shared,))
                        if batch:
                            with connection.cursor(row_factory=class_row(Flow)) as cursor:
                                cursor.execute("SELECT * FROM flows WHERE id=ANY(%s) ORDER BY id FOR NO KEY UPDATE",
                                               (batch,))
                                flows.update((flow.id, flow) for flow in cursor)
                    current = connection.execute(owners, (flow_ids, flow_ids)).fetchall()
                    if not {(row["worker_id"], row["workspace"]) for row in current} <= {
                        (row["worker_id"], row["workspace"]) for row in locked
                    }:
                        # A claim can publish a new slot while this statement waits for
                        # the Flow. Release this savepoint's locks instead of taking the
                        # newly discovered worker after the Flow (a lock-order inversion).
                        raise _WorkflowOwnershipChanged
                    return flows
            except _WorkflowOwnershipChanged:
                continue

    def lock_job(self, job_id: int) -> Job | None:
        """Lock a job after its workflow has been locked in the same transaction."""
        connection = self._tx_connection("job lock requires a workflow transaction")
        with connection.cursor(row_factory=class_row(Job)) as cursor:
            return cursor.execute(f"SELECT {JOB_COLUMNS} FROM jobs WHERE id=%s FOR UPDATE", (job_id,)).fetchone()

    def lock_worker(self, worker_id: str) -> None:
        """Keep assignment writers ordered worker -> job/binding, like workflow completion."""
        self._tx_connection("worker lock requires a transaction").execute(
            "SELECT worker_id,workspace FROM workers WHERE worker_id=%s ORDER BY workspace FOR UPDATE",
            (worker_id,),
        ).fetchall()

    def lock_workers(self) -> None:
        """Fence cross-slot selection/recovery before taking any Flow or job lock.

        Inference's local preference compares slots across workers. Lock in the same
        deterministic order as workflow locking, never skip a locked local candidate.
        """
        self._tx_connection("worker lock requires a transaction").execute(
            "SELECT worker_id,workspace FROM workers ORDER BY worker_id,workspace FOR UPDATE"
        ).fetchall()

    def init_db(self) -> None:
        """Apply all schema declarations on bootstrap, or only pending updates on v3."""
        with self.connection() as connection:
            relations = schema_relations(connection)
            if ("worker_archive_job_identity" in relations
                    or ("jobs" in relations and not _WORKER_JOB_INDEXES <= relations.keys())):
                # Serialize jobs constraint upgrades before schema probes take shared locks.
                connection.execute("LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE")
                relations = schema_relations(connection)
            statements = _pending_schema_updates(connection, relations) if relations else SCHEMAS
            if "worker_archive_job_identity" in relations:
                upgrade_attempt_history(connection, relations)
            for schema in statements:
                connection.execute(schema)

    def _query(
        self,
        query: Query,
        params: _Params,
        *,
        many: bool,
        model: type[Any] | None = None,
        row_factory: RowFactory[Any] | None = None,
    ) -> Any:
        with self.connection() as conn:
            factory = row_factory or (class_row(model) if model is not None else None)
            if factory is not None:
                with conn.cursor(row_factory=factory) as cur:
                    executed = cur.execute(query, params)
                    return executed.fetchall() if many else executed.fetchone()
            executed_row = conn.execute(query, params)
            return executed_row.fetchall() if many else executed_row.fetchone()

    @overload
    def one(self, query: Query, params: _Params = ()) -> Row | None: ...
    @overload
    def one[T](self, query: Query, params: _Params = (), *, model: type[T]) -> T | None: ...
    @overload
    def one[T](self, query: Query, params: _Params = (), *, row_factory: RowFactory[T]) -> T | None: ...
    def one(
        self, query: Query, params: _Params = (), *,
        model: type[Any] | None = None, row_factory: RowFactory[Any] | None = None,
    ) -> Any:
        return self._query(query, params, many=False, model=model, row_factory=row_factory)

    @overload
    def all(self, query: Query, params: _Params = ()) -> list[Row]: ...
    @overload
    def all[T](self, query: Query, params: _Params = (), *, model: type[T]) -> list[T]: ...
    @overload
    def all[T](self, query: Query, params: _Params = (), *, row_factory: RowFactory[T]) -> list[T]: ...
    def all(
        self, query: Query, params: _Params = (), *,
        model: type[Any] | None = None, row_factory: RowFactory[Any] | None = None,
    ) -> Any:
        return self._query(query, params, many=True, model=model, row_factory=row_factory)

    def exec(self, query: Query, params: _Params = ()) -> int:
        with self.connection() as conn:
            return conn.execute(query, params).rowcount

    def exists(self, query: Query, params: _Params = ()) -> bool:
        return self.one(query, params) is not None

    def scalar(self, query: Query, params: _Params = ()) -> Any:
        row = self.one(query, params)
        return None if row is None else next(iter(row.values()))

    def now(self) -> datetime:
        return self._clock()

    def close(self) -> None:
        if self._bound_connection is not None:
            raise RuntimeError("only the owning database can close the connection pool")
        if self._pool is not None:
            self._pool.close()


class Repository:
    """Keep one database dependency and preserve a repository's concrete type when binding.

    Use ``repository.using(tx)`` inside ``with database.transaction() as tx``.
    The original repository retains its connection scope after the bound view expires.
    """

    def __init__(self, db: Database) -> None:
        self._db = db

    def using(self, db: Database) -> Self:
        bound = copy(self)
        bound._db = db
        return bound


async def database_ready(database_url: str) -> bool:
    """A bounded, read-only database probe independent of the dispatcher pool."""
    try:
        async with asyncio.timeout(2):
            async with await psycopg.AsyncConnection.connect(database_url, connect_timeout=2) as connection:
                await connection.execute("SET TRANSACTION READ ONLY")
                await connection.execute("SET LOCAL statement_timeout = '1s'")
                await connection.execute("SELECT 1")
        return True
    except (TimeoutError, OSError, psycopg.Error):
        return False


class ControllerListener:
    """Listen for dispatch, job completion, scheduling and console changes on one PostgreSQL session."""

    def __init__(self, database_url: str) -> None:
        self.database_url = database_url
        self.first_listen = asyncio.Event()
        self._scheduling_change = asyncio.Event()
        self._flow_change = asyncio.Event()
        self._job_waiters: dict[asyncio.Event, int] = {}

    def next_scheduling_change(self) -> asyncio.Event:
        if self._scheduling_change.is_set():
            self._scheduling_change = asyncio.Event()
        return self._scheduling_change

    def next_flow_change(self) -> asyncio.Event:
        """Capture before reading a snapshot. Commits and reconnects invalidate it for all readers."""
        if self._flow_change.is_set():
            # Never clear an event held by a reader still processing the previous snapshot.
            self._flow_change = asyncio.Event()
        return self._flow_change

    @contextmanager
    def job_finished(self, job_id: int) -> Iterator[asyncio.Event]:
        event = asyncio.Event()
        self._job_waiters[event] = job_id
        try:
            yield event
        finally:
            del self._job_waiters[event]

    async def run(self, notify_detail: Callable[[int], None], notify_resync: Callable[[], None],
                  wake_workers: Callable[[], None]) -> None:
        """Establish LISTEN before the first snapshot, and invalidate snapshots after a lost session."""
        def notify_flow(flow_id: int | None = None) -> None:
            self._flow_change.set()
            self._scheduling_change.set()
            if flow_id is not None:
                notify_detail(flow_id)
            elif self.first_listen.is_set():
                notify_resync()
            else:
                self.first_listen.set()

        delay = 1
        while True:
            try:
                async with await psycopg.AsyncConnection.connect(self.database_url, autocommit=True) as connection:
                    cursor = await connection.execute("SELECT md5(current_schema())")
                    schema = await cursor.fetchone()
                    if not schema or not schema[0]:
                        raise psycopg.OperationalError("controller schema unavailable")
                    dispatch = f"dispatch_{schema[0]}"
                    job_finished = f"job_finished_{schema[0]}"
                    scheduling = f"scheduling_{schema[0]}"
                    for channel in (dispatch, job_finished, scheduling, f"console_flow_{schema[0]}"):
                        await connection.execute(sql.SQL("LISTEN {}").format(sql.Identifier(channel)))
                    wake_workers()
                    # First connect and reconnect can both race a completion.
                    for event in self._job_waiters:
                        event.set()
                    notify_flow()
                    delay = 1
                    async for notice in connection.notifies():
                        if notice.channel in (scheduling, dispatch, job_finished):
                            self._scheduling_change.set()
                        if notice.channel == scheduling:
                            continue
                        if notice.channel == dispatch:
                            wake_workers()
                            continue
                        try:
                            identifier = int(notice.payload)
                        except ValueError:
                            continue
                        if notice.channel == job_finished:
                            for event, job_id in self._job_waiters.items():
                                if job_id == identifier:
                                    event.set()
                        elif identifier > 0:
                            notify_flow(identifier)
            except (psycopg.Error, OSError) as error:
                logger.warning("Controller LISTEN failed ({}); retrying in {} seconds", type(error).__name__, delay)
            else:
                logger.warning("Controller LISTEN reached EOF; retrying in {} seconds", delay)
            await asyncio.sleep(delay)
            delay = min(30, delay * 2)
