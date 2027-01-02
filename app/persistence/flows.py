"""Flow, Attempt, delivery, and execution-binding lifecycle persistence."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from psycopg.rows import kwargs_row
from pydantic import BaseModel

from app.contracts.protocol.execution import Succeeded, WorkspaceInitResult
from app.contracts.receipts import decode_result_inbox
from app.contracts.turn import TurnContext
from app.domain.branches import flow_base_branch
from app.domain.flow_policy import (
    LEDGER_COLUMNS,
    FlowEvent,
    FlowTrigger,
    decide_flow_state,
    fact_kind,
    replay_flow,
    task_digest,
)
from app.domain.models import (
    ArchiveReason,
    Attempt,
    CodingBackend,
    DeliveryState,
    Flow,
    FlowDelivery,
    FlowExecution,
    FlowPriority,
    FlowState,
    Job,
)
from app.domain.prerequisites import UpstreamEvidence
from app.domain.tracing import new_trace_id
from app.github import PullRequestMerge
from app.persistence.activity import ActivityStore
from app.persistence.attempt_archives import AttemptArchiveStore
from app.persistence.database import JOB_COLUMNS, Database, Repository, required
from app.persistence.results import RESOURCE_JOB_SQL, UNCONFIRMED_EFFECT_SQL

_VERIFY_BATCH_SIZE = 500
_DELIVERY_FIELDS = ",".join(
    f"delivery_{name}" for name in FlowDelivery.model_fields if name not in ("flow_id", "attempt_id")
)
_DELIVERY_COLUMNS = f"id,flow_id,{_DELIVERY_FIELDS}"
_ATTEMPT_COLUMNS = ",".join(name for name in Attempt.model_fields if name != "delivery") + "," + _DELIVERY_FIELDS
_SELECTED_DELIVERY_COLUMNS = ",".join(f"a.{name}" for name in _DELIVERY_COLUMNS.split(","))
_EXECUTION_FIELDS = "flow_id,worker_id,workspace,generation,bound_at,released_at"


class FlowListItem(BaseModel):
    """Admin listing fields from one Flow and its selected Attempt."""

    id: int
    repo: str
    issue_number: int | None
    state: FlowState
    history_only: bool
    revision_cycles: int
    pr_number: int | None


@dataclass(frozen=True)
class FlowListPage:
    """Newest first. Pass next_before_id back with the same filter until it is None."""

    items: list[FlowListItem]
    next_before_id: int | None


@dataclass(frozen=True)
class FlowReadScope:
    """Trusted Flow visibility for both board queries and direct history reads."""

    installation_id: int
    repo: str
    target_flow_ids: tuple[int, ...] = ()

    predicate = "installation_id=%s AND (lower(repo)=%s OR id=ANY(%s::bigint[]))"

    @property
    def params(self) -> tuple[int, str, list[int]]:
        """Use the same canonical scope for SQL and pagination identity."""
        return self.installation_id, self.repo.lower(), sorted(set(self.target_flow_ids))


def _delivery_row(**row: Any) -> FlowDelivery | None:
    if row["delivery_branch"] is None:
        return None
    return FlowDelivery(
        flow_id=row["flow_id"], attempt_id=row["id"],
        **{key.removeprefix("delivery_"): value for key, value in row.items() if key.startswith("delivery_")},
    )


def _attempt_row(**row: Any) -> Attempt:
    return Attempt.model_validate({**row, "delivery": _delivery_row(**row)})


_ATTEMPT_ROW = kwargs_row(_attempt_row)
_DELIVERY_ROW = kwargs_row(_delivery_row)


class AttemptStore(Repository):
    """Persist attempts, turn progress, and delivery state."""

    def create(
        self, flow_id: int, *, coding_agent: CodingBackend | None, created_at: datetime, coding_model: str | None = None,
    ) -> Attempt:
        """Insert the Attempt in the transaction that selects it on the Flow."""
        if self._db._bound_connection is None:
            raise RuntimeError("Attempt creation requires a workflow transaction")
        return required(self._db.one(
            "INSERT INTO attempts(flow_id,coding_agent,coding_model,created_at,updated_at)"
            f" VALUES (%s,%s,%s,%s,%s) RETURNING {_ATTEMPT_COLUMNS}",
            (flow_id, coding_agent, coding_model, created_at, created_at), row_factory=_ATTEMPT_ROW,
        ))

    def get_attempt(self, attempt_id: int) -> Attempt | None:
        return self._db.one(f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE id=%s", (attempt_id,), row_factory=_ATTEMPT_ROW)

    def get_current_attempt(self, flow: Flow) -> Attempt:
        """Load the Attempt selected by this Flow snapshot, not a later replacement."""
        return required(self.get_attempt(flow.required_attempt_id))

    def list_attempts(self, flow_id: int) -> list[Attempt]:
        return self._db.all(
            f"SELECT {_ATTEMPT_COLUMNS} FROM attempts WHERE flow_id=%s ORDER BY created_at,id",
            (flow_id,), row_factory=_ATTEMPT_ROW,
        )

    def attempt_worker(self, attempt_id: int) -> str | None:
        """Resolve the Attempt owner, falling back to the worker that initialized its workspace."""
        return self._db.scalar(
            "SELECT assigned_worker_id FROM jobs WHERE attempt_id=%s AND kind IN ('initial','coding','revision')"
            " AND assigned_worker_id IS NOT NULL ORDER BY (kind='initial'), id DESC LIMIT 1", (attempt_id,),
        )

    def initial_sha(self, attempt_id: int, execution: FlowExecution) -> str | None:
        """Only a verified initialization receipt can pin a fork's starting commit."""
        job = self._db.one(
            f"SELECT {JOB_COLUMNS} FROM jobs WHERE attempt_id=%s AND kind='initial' AND state='done'"
            " AND assigned_worker_id=%s AND workspace=%s AND generation=%s ORDER BY id DESC LIMIT 1",
            (attempt_id, execution.worker_id, execution.workspace, execution.generation), model=Job,
        )
        if job is None:
            return None
        if job.result_payload is None or job.result_digest is None:
            raise ValueError("missing initialization receipt")
        terminal = decode_result_inbox(
            job.result_payload, job_id=job.id, assignment_token=job.assignment_token, result_digest=job.result_digest,
        ).terminal
        if isinstance(terminal, Succeeded) and isinstance(terminal.result, WorkspaceInitResult):
            return terminal.result.base_sha
        raise ValueError("invalid initialization receipt")

    def update_attempt(self, attempt: Attempt) -> None:
        """Update turn progress independently of any concurrent delivery changes."""
        attempt.updated_at = self._db.now()
        self._db.exec(
            "UPDATE attempts SET revision_cycles=%s,"
            " awaiting_input=%s,finish_job_id=%s,last_revision_summary=%s,"
            " updated_at=%s WHERE id=%s",
            (attempt.revision_cycles, attempt.awaiting_input, attempt.finish_job_id if attempt.awaiting_input else None,
             attempt.last_revision_summary, attempt.updated_at, attempt.id),
        )

    def clear_finish(self, attempt_id: int) -> None:
        """Accepted inputs supersede the displayed finish even before queue activation."""
        self._db.exec(
            "UPDATE attempts SET finish_job_id=NULL WHERE id=%s AND finish_job_id IS NOT NULL", (attempt_id,),
        )

    def bind_delivery(self, attempt_id: int, branch: str, *, base_branch: str | None = None) -> FlowDelivery:
        """Bind a branch once. Coding preparation may supply the base after the attempt is opened."""
        now = self._db.now()
        delivery = self._db.one(
            "UPDATE attempts SET delivery_branch=%s,delivery_base_branch=%s,"
            " delivery_state=COALESCE(delivery_state,%s),delivery_version=COALESCE(delivery_version,0),"
            " delivery_created_at=COALESCE(delivery_created_at,%s),delivery_updated_at=%s"
            " WHERE id=%s AND (delivery_branch IS NULL OR"
            " (delivery_branch=%s AND delivery_base_branch IS NULL AND %s::text IS NOT NULL))"
            f" RETURNING {_DELIVERY_COLUMNS}",
            (branch, base_branch, DeliveryState.NONE, now, now, attempt_id, branch, base_branch),
            row_factory=_DELIVERY_ROW,
        ) or required(self._db.one(f"SELECT {_DELIVERY_COLUMNS} FROM attempts WHERE id=%s", (attempt_id,), row_factory=_DELIVERY_ROW))
        if delivery.branch != branch:
            raise ValueError(f"attempt {attempt_id} is already bound to branch {delivery.branch}")
        return delivery

    def get_delivery(self, flow_id: int) -> FlowDelivery | None:
        """Read only the selected attempt's delivery, including while archived."""
        return self._db.one(
            f"SELECT {_DELIVERY_COLUMNS} FROM attempts WHERE delivery_branch IS NOT NULL"
            " AND id=(SELECT current_attempt_id FROM flows WHERE id=%s)", (flow_id,),
            row_factory=_DELIVERY_ROW,
        )

    def selected_deliveries(self, ids: list[int]) -> dict[int, FlowDelivery]:
        rows = self._db.all(
            f"SELECT {_SELECTED_DELIVERY_COLUMNS} FROM attempts a JOIN flows f ON f.current_attempt_id=a.id"
            " WHERE f.id=ANY(%s) AND a.delivery_branch IS NOT NULL",
            (ids,), row_factory=_DELIVERY_ROW,
        )
        return {d.flow_id: d for d in rows if d is not None}

    def get_delivery_by_pr(self, repo: str, pr_number: int) -> FlowDelivery | None:
        """Find the original delivery even if the flow has since selected a new attempt."""
        rows = self._db.all(
            f"SELECT {_DELIVERY_COLUMNS} FROM attempts WHERE delivery_pr_number=%s AND delivery_branch IS NOT NULL"
            " AND flow_id IN (SELECT id FROM flows WHERE NOT history_only AND lower(repo)=lower(%s)) LIMIT 2",
            (pr_number, repo), row_factory=_DELIVERY_ROW,
        )
        if len(rows) > 1:
            raise ValueError(f"multiple attempts claim PR {repo}#{pr_number}")
        return rows[0] if rows else None

    def branch_owners(self, repo: str, branch: str) -> list[Flow]:
        """Two matches suffice to rule out unique ownership."""
        return self._db.all(
            "SELECT f.* FROM flows f JOIN attempts a ON a.id=f.current_attempt_id AND a.flow_id=f.id"
            " WHERE lower(f.repo)=lower(%s) AND a.delivery_branch=%s AND NOT f.history_only"
            " AND f.archive_reason IS NULL AND f.state NOT IN ('archived','finalizing') LIMIT 2",
            (repo, branch), model=Flow,
        )

    def update_delivery(self, delivery: FlowDelivery) -> None:
        delivery.updated_at = self._db.now()
        updated = self._db.exec(
            "UPDATE attempts SET delivery_base_branch=%s,delivery_state=%s,"
            " delivery_pr_number=%s,delivery_url=%s,delivery_head_sha=%s,delivery_title=%s,delivery_body=%s,"
            " delivery_review_recipients=%s,delivery_merged_at=%s,delivery_merge_commit_sha=%s,delivery_version=%s,delivery_updated_at=%s"
            " WHERE id=%s AND flow_id=%s AND delivery_branch=%s",
            (delivery.base_branch, delivery.state, delivery.pr_number, delivery.url, delivery.head_sha,
             delivery.title, delivery.body, delivery.review_recipients, delivery.merged_at, delivery.merge_commit_sha, delivery.version,
             delivery.updated_at, delivery.attempt_id, delivery.flow_id, delivery.branch),
        )
        if updated != 1:
            raise ValueError("delivery does not belong to this attempt")


@dataclass(frozen=True)
class LockedFlow:
    """Fresh workflow facts and the transaction that owns their worker/Flow locks."""

    database: Database
    flow: Flow | None

    def matches(self, *, attempt_id: int | None) -> bool:
        """Compare exact ownership; a None attempt is not a wildcard."""
        return (self.flow is not None and not self.flow.history_only and attempt_id is not None
                and self.flow.current_attempt_id == attempt_id)


class FlowQuotaError(Exception):
    """An admission refusal safe to report to the caller without automatic retry."""


class FlowQuotaIsolationError(FlowQuotaError):
    def __init__(self) -> None:
        super().__init__("flow_quota_requires_read_committed")


class FlowQuotaExceeded(FlowQuotaError):
    def __init__(self) -> None:
        super().__init__("flow_quota_exceeded")


class InvalidDependency(ValueError):
    """Do not disclose whether an inaccessible target exists."""


_UNARCHIVED_FLOWS = "FROM flows WHERE state <> 'archived'"
_READ_COMMITTED = "current_setting('transaction_isolation') = 'read committed'"


# Admission is permanent across Attempts, even if the first INITIAL was cancelled.
AWAITING_START_SQL = (
    "cardinality(f.depends_on)>0 AND NOT EXISTS"
    " (SELECT FROM jobs j WHERE j.flow_id=f.id AND j.kind='initial')"
)
_ACTIVE_START = (
    "f.state='queued' AND NOT f.history_only"
    f" AND f.archive_reason IS NULL AND f.current_attempt_id IS NOT NULL AND {AWAITING_START_SQL}"
)


class FlowStore(Repository):
    """Flow lifecycle and execution-binding facts using the current database transaction."""

    @contextmanager
    def locked(self, flow_id: int) -> Iterator[LockedFlow]:
        """Read after acquiring worker then Flow locks; callers may subsequently lock jobs."""
        with self._db.transaction() as tx:
            yield LockedFlow(tx, tx.lock_workflow(flow_id))

    def quota(self) -> tuple[int, int]:
        """Report exact usage even if the current limit is below existing usage."""
        row = required(self._db.one(
            f"SELECT max_unarchived_flows, (SELECT count(*) {_UNARCHIVED_FLOWS}) AS used"
            " FROM runtime_settings WHERE id=1",
        ))
        return row["used"], row["max_unarchived_flows"]

    def set_quota(self, limit: int) -> None:
        """Change future admissions without modifying existing Flows."""
        required(self._db.one(
            "UPDATE runtime_settings SET max_unarchived_flows=%s WHERE id=1 RETURNING id", (limit,),
        ))

    def require_flow_capacity(self) -> None:
        """Serialize all admissions until the outer create or resume transaction commits."""
        if self._db._bound_connection is None:
            raise RuntimeError("flow admission requires a workflow transaction")
        # Never lock a changed settings row with a stale snapshot: PostgreSQL would
        # raise a serialization failure before we could report the configuration error.
        row = self._db.one(
            "SELECT (SELECT max_unarchived_flows FROM runtime_settings WHERE id=1 FOR UPDATE) AS capacity"
            f" WHERE {_READ_COMMITTED}",
        )
        if row is None:
            raise FlowQuotaIsolationError()
        limit = required(row["capacity"])
        # A new statement sees admissions committed while waiting. Only the Nth match matters.
        if self._db.exists(f"SELECT 1 {_UNARCHIVED_FLOWS} LIMIT 1 OFFSET %s", (limit - 1,)):
            raise FlowQuotaExceeded()

    def check_flow_capacity(self) -> None:
        """Read-only preflight for expensive work. Never reserves a slot."""
        row = required(self._db.one(
            f"SELECT {_READ_COMMITTED} AS compatible,"
            f" EXISTS (SELECT 1 {_UNARCHIVED_FLOWS} OFFSET (max_unarchived_flows - 1)) AS full"
            " FROM runtime_settings WHERE id=1",
        ))
        if not row["compatible"]:
            raise FlowQuotaIsolationError()
        if row["full"]:
            raise FlowQuotaExceeded()

    def create_flow(
        self, repo: str, issue_number: int | None, installation_id: int | None,
        *, task_content: str | None = None, coding_agent: CodingBackend | None = None,
    ) -> Flow:
        """Create a Flow and its first Attempt without scheduling work."""
        with self._db.transaction() as tx:
            tx.serialize_issue(repo, issue_number)
            flows = self.using(tx)
            flow = flows.insert_flow(repo, issue_number, installation_id, task_content=task_content)
            attempt = AttemptStore(tx).create(flow.id, coding_agent=coding_agent, created_at=flow.created_at)
            return flows.select_attempt(flow, attempt)

    def insert_flow(
        self, repo: str, issue_number: int | None, installation_id: int | None, *, task_content: str | None,
        base_branch: str | None = None, depends_on: list[int] | None = None,
        priority: FlowPriority | None = None,
    ) -> Flow:
        """Insert in the caller's Issue reservation; select the first Attempt before commit."""
        if self._db._bound_connection is None:
            raise RuntimeError("flow creation requires a workflow transaction")
        if (issue_number is None) == (task_content is None):
            raise ValueError("provide exactly one of issue_number and task_content")
        ids = depends_on or []
        if ids:
            if any(type(key) is not int or not 0 < key < 2**63 for key in ids):
                raise InvalidDependency()
            # Each existing target counts once, so duplicates and future/self IDs also fail.
            count = self._db.scalar(
                "SELECT count(*) FROM flows WHERE id=ANY(%s::bigint[]) AND repo=%s AND installation_id=%s"
                " AND NOT history_only AND current_attempt_id IS NOT NULL", (ids, repo, installation_id),
            )
            if count != len(ids):
                raise InvalidDependency()
        self.require_flow_capacity()
        now = self._db.now()
        return required(self._db.one(
            "INSERT INTO flows(trace_id, repo, issue_number, installation_id, task_content, base_branch, state,"
            " created_at, updated_at, depends_on, priority) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *",
            (new_trace_id(), repo, issue_number, installation_id, task_content, flow_base_branch(base_branch),
             decide_flow_state(None, FlowEvent.CREATED, archive_reason=None), now, now, [str(key) for key in ids], priority),
            model=Flow,
        ))

    def classify(self, flow_id: int, priority: FlowPriority) -> None:
        """A later assessment must never replace a verified or inherited value."""
        self._db.exec("UPDATE flows SET priority=%s WHERE id=%s AND priority IS NULL", (priority, flow_id))

    def record_first_binding(self, flow_id: int, priority: FlowPriority, missed: list[int]) -> None:
        """Account for one committed first claim while its competitors are locked."""
        self._db.exec(
            "UPDATE flows SET scheduling_misses=0,priority=coalesce(priority,%s) WHERE id=%s",
            (priority, flow_id),
        )
        if missed:
            self._db.exec("UPDATE flows SET scheduling_misses=scheduling_misses+1 WHERE id=ANY(%s)", (missed,))

    def select_attempt(self, flow: Flow, attempt: Attempt, *, turn: TurnContext | None = None) -> Flow:
        """Select the new Attempt and append its creation or reopen fact under the same lock."""
        if self._db._bound_connection is None:
            raise RuntimeError("Attempt selection requires a workflow transaction")
        if flow.history_only or attempt.flow_id != flow.id:
            raise ValueError("Attempt does not belong to a writable Flow")
        first = flow.current_attempt_id is None
        event = FlowEvent.CREATED if first else FlowEvent.ATTEMPT_STARTED
        state = decide_flow_state(None if first else flow.state, event, archive_reason=flow.archive_reason)
        selected = self._db.one(
            "UPDATE flows SET current_attempt_id=%s,state=%s,archive_reason=NULL,archive_summary=NULL,"
            " archived_at=NULL,updated_at=%s WHERE id=%s AND state=%s"
            " AND current_attempt_id IS NOT DISTINCT FROM %s RETURNING *",
            (attempt.id, state, attempt.created_at, flow.id, flow.state, flow.current_attempt_id),
            model=Flow,
        )
        if selected is None:
            raise ValueError("Flow state or Attempt is no longer current")
        if first:
            ActivityStore(self._db).append_flow(
                flow.id, attempt.id, fact_kind(event), occurred_at=flow.created_at,
                turn=turn, trigger="create",
                metadata={"repo": flow.repo, "issue_number": flow.issue_number,
                          "installation_id": flow.installation_id, "task_digest": task_digest(flow.task_content)},
            )
        else:
            self._record(selected, event, "resume")
        self.select_owner(selected)
        return selected

    def get_flow(self, flow_id: int, *, read_scope: FlowReadScope | None = None) -> Flow | None:
        """Treat out-of-scope IDs like absent rows for scoped readers."""
        if read_scope is not None:
            return self._db.one(
                f"SELECT * FROM flows WHERE id=%s AND {read_scope.predicate}",
                (flow_id, *read_scope.params), model=Flow,
            )
        return self._db.one("SELECT * FROM flows WHERE id=%s", (flow_id,), model=Flow)

    def set_child_flow_ids(self, flow_id: int, child_flow_ids: list[int]) -> Flow:
        """Replace child links in order, checking references since arrays cannot have foreign keys."""
        flow = self._db.one(
            "UPDATE flows SET child_flow_ids=%s WHERE id=%s AND NOT history_only AND NOT EXISTS ("
            " SELECT FROM unnest(%s::bigint[]) AS child(id)"
            " WHERE NOT EXISTS (SELECT FROM flows f WHERE f.id=child.id)) RETURNING *",
            (child_flow_ids, flow_id, child_flow_ids), model=Flow,
        )
        if flow is None:
            raise ValueError("Unknown Flow or read-only parent")
        return flow

    def tracked_issues(self, repo: str, numbers: tuple[int, ...]) -> set[int]:
        """Periodic repair must never restart a previously handled Issue, even after archive."""
        return {row["issue_number"] for row in self._db.all(
            "SELECT issue_number FROM flows WHERE repo=%s AND issue_number=ANY(%s)",
            (repo, list(numbers)),
        )}

    def get_active_flow(self, repo: str, issue_number: int | None) -> Flow | None:
        if issue_number is None:
            return None
        return self._db.one(
            "SELECT * FROM flows WHERE repo=%s AND issue_number=%s AND state<>'archived'"
            " ORDER BY id DESC LIMIT 1", (repo, issue_number), model=Flow,
        )

    def get_flow_by_pr(self, repo: str, pr_number: int) -> Flow | None:
        return self._db.one(
            "SELECT f.* FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            " WHERE NOT f.history_only AND f.repo=%s AND a.delivery_pr_number=%s ORDER BY f.id DESC LIMIT 1",
            (repo, pr_number), model=Flow,
        )

    def transition(
        self, flow: Flow, event: FlowEvent, *, now: datetime | None = None,
        trigger: FlowTrigger | None = None,
    ) -> Flow:
        """Apply an event to fresh, prelocked facts without acquiring locks out of order.

        Use ``with flows.locked(id)`` for an ordinary operation. Allocation and
        bulk recovery supply their already-locked snapshots instead. A same-state
        decision still writes, while a guarded no-op leaves timestamps untouched.
        Every write appends its ledger fact in the same transaction.
        """
        if self._db._bound_connection is None:
            raise RuntimeError("Flow transition requires a workflow transaction")
        if flow.history_only:
            raise ValueError("flow_read_only")
        if event is FlowEvent.ATTEMPT_STARTED:
            raise ValueError("starting an Attempt requires selecting the new Attempt")
        state = decide_flow_state(flow.state, event, archive_reason=flow.archive_reason)
        if state is None:
            return flow
        now = now if now is not None else self._db.now()
        if (state is FlowState.ARCHIVED
                and ActivityStore(self._db).archived(flow.id, flow.required_attempt_id) is None):
            raise ValueError("archive requires settled activity evidence")
        updated = self._db.exec(
            "UPDATE flows SET state=%s,archive_reason=%s,archive_summary=%s,"
            " archived_at=%s,updated_at=%s WHERE id=%s AND current_attempt_id=%s AND state=%s",
            (state, flow.archive_reason, flow.archive_summary, flow.archived_at,
             now, flow.id, flow.current_attempt_id, flow.state),
        )
        if updated != 1:
            raise ValueError("Flow state or Attempt is no longer current")
        flow.state, flow.updated_at = state, now
        # archive_attempt already appended the archive evidence that records archival.
        if event is not FlowEvent.ATTEMPT_ARCHIVED:
            self._record(flow, event, trigger)
        return flow

    def _record(self, flow: Flow, event: FlowEvent, trigger: FlowTrigger | None) -> None:
        """Append the ledger fact for a transition just written to ``flow``."""
        ActivityStore(self._db).append_flow(
            flow.id, flow.required_attempt_id, fact_kind(event), occurred_at=flow.updated_at, trigger=trigger,
            metadata={
                "state": flow.state.value,
                "archive_reason": flow.archive_reason.value if flow.archive_reason else None,
                "archive_summary": flow.archive_summary,
            },
        )

    def set_title_job(self, flow_id: int, job_id: int) -> None:
        """Point the Flow at the Ask preparation job whose result may set its title."""
        self._db.exec("UPDATE flows SET title_job_id=%s WHERE id=%s", (job_id, flow_id))

    def set_title(self, flow_id: int, job_id: int, title: str) -> None:
        """Record a naming result only while that job is still the Flow's naming job."""
        attempt_id = self._db.scalar(
            "UPDATE flows SET title=%s WHERE id=%s AND title_job_id=%s"
            " AND EXISTS (SELECT 1 FROM jobs WHERE jobs.id=flows.title_job_id"
            " AND jobs.attempt_id=flows.current_attempt_id) RETURNING current_attempt_id",
            (title, flow_id, job_id),
        )
        if attempt_id is not None:
            ActivityStore(self._db).append_flow(
                flow_id, attempt_id, "titled", occurred_at=self._db.now(),
                metadata={"title": title, "job_id": job_id},
            )

    def verify(self, flow_id: int) -> dict[str, tuple[object, object]] | None:
        """Compare a ledger replay with the stored row as ``column: (replayed, stored)``.

        None means the frozen source ledger was checked at cutover, not replayed here.
        Raises ValueError for an unknown Flow or a ledger that cannot be replayed.
        """
        with self._db.transaction() as tx:
            # Every ledger writer holds this row lock, so the facts match the row.
            stored = tx.one("SELECT * FROM flows WHERE id=%s FOR SHARE", (flow_id,), model=Flow)
            if stored is None:
                raise ValueError(f"Flow {flow_id} does not exist")
            if stored.history_only:
                return None
            replayed = replay_flow(
                flow_id, ActivityStore(tx).versioned_flow_facts(flow_id),
                task_content=stored.task_content, trace_id=stored.trace_id,
            )
        return self.ledger_differences(replayed, stored)

    @staticmethod
    def ledger_differences(replayed: Flow, stored: Flow) -> dict[str, tuple[object, object]]:
        """Compare only columns owned by the ledger, under the caller's consistent read."""
        return {
            column: (getattr(replayed, column), getattr(stored, column))
            for column in LEDGER_COLUMNS
            if getattr(replayed, column) != getattr(stored, column)
        }

    def list_flows(
        self, *, active_only: bool = False, limit: int = 50, before_id: int | None = None,
    ) -> FlowListPage:
        """Read one live page, excluding the previous page's last displayed ID."""
        if not 1 <= limit <= 200:
            raise ValueError("limit must be between 1 and 200")
        if before_id is not None and not 0 < before_id < 2**63:
            raise ValueError("before_id must be a positive bigint")

        active = " AND f.state <> 'archived'" if active_only else ""
        before = " AND f.id < %s" if before_id is not None else ""
        params = (before_id, limit + 1) if before_id is not None else (limit + 1,)
        # A missing selected Attempt must fail validation on revision_cycles, never
        # silently drop a Flow or substitute another Attempt's delivery.
        rows = self._db.all(
            "SELECT f.id, f.repo, f.issue_number, f.state, f.history_only, a.revision_cycles,"
            " CASE WHEN a.delivery_branch IS NOT NULL THEN a.delivery_pr_number END AS pr_number"
            " FROM flows f LEFT JOIN attempts a ON a.id=f.current_attempt_id AND a.flow_id=f.id"
            f" WHERE TRUE{active}{before} ORDER BY f.id DESC LIMIT %s",
            params, model=FlowListItem,
        )
        if len(rows) > limit:
            rows.pop()
            return FlowListPage(rows, rows[-1].id)
        return FlowListPage(rows, None)

    def iter_flow_ids(self) -> Iterator[int]:
        """Enumerate IDs in ascending batches up to the initial maximum for full verification."""
        bounds = required(self._db.one("SELECT min(id) AS first, max(id) AS last FROM flows"))
        first, last = bounds["first"], bounds["last"]
        while first is not None and first <= last:
            rows = self._db.all(
                "SELECT id FROM flows WHERE id BETWEEN %s AND %s ORDER BY id LIMIT %s",
                (first, last, _VERIFY_BATCH_SIZE),
            )
            if not rows:
                break
            for row in rows:
                yield row["id"]
            first = rows[-1]["id"] + 1

    def is_issue_owner(self, flow: Flow) -> bool:
        """Only the selected Flow may change the Issue's status labels."""
        return self._db.exists(
            "SELECT 1 FROM flows WHERE repo=%s AND issue_number=%s AND id=%s AND is_issue_owner",
            (flow.repo, flow.issue_number, flow.id),
        )

    def select_owner(self, flow: Flow) -> None:
        """Creation/resume alone select the Issue's display owner, including after archive."""
        if flow.issue_number is None:
            return
        with self._db.connection() as connection:
            connection.execute(
                "UPDATE flows SET is_issue_owner=FALSE WHERE repo=%s AND issue_number=%s"
                " AND is_issue_owner AND id<>%s",
                (flow.repo, flow.issue_number, flow.id),
            )
            connection.execute("UPDATE flows SET is_issue_owner=TRUE WHERE id=%s AND NOT is_issue_owner", (flow.id,))

    def get_flow_execution(self, flow_id: int) -> FlowExecution | None:
        return self._db.one(
            f"SELECT {_EXECUTION_FIELDS} FROM flow_executions WHERE flow_id=%s",
            (flow_id,), model=FlowExecution,
        )

    def get_worker_executions(self, worker_id: str) -> list[FlowExecution]:
        return self._db.all(
            f"SELECT {_EXECUTION_FIELDS} FROM flow_executions WHERE worker_id=%s AND released_at IS NULL ORDER BY workspace",
            (worker_id,), model=FlowExecution,
        )

    def release_flow_execution(self, flow_id: int) -> bool:
        """Release a settled Flow and advance the controller-owned generation atomically."""
        now = self._db.now()
        with self._db.transaction() as tx:
            tx.lock_workflow(flow_id)
            released = tx.exec(
                "UPDATE flow_executions SET released_at=%s"
                " WHERE flow_id=%s AND released_at IS NULL"
                " AND EXISTS (SELECT 1 FROM workers w WHERE w.worker_id=flow_executions.worker_id"
                " AND w.workspace=flow_executions.workspace AND w.generation=flow_executions.generation"
                " AND w.current_job_id IS NULL)"
                " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.flow_id=flow_executions.flow_id"
                " AND s.binding_at=flow_executions.bound_at AND s.state!='confirmed')"
                " AND NOT EXISTS (SELECT 1 FROM jobs j JOIN flows f ON f.id=j.flow_id"
                " WHERE j.flow_id=flow_executions.flow_id"
                f" AND j.attempt_id=f.current_attempt_id AND j.budget IS NULL AND {RESOURCE_JOB_SQL}"
                " AND (j.state='running'"
                " OR (j.result_received_at IS NOT NULL AND j.result_applied_at IS NULL)"
                " OR ((j.started_at IS NOT NULL OR j.dispatch_authorized_at IS NOT NULL)"
                " AND j.result_received_at IS NULL AND NOT EXISTS (SELECT 1 FROM execution_stops s"
                " WHERE s.job_id=j.id AND s.assignment_token=j.assignment_token AND s.state='confirmed'))))"
                " AND NOT EXISTS (SELECT 1 FROM result_effects e JOIN jobs j ON j.id=e.job_id"
                " JOIN flows f ON f.id=j.flow_id WHERE j.flow_id=flow_executions.flow_id"
                f" AND j.attempt_id=f.current_attempt_id AND {RESOURCE_JOB_SQL} AND {UNCONFIRMED_EFFECT_SQL})",
                (now, flow_id),
            )
            if released == 1 and tx.exec(
                "UPDATE workers w SET generation=w.generation+1"
                " FROM flow_executions e WHERE e.flow_id=%s AND w.worker_id=e.worker_id"
                " AND w.workspace=e.workspace AND w.generation=e.generation",
                (flow_id,),
            ) != 1:
                raise ValueError("Flow release lost its locked workspace generation")
        return released == 1

    def try_archive(self, flow_id: int) -> Flow | None:
        """Return the archived Flow (including prior archival), or None while still open.

        Business archival is independent of the original Worker's cleanup.
        Its stop/result callbacks still release that binding through the controller's
        fenced generation update. Call after result/stop markers, never before them.
        """
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(flow_id)
            if flow is not None and flow.state is FlowState.ARCHIVED:
                FlowStore(tx).release_flow_execution(flow_id)
                return flow
            if flow is None or flow.state is not FlowState.FINALIZING or flow.archive_reason is None:
                return None
            delivery = AttemptStore(tx).get_delivery(flow_id)
            # A server-side PR creation may already have succeeded without a receipt.
            # Settle that business outcome before freezing its PR identity in the ledger.
            if (delivery is not None and delivery.state is DeliveryState.OPENING and delivery.pr_number is None
                    and tx.exists(
                        "SELECT 1 FROM result_effects e JOIN jobs j ON j.id=e.job_id"
                        f" WHERE j.attempt_id=%s AND e.payload->>'kind'='pull_request' AND {UNCONFIRMED_EFFECT_SQL} LIMIT 1",
                        (flow.current_attempt_id,),
                    )):
                return None
            if delivery is not None and delivery.state is DeliveryState.MERGED:
                if flow.archive_reason is not ArchiveReason.SUCCEEDED:
                    return None
            elif flow.archive_reason is ArchiveReason.SUCCEEDED and (
                not (flow.archive_summary or "").strip()
                or (delivery is not None and delivery.pr_number is not None)
            ):
                return None
            FlowStore(tx).archive_attempt(flow, delivery)
            return flow

    def archive_attempt(self, flow: Flow, delivery: FlowDelivery | None) -> None:
        """Commit an already-proved business conclusion under the caller's workflow lock.

        The immutable activity and terminal projection share the transaction. The
        caller decides eligibility; this write does not claim that cleanup finished.
        """
        if self._db._bound_connection is None:
            raise RuntimeError("archive requires a workflow transaction")
        if flow.archive_reason is None:
            raise ValueError("archive requires a business conclusion")
        if delivery is not None and delivery.attempt_id != flow.required_attempt_id:
            raise ValueError("cannot archive with another Attempt's delivery")
        flow.archived_at = self._db.now()
        ActivityStore(self._db).append_flow(
            flow.id, flow.required_attempt_id, "archive", occurred_at=flow.archived_at, trigger="archive",
            metadata={
                "repo": flow.repo,
                "pr_number": delivery.pr_number if delivery else None,
                "archive_reason": flow.archive_reason.value,
                "archive_summary": flow.archive_summary,
                "merged_at": delivery.merged_at.isoformat()
                if delivery and delivery.merged_at else None,
                "merge_commit_sha": delivery.merge_commit_sha if delivery else None,
            },
        )
        self.transition(flow, FlowEvent.ATTEMPT_ARCHIVED, now=flow.archived_at)
        attempts = AttemptStore(self._db)
        attempt = attempts.get_current_attempt(flow)
        AttemptArchiveStore(self._db).enqueue(attempts.attempt_worker(attempt.id), flow, attempt.id)
        self.release_flow_execution(flow.id)

    def observe_archived_merge(
        self, flow_id: int, attempt_id: int, merge: PullRequestMerge, *, origin: str
    ) -> bool:
        """Correct a proven pre-archive merge without authorizing work, even after resume.

        Both webhook and reconciliation use the original archive event for identity
        and time. Existing evidence is still checked when its delivery is repeated;
        recording evidence and correcting its outcome commit as one transaction.
        """
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(flow_id)
            activity = ActivityStore(tx)
            archive = activity.archived(flow_id, attempt_id)
            if flow is None or archive is None:
                raise ValueError("archived activity does not exist")
            if (archive.metadata.get("repo") != flow.repo
                    or archive.metadata.get("pr_number") != merge.number):
                raise ValueError("merge does not belong to archived PR")
            previous = activity.flow_event(flow_id, attempt_id, "merge")
            for record in (archive, previous):
                if record is None:
                    continue
                saved_at, saved_sha = record.metadata.get("merged_at"), record.metadata.get("merge_commit_sha")
                if ((saved_at is not None and (not isinstance(saved_at, str)
                                               or merge.merged_at != datetime.fromisoformat(saved_at)))
                        or (saved_sha is not None and saved_sha != merge.merge_commit_sha)):
                    raise ValueError("merge conflicts with recorded archive evidence")
            metadata: dict[str, str | int | bool | None] = {
                "repo": flow.repo, "pr_number": merge.number,
                "merged_at": merge.merged_at.isoformat(),
                "merge_commit_sha": merge.merge_commit_sha, "origin": origin,
            }
            added = (
                previous is None
                and activity.append_flow(flow_id, attempt_id, "merge", occurred_at=merge.merged_at, metadata=metadata)
            )
            if (
                archive.metadata.get("archive_reason") == ArchiveReason.ABANDONED.value
                and merge.merged_at + timedelta(seconds=1) < archive.occurred_at
                and activity.flow_event(flow_id, attempt_id, "archive_correction") is None
            ):
                activity.append_flow(
                    flow_id, attempt_id, "archive_correction", occurred_at=tx.now(),
                    metadata={
                        **metadata, "before": ArchiveReason.ABANDONED.value,
                        "after": ArchiveReason.SUCCEEDED.value, "archived_at": archive.occurred_at.isoformat(),
                    },
                )
                if flow.current_attempt_id == attempt_id and flow.state is FlowState.ARCHIVED:
                    # Do not advance updated_at, mutate owner, or re-enter merge cleanup.
                    tx.exec("UPDATE flows SET archive_reason='succeeded' WHERE id=%s", (flow_id,))
                added = True
            return added

    def get_cancellation_root(self, flow_id: int) -> Flow | None:
        """Require fresh snapshots for both replay detection and discovery after waiting for locks."""
        if not self._db.scalar(f"SELECT {_READ_COMMITTED}"):
            raise RuntimeError("Flow cancellation requires READ COMMITTED")
        return self.get_flow(flow_id)

    def creation_tree(self, root: Flow) -> dict[int, Flow]:
        """Follow creator links through settled rows. UNION bounds cycles and legacy self-links."""
        rows = self._db.all(
            "WITH RECURSIVE tree(id) AS (SELECT %s::bigint UNION"
            " SELECT unnest(f.child_flow_ids) FROM tree JOIN flows f USING(id)"
            " WHERE f.repo=%s AND f.installation_id IS NOT DISTINCT FROM %s AND NOT f.history_only)"
            " SELECT f.* FROM tree JOIN flows f USING(id) ORDER BY f.id",
            (root.id, root.repo, root.installation_id), model=Flow,
        )
        tree = {f.id: f for f in rows}
        if root.id not in tree or any(
            f.history_only or f.repo != root.repo or f.installation_id != root.installation_id
            or f.current_attempt_id is None or not set(f.child_flow_ids) <= tree.keys()
            for f in rows
        ):
            raise ValueError("Cannot verify creation scope")
        return tree

    def cancellation_rows(self, ids: set[int]) -> dict[int, Flow]:
        rows = self._db.all("SELECT * FROM flows WHERE id=ANY(%s)", (list(ids),), model=Flow)
        return {f.id: f for f in rows}

    def external_dependencies(self, root: Flow, tree: set[int]) -> list[tuple[int, int]]:
        """Read both directions across the creation boundary, including admitted work."""
        return [(row["upstream"], row["downstream"]) for row in self._db.all(
            "SELECT DISTINCT u.id AS upstream, d.id AS downstream FROM flows d"
            " CROSS JOIN LATERAL unnest(d.depends_on) dep JOIN flows u ON u.id=dep::bigint"
            " WHERE d.repo=%s AND d.installation_id=%s AND NOT d.history_only"
            " AND u.repo=d.repo AND u.installation_id=d.installation_id AND NOT u.history_only"
            " AND (u.id=ANY(%s))<>(d.id=ANY(%s)) ORDER BY 1,2",
            (root.repo, root.installation_id, list(tree), list(tree)),
        )]

    def cancellation_waiters(self, root: Flow, sources: set[int],
                             ids: list[int] | None = None) -> dict[int, list[int]]:
        """Return each reachable first-start waiter and all its cancelled prerequisites.

        A source can itself be waiting on another source. Keep both reasons in that case.
        """
        edges: dict[int, list[int]] = defaultdict(list)
        for row in self._db.all(
            f"SELECT f.id, f.depends_on FROM flows f WHERE {_ACTIVE_START}"
            " AND f.repo=%s AND f.installation_id=%s AND (%s::bigint[] IS NULL OR f.id=ANY(%s))",
            (root.repo, root.installation_id, ids, ids),
        ):
            for upstream in row["depends_on"]:
                edges[int(upstream)].append(row["id"])
        seen = sources.copy()
        pending = list(sources)
        waiters: dict[int, list[int]] = defaultdict(list)
        while pending:
            source = pending.pop()
            for child in edges.get(source, ()):
                waiters[child].append(source)
                if child not in seen:
                    seen.add(child)
                    pending.append(child)
        return {key: sorted(set(values)) for key, values in waiters.items()}

    def start_candidates(self, flow_ids: list[int] | None = None) -> list[Flow]:
        """Read all queued first starts or just the requested page and its active ancestors."""
        active = f"SELECT f.* FROM flows f WHERE {_ACTIVE_START}"
        if flow_ids is None:
            return self._db.all(active + " ORDER BY f.id", model=Flow)
        # UNION visits shared ancestors once and terminates even on corrupt cycles.
        return self._db.all(
            f"WITH RECURSIVE active AS NOT MATERIALIZED ({active}), reachable(id) AS ("
            " SELECT id FROM active WHERE id=ANY(%s)"
            " UNION SELECT unnest(a.depends_on::bigint[]) FROM reachable r JOIN active a ON a.id=r.id)"
            " SELECT a.* FROM active a JOIN reachable r ON r.id=a.id", (flow_ids,), model=Flow,
        )

    def upstream_evidence(self, ids: set[int]) -> dict[int, UpstreamEvidence]:
        """Read current attempt, delivery and archive facts once per upstream."""
        return {row.id: row for row in self._db.all(
            "SELECT f.id,f.current_attempt_id,f.state,f.history_only,f.archive_reason,f.repo,f.installation_id,"
            " a.delivery_state,a.delivery_pr_number,a.delivery_merged_at,a.delivery_merge_commit_sha,"
            " archive.metadata AS archive,correction.metadata AS correction"
            " FROM flows f JOIN attempts a ON a.id=f.current_attempt_id AND a.flow_id=f.id"
            " LEFT JOIN console_activity archive ON archive.flow_id=f.id AND archive.attempt_id=a.id"
            " AND archive.source='flow' AND archive.kind='archive'"
            " LEFT JOIN console_activity correction ON correction.flow_id=f.id AND correction.attempt_id=a.id"
            " AND correction.source='flow' AND correction.kind='archive_correction'"
            " WHERE f.id=ANY(%s)", (list(ids),), row_factory=kwargs_row(UpstreamEvidence),
        )}

    def lock_start(self, flow: Flow) -> bool:
        """Lock in ID order, then recheck the candidate against a fresh statement snapshot."""
        self._db.all("SELECT id FROM flows WHERE id=ANY(%s) ORDER BY id FOR NO KEY UPDATE",
                     ([flow.id, *flow.depends_on],))
        # Use a new statement after waiting for locks to see another scheduler's committed INITIAL.
        return self._db.exists(
            f"SELECT FROM flows f WHERE {_ACTIVE_START} AND f.id=%s AND f.current_attempt_id=%s"
            " AND repo=%s AND installation_id IS NOT DISTINCT FROM %s AND base_branch=%s"
            " AND depends_on::bigint[]=%s::bigint[]",
            (flow.id, flow.required_attempt_id, flow.repo, flow.installation_id, flow.base_branch, flow.depends_on),
        )
