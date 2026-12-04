"""Persist coding Attempts and the session facts associated with each one."""

from collections.abc import Mapping
from datetime import datetime
from typing import Any

from psycopg.rows import class_row, kwargs_row
from psycopg.types.json import Jsonb

from app.domain.attempts import Attempt, CodingBackend, DeliveryState, FlowDelivery
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import Flow, FlowToolCall
from app.persistence.records import required
from app.persistence.repository import Repository

_DELIVERY = (
    "flow_id,id AS attempt_id,delivery_branch AS branch,delivery_base_branch AS base_branch,delivery_state AS state,"
    "delivery_pr_number AS pr_number,delivery_url AS url,delivery_head_sha AS head_sha,delivery_title AS title,"
    "delivery_body AS body,delivery_merged_at AS merged_at,delivery_merge_commit_sha AS merge_commit_sha,"
    "delivery_version AS version,delivery_created_at AS created_at,delivery_updated_at AS updated_at"
)


def _attempt_row(**row: Any) -> Attempt:
    if row["delivery_branch"] is not None:
        row["delivery"] = FlowDelivery(
            flow_id=row["flow_id"], attempt_id=row["id"],
            **{key.removeprefix("delivery_"): value for key, value in row.items() if key.startswith("delivery_")},
        )
    return Attempt.model_validate(row)


class AttemptStore(Repository):
    """Persist attempts, including their delivery state and delivery tool receipts."""

    def create(self, flow_id: int, *, coding_agent: CodingBackend | None, created_at: datetime) -> Attempt:
        """Insert the Attempt in the transaction that selects it on the Flow."""
        if self._db._bound_connection is None:
            raise RuntimeError("Attempt creation requires a workflow transaction")
        with self._db.connection() as connection, connection.cursor(row_factory=kwargs_row(_attempt_row)) as cursor:
            return required(cursor.execute(
                "INSERT INTO attempts(flow_id,coding_agent,created_at,updated_at) VALUES (%s,%s,%s,%s) RETURNING *",
                (flow_id, coding_agent, created_at, created_at),
            ).fetchone())

    def get_attempt(self, attempt_id: int) -> Attempt | None:
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=kwargs_row(_attempt_row)) as cursor,
        ):
            return cursor.execute("SELECT * FROM attempts WHERE id=%s", (attempt_id,)).fetchone()

    def get_current_attempt(self, flow: Flow) -> Attempt:
        """Load the Attempt selected by this Flow snapshot, not a later replacement."""
        return required(self.get_attempt(flow.required_attempt_id))

    def list_attempts(self, flow_id: int) -> list[Attempt]:
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=kwargs_row(_attempt_row)) as cursor,
        ):
            return cursor.execute(
                "SELECT * FROM attempts WHERE flow_id=%s ORDER BY created_at,id", (flow_id,)
            ).fetchall()

    def session_worker(self, attempt_id: int) -> str | None:
        """Resolve the session owner, falling back to the worker that initialized its workspace."""
        with self._db.connection() as connection:
            row = connection.execute(
                "SELECT assigned_worker_id FROM jobs WHERE attempt_id=%s AND kind IN ('initial','coding','revision')"
                " AND assigned_worker_id IS NOT NULL ORDER BY (kind='initial'), id DESC LIMIT 1", (attempt_id,),
            ).fetchone()
        return row["assigned_worker_id"] if row else None

    def update_attempt(self, attempt: Attempt) -> None:
        """Update session progress independently of any concurrent delivery changes."""
        attempt.updated_at = self._db.now()
        with self._db.connection() as connection:
            connection.execute(
                "UPDATE attempts SET codex_session_id=%s, revision_cycles=%s,"
                " session_generation=%s,last_revision_summary=%s,"
                " updated_at=%s WHERE id=%s",
                (
                    attempt.codex_session_id,
                    attempt.revision_cycles,
                    attempt.session_generation,
                    attempt.last_revision_summary,
                    attempt.updated_at,
                    attempt.id,
                ),
            )

    def prepare_delivery(self, attempt: Attempt, branch: str, base_branch: str) -> None:
        """Bind the coding branches on the current Attempt inside its locked preparation transaction."""
        if attempt.delivery is None:
            attempt.delivery = self.get_or_create_delivery(attempt.id, branch)
        if attempt.delivery.base_branch is None:
            attempt.delivery.base_branch = base_branch
            self.update_delivery(attempt.delivery)

    def get_or_create_delivery(self, attempt_id: int, branch: str) -> FlowDelivery:
        """Bind this attempt's immutable branch, or return the existing binding."""
        now = self._db.now()
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=class_row(FlowDelivery)) as cursor,
        ):
            row = cursor.execute(
                "UPDATE attempts SET delivery_branch=%s,delivery_state=%s,delivery_version=0,"
                " delivery_created_at=%s,delivery_updated_at=%s WHERE id=%s AND delivery_branch IS NULL"
                f" RETURNING {_DELIVERY}",
                (branch, DeliveryState.NONE, now, now, attempt_id),
            ).fetchone()
            if row is None:
                row = cursor.execute(f"SELECT {_DELIVERY} FROM attempts WHERE id=%s", (attempt_id,)).fetchone()
        delivery = required(row)
        if delivery.branch != branch:
            raise ValueError(f"attempt {attempt_id} is already bound to branch {delivery.branch}")
        return delivery

    def get_delivery(self, flow_id: int) -> FlowDelivery | None:
        """Read only the selected attempt's delivery, including while archived."""
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=class_row(FlowDelivery)) as cursor,
        ):
            return cursor.execute(
                f"SELECT {_DELIVERY} FROM attempts WHERE delivery_branch IS NOT NULL"
                " AND id=(SELECT current_attempt_id FROM flows WHERE id=%s)", (flow_id,),
            ).fetchone()

    def required_delivery(self, flow_id: int) -> FlowDelivery:
        """Read the delivery required by review preparation."""
        delivery = self.get_delivery(flow_id)
        if delivery is None:
            raise ValueError(f"flow {flow_id} has no delivery")
        return delivery


    def required_pr_number(self, flow_id: int) -> int:
        """Read the PR identity required by triage and revision preparation."""
        number = self.required_delivery(flow_id).pr_number
        if number is None:
            raise ValueError(f"flow {flow_id} has no pull request")
        return number

    def get_attempt_delivery(self, attempt_id: int) -> FlowDelivery | None:
        """Read a specific attempt without following its flow's current pointer."""
        with self._db.connection() as connection:
            return connection.cursor(row_factory=class_row(FlowDelivery)).execute(
                f"SELECT {_DELIVERY} FROM attempts WHERE id=%s AND delivery_branch IS NOT NULL", (attempt_id,),
            ).fetchone()

    def delivery_by_pr(self, repo: str, pr_number: int) -> FlowDelivery | None:
        """Find the original delivery even if the flow has since selected a new attempt."""
        with self._db.connection() as connection:
            rows = connection.cursor(row_factory=class_row(FlowDelivery)).execute(
                f"SELECT {_DELIVERY} FROM attempts WHERE delivery_pr_number=%s AND delivery_branch IS NOT NULL"
                " AND flow_id IN (SELECT id FROM flows WHERE NOT history_only AND lower(repo)=lower(%s)) LIMIT 2",
                (pr_number, repo),
            ).fetchall()
        if len(rows) > 1:
            raise ValueError(f"multiple attempts claim PR {repo}#{pr_number}")
        return rows[0] if rows else None

    def update_delivery(self, delivery: FlowDelivery) -> None:
        delivery.updated_at = self._db.now()
        with self._db.connection() as connection:
            result = connection.execute(
                "UPDATE attempts SET delivery_base_branch=%s,delivery_state=%s,"
                " delivery_pr_number=%s,delivery_url=%s,delivery_head_sha=%s,delivery_title=%s,delivery_body=%s,"
                " delivery_merged_at=%s,delivery_merge_commit_sha=%s,delivery_version=%s,delivery_updated_at=%s"
                " WHERE id=%s AND flow_id=%s AND delivery_branch=%s",
                (
                    delivery.base_branch,
                    delivery.state,
                    delivery.pr_number,
                    delivery.url,
                    delivery.head_sha,
                    delivery.title,
                    delivery.body,
                    delivery.merged_at,
                    delivery.merge_commit_sha,
                    delivery.version,
                    delivery.updated_at,
                    delivery.attempt_id,
                    delivery.flow_id,
                    delivery.branch,
                ),
            )
            if result.rowcount != 1:
                raise ValueError("delivery does not belong to this attempt")

    def reserve_tool_call(
        self,
        *,
        call_id: str,
        flow_id: int,
        attempt_id: int,
        job_id: int,
        name: str,
        arguments: Mapping[str, object],
    ) -> tuple[FlowToolCall, bool]:
        """Create an idempotency record or return an exactly matching prior call."""

        now = self._db.now()
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=class_row(FlowToolCall)) as cursor,
        ):
            row = cursor.execute(
                "INSERT INTO flow_tool_calls(call_id, flow_id, attempt_id, job_id, name,"
                " arguments, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
                " ON CONFLICT(call_id) DO NOTHING RETURNING *",
                (call_id, flow_id, attempt_id, job_id, name, Jsonb(dict(arguments)), now, now),
            ).fetchone()
            created = row is not None
            if row is None:
                row = cursor.execute(
                    "SELECT * FROM flow_tool_calls WHERE call_id=%s", (call_id,)
                ).fetchone()
        call = required(row)
        if (
            call.flow_id != flow_id
            or call.attempt_id != attempt_id
            or call.job_id != job_id
            or call.name != name
            or call.arguments != dict(arguments)
        ):
            raise ValueError(f"tool call {call_id} conflicts with its persisted request")
        return call, created

    def complete_tool_call(
        self, call_id: str, response: DeliveryReceipt
    ) -> None:
        now = self._db.now()
        with self._db.connection() as connection:
            result = connection.execute(
                "UPDATE flow_tool_calls SET response=%s, updated_at=%s WHERE call_id=%s",
                (Jsonb(response.model_dump(mode="json")), now, call_id),
            )
        if result.rowcount != 1:
            raise ValueError(f"tool call {call_id} does not exist")

    def get_tool_call(self, call_id: str) -> FlowToolCall | None:
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=class_row(FlowToolCall)) as cursor,
        ):
            return cursor.execute(
                "SELECT * FROM flow_tool_calls WHERE call_id=%s", (call_id,)
            ).fetchone()
