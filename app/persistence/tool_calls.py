"""Persist Flow tool requests and their replayable receipts."""

from collections.abc import Mapping

from psycopg.rows import class_row
from psycopg.types.json import Jsonb

from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import FlowToolCall
from app.persistence.records import required
from app.persistence.repository import Repository


class ToolCallStore(Repository):
    """Track tool calls by call ID across worker retries."""

    def reserve(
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

    def complete(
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

    def for_delivery(self, job_id: int, receipt: DeliveryReceipt | None) -> FlowToolCall | None:
        """A completion receipt must identify exactly one successful call in this job."""
        if receipt is None:
            return None
        with self._db.connection() as connection:
            rows = connection.cursor(row_factory=class_row(FlowToolCall)).execute(
                "SELECT * FROM flow_tool_calls WHERE job_id=%s AND name='flow.open_pr' AND response=%s LIMIT 2",
                (job_id, Jsonb(receipt.model_dump(mode="json"))),
            ).fetchall()
        return rows[0] if len(rows) == 1 else None

    def get(self, call_id: str) -> FlowToolCall | None:
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=class_row(FlowToolCall)) as cursor,
        ):
            return cursor.execute(
                "SELECT * FROM flow_tool_calls WHERE call_id=%s", (call_id,)
            ).fetchone()
