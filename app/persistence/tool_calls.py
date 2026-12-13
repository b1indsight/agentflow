"""Persist Flow tool requests and their replayable receipts."""

from collections.abc import Mapping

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
        now, args = self._db.now(), dict(arguments)
        row = self._db.one(
            "INSERT INTO flow_tool_calls(call_id, flow_id, attempt_id, job_id, name,"
            " arguments, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
            " ON CONFLICT(call_id) DO NOTHING RETURNING *",
            (call_id, flow_id, attempt_id, job_id, name, Jsonb(args), now, now),
            model=FlowToolCall,
        )
        created = row is not None
        call = row or required(self.get(call_id))
        if (call.flow_id, call.attempt_id, call.job_id, call.name, call.arguments) != (
            flow_id, attempt_id, job_id, name, args,
        ):
            raise ValueError(f"tool call {call_id} conflicts with its persisted request")
        return call, created

    def complete(self, call_id: str, response: DeliveryReceipt) -> None:
        updated = self._db.exec(
            "UPDATE flow_tool_calls SET response=%s, updated_at=%s WHERE call_id=%s",
            (Jsonb(response.model_dump(mode="json")), self._db.now(), call_id),
        )
        if updated != 1:
            raise ValueError(f"tool call {call_id} does not exist")

    def for_delivery(self, job_id: int, receipt: DeliveryReceipt | None) -> FlowToolCall | None:
        """Repeated calls can confirm the same delivery; return the first matching success."""
        if receipt is None:
            return None
        return self._db.one(
            "SELECT * FROM flow_tool_calls WHERE job_id=%s AND name='flow.open_pr' AND response=%s"
            " ORDER BY created_at,call_id LIMIT 1",
            (job_id, Jsonb(receipt.model_dump(mode="json"))), model=FlowToolCall,
        )

    def get(self, call_id: str) -> FlowToolCall | None:
        return self._db.one("SELECT * FROM flow_tool_calls WHERE call_id=%s", (call_id,), model=FlowToolCall)
