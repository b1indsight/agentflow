"""Store browser messages, idempotency keys and image references."""

import re

from app.contracts.input_images import image_ref
from app.domain.models import Flow
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.repository import Repository


class AgentInputStore(Repository):
    """The caller records the activity and its job under the same workflow lock."""

    def save_images(self, flow_id: int, images: list[str]) -> None:
        with self._db.connection() as conn:
            for url in images:
                conn.execute("INSERT INTO flow_input_images VALUES (%s,%s,%s) ON CONFLICT DO NOTHING",
                             (flow_id, image_ref(url), url))

    def image_budget_exceeded(self, flow_id: int) -> bool:
        # Pending inputs can be combined into one assignment. Bound the worst-case wire size.
        with self._db.connection() as conn:
            row = conn.execute("SELECT sum(octet_length(data_url)) AS size FROM flow_input_images WHERE flow_id=%s",
                               (flow_id,)).fetchone()
            assert row is not None
            return bool(row["size"] > 8 * 1024 * 1024)

    def images_for(self, flow_id: int, text: str) -> list[str]:
        refs = re.findall(r"^image:[a-f0-9]{64}$", text, re.MULTILINE)
        if not refs:
            return []
        with self._db.connection() as conn:
            return [row["data_url"] for row in conn.execute(
                "SELECT data_url FROM flow_input_images WHERE flow_id=%s AND ref=ANY(%s) ORDER BY array_position(%s,ref)",
                (flow_id, refs, refs),
            )]

    def previous(self, flow_id: int, request_id: str) -> str | None:
        with self._db.connection() as conn:
            row = conn.execute(
                "SELECT body FROM console_activity WHERE flow_id=%s AND source='agent_task' AND key=%s"
                " ORDER BY version DESC LIMIT 1", (flow_id, f"agent_task:{request_id}"),
            ).fetchone()
            if row is None:
                # A legacy request may be identified only by its original job payload.
                row = conn.execute(
                    "SELECT payload->>'instruction' AS body FROM jobs WHERE flow_id=%s AND "
                    "COALESCE(payload->>'agent_task_request_id',payload->>'console_request_id')=%s "
                    "ORDER BY id LIMIT 1", (flow_id, request_id),
                ).fetchone()
            return row["body"] if row else None

    def record(self, flow: Flow, request_id: str, instruction: str) -> None:
        key = f"agent_task:{request_id}"
        now = self._db.now()
        ActivityStore(self._db).append(flow.id, Observation(
            key=key, source="agent_task", kind="message", attempt_id=flow.current_attempt_id,
            author="user", body=instruction, occurred_at=now, updated_at=now,
            metadata={"attempt_id": flow.current_attempt_id},
        ))
