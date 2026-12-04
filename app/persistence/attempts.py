"""Persist coding Attempts and the session facts associated with each one."""

from datetime import datetime

from psycopg.rows import class_row

from app.domain.models import Attempt, CodingBackend, Flow
from app.persistence.records import required
from app.persistence.repository import Repository


class AttemptStore(Repository):
    def create(self, flow_id: int, *, coding_agent: CodingBackend | None, created_at: datetime) -> Attempt:
        """Insert the Attempt in the transaction that selects it on the Flow."""
        if self._db._bound_connection is None:
            raise RuntimeError("Attempt creation requires a workflow transaction")
        with self._db.connection() as connection, connection.cursor(row_factory=class_row(Attempt)) as cursor:
            return required(cursor.execute(
                "INSERT INTO attempts(flow_id,coding_agent,created_at,updated_at) VALUES (%s,%s,%s,%s) RETURNING *",
                (flow_id, coding_agent, created_at, created_at),
            ).fetchone())

    def get_attempt(self, attempt_id: int) -> Attempt | None:
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=class_row(Attempt)) as cursor,
        ):
            return cursor.execute("SELECT * FROM attempts WHERE id=%s", (attempt_id,)).fetchone()

    def get_current_attempt(self, flow: Flow) -> Attempt:
        """Load the Attempt selected by this Flow snapshot, not a later replacement."""
        return required(self.get_attempt(flow.required_attempt_id))

    def list_attempts(self, flow_id: int) -> list[Attempt]:
        with (
            self._db.connection() as connection,
            connection.cursor(row_factory=class_row(Attempt)) as cursor,
        ):
            return cursor.execute(
                "SELECT * FROM attempts WHERE flow_id=%s ORDER BY created_at,id", (flow_id,)
            ).fetchall()

    def session_worker(self, attempt_id: int) -> str | None:
        """Read the coding assignment that owned this Attempt, even after the Flow rebinds."""
        with self._db.connection() as connection:
            row = connection.execute(
                "SELECT assigned_worker_id FROM jobs WHERE attempt_id=%s AND kind IN ('initial','coding','revision')"
                " AND assigned_worker_id IS NOT NULL ORDER BY"
                " (payload->>'workspace_only' IS DISTINCT FROM 'true') DESC, id DESC LIMIT 1", (attempt_id,),
            ).fetchone()
        return row["assigned_worker_id"] if row else None

    def update_attempt(self, attempt: Attempt) -> None:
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
