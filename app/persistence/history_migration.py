"""Upgrade inline Worker versions under the same publication lock as background ingestion."""

from pathlib import Path

from psycopg.types.json import Jsonb

from app.contracts.console import ConsoleFailure
from app.contracts.conversation import HistoryItem
from app.persistence.console_sync import worker_progress
from app.persistence.database import Repository
from app.persistence.history_archive import (
    HistoryWriteError,
    HistoryWriter,
    open_archive,
    read_record,
)


class HistoryMigration(Repository):
    def legacy_attempts(self) -> list[tuple[int, int]]:
        """Unassigned legacy rows have no safe archive destination."""
        return [
            (row["flow_id"], row["attempt_id"]) for row in self._db.all(
                "SELECT DISTINCT flow_id,attempt_id FROM console_activity WHERE source='worker'"
                " AND attempt_id IS NOT NULL AND NOT metadata ? '_history' ORDER BY flow_id,attempt_id"
            )
        ]

    def migrate_attempt(self, root: Path, flow_id: int, attempt_id: int) -> None:
        """Move existing Worker versions without changing their keys, versions or snapshot order."""
        source = f"worker:{attempt_id}"
        with self._db.transaction() as tx:
            tx.one("SELECT flow_id FROM console_flows WHERE flow_id=%s FOR UPDATE", (flow_id,))
            legacy = tx.scalar(
                "SELECT %s || ':' || (metadata->>'session_generation') || ':' || (metadata->>'session_id')"
                " FROM console_activity WHERE flow_id=%s AND attempt_id=%s AND source='worker'"
                " ORDER BY version DESC LIMIT 1", (source, flow_id, attempt_id),
            )
            previous = worker_progress(tx, flow_id, attempt_id, legacy)
            checkpoint = previous["cursor"] if previous else None
            writer = HistoryWriter(root, flow_id, attempt_id, checkpoint)
            version = 0
            while rows := tx.all(
                "SELECT version,body,metadata,kind,author,occurred_at,title FROM console_activity"
                " WHERE flow_id=%s AND attempt_id=%s AND source='worker' AND NOT metadata ? '_history'"
                " AND version>%s ORDER BY version LIMIT 50", (flow_id, attempt_id, version),
            ):
                for row in rows:
                    version = row["version"]
                    meta = row["metadata"]
                    local_id = str(meta.get("record_id") or f"legacy:{version}").removeprefix(
                        f"{meta.get('session_id')}:"
                    )
                    # Earlier databases may have only the tool preview. Preserve it as truncated.
                    record = HistoryItem.model_validate({
                        "id": local_id, "timestamp": row["occurred_at"].isoformat(),
                        "role": row["author"], "kind": row["kind"], "call_id": meta.get("call_id"),
                        "content": {"text": row["body"], "name": row["title"] if row["kind"] != "message" else None},
                        "truncated": bool(meta.get("source_truncated") or meta.get("summary_truncated")),
                    })
                    row["ref"] = writer.add(record)
                checkpoint = writer.flush()
                try:
                    with open_archive(root, flow_id, attempt_id) as stream:
                        for row in rows:
                            read_record(stream, row["ref"])
                except ConsoleFailure as exc:
                    raise HistoryWriteError from exc
                for row in rows:
                    tx.exec(
                        "UPDATE console_activity SET body='',metadata=metadata || %s"
                        " WHERE flow_id=%s AND version=%s", (Jsonb({"_history": row["ref"]}), flow_id, row["version"]),
                    )
                writer = HistoryWriter(root, flow_id, attempt_id, checkpoint)
            tx.exec(
                "INSERT INTO console_sync(flow_id,source,pending,status,cursor) VALUES(%s,%s,FALSE,'available',%s)"
                " ON CONFLICT(flow_id,source) DO UPDATE SET cursor=excluded.cursor", (flow_id, source, checkpoint),
            )
