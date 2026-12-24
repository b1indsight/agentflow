"""Append-only standard history and attachment references in the worker database."""

from collections.abc import Generator, Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from sqlite3 import Connection

from app.contracts.conversation import HistoryItem
from app.worker.state.database import transaction


@dataclass(frozen=True)
class Attachment:
    handle: str
    name: str
    media_type: str
    link: str


@dataclass(frozen=True)
class HistoryStore:
    """Keep session order across attempts and commit each batch with its file references."""

    root: Path

    @staticmethod
    def _check_source(db: Connection, session_id: str, items: Sequence[HistoryItem]) -> None:
        # Native file positions and live event IDs cannot be reliably matched across sources.
        existing = db.execute("SELECT source_key FROM history_items WHERE session_id=? AND seq=1",
                              (session_id,)).fetchone()
        sources = {item.id.partition(":")[0] for item in items}
        if existing:
            sources.add(existing[0].partition(":")[0])
        if len(sources) > 1:
            raise ValueError("cannot mix live and imported history for one session")

    def pending(self, session_id: str, items: list[HistoryItem]) -> list[HistoryItem]:
        """Avoid publishing files again for already committed events, including turn summaries."""
        with transaction(self.root) as db:
            self._check_source(db, session_id, items)
            seen = {row[0] for row in db.execute(
                "SELECT source_key FROM history_items WHERE session_id=? AND source_key IN ("
                + ",".join("?" for _ in items) + ")", (session_id, *(item.id for item in items)),
            )}
        # A burst can contain both the completion and the turn summary before either commits.
        pending = []
        for item in items:
            if item.id not in seen:
                pending.append(item)
                seen.add(item.id)
        return pending

    def append(self, session_id: str, batch: Sequence[tuple[HistoryItem, list[Attachment]]], *,
               flow_id: int, attempt_id: int) -> None:
        """Serialize writers before allocating sequence numbers. Replay keeps the original owner."""
        if not batch:
            return
        with transaction(self.root, write=True) as db:
            self._check_source(db, session_id, [item for item, _ in batch])
            seq = db.execute("SELECT coalesce(max(seq),0) FROM history_items WHERE session_id=?",
                             (session_id,)).fetchone()[0]
            for item, attachments in batch:
                inserted = db.execute(
                    "INSERT INTO history_items VALUES (?,?,?,?,?,?) ON CONFLICT(session_id,source_key) DO NOTHING",
                    (session_id, seq + 1, flow_id, attempt_id, item.id, item.model_dump_json()),
                )
                if not inserted.rowcount:
                    continue
                seq += 1
                for position, ref in enumerate(attachments):
                    db.execute("INSERT INTO history_attachments VALUES (?,?,?,?,?,?,?)",
                               (session_id, seq, position, ref.name, ref.media_type, ref.handle, ref.link))

    def page(self, session_id: str, after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]:
        """Read a session in insertion order starting after the supplied sequence."""
        with transaction(self.root) as db:
            rows = db.execute("SELECT seq,item FROM history_items WHERE session_id=? AND seq>? ORDER BY seq LIMIT ?",
                              (session_id, after_seq, limit))
            return [(seq, HistoryItem.model_validate_json(raw)) for seq, raw in rows]

    def records(self, session_id: str, after_seq: int, limit: int) -> Generator[tuple[int, HistoryItem, list[Attachment]]]:
        """Stream records with their attachments in one snapshot. Close before any network I/O."""
        with transaction(self.root) as db:
            rows = db.execute("SELECT seq,item FROM history_items WHERE session_id=? AND seq>? ORDER BY seq LIMIT ?",
                              (session_id, after_seq, limit))
            for seq, raw in rows:
                refs = [Attachment(*row) for row in db.execute(
                    "SELECT handle,name,media_type,link FROM history_attachments "
                    "WHERE session_id=? AND seq=? ORDER BY position", (session_id, seq),
                )]
                yield seq, HistoryItem.model_validate_json(raw), refs

    def page_attempt(self, flow_id: int, attempt_id: int, session_id: str,
                     after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]:
        """Read only the requested assignment without renumbering session records."""
        with transaction(self.root) as db:
            rows = db.execute("SELECT seq,item FROM history_items WHERE flow_id=? AND attempt_id=? "
                              "AND session_id=? AND seq>? ORDER BY seq LIMIT ?",
                              (flow_id, attempt_id, session_id, after_seq, limit))
            return [(seq, HistoryItem.model_validate_json(raw)) for seq, raw in rows]

    def export_jsonl(self, session_id: str) -> Iterator[bytes]:
        """Stream a fixed prefix without holding a database lock across yields."""
        with transaction(self.root) as db:
            end = db.execute("SELECT max(seq) FROM history_items WHERE session_id=?", (session_id,)).fetchone()[0]
        after = 0
        while end and after < end:
            with transaction(self.root) as db:
                rows = db.execute("SELECT seq,item FROM history_items WHERE session_id=? AND seq>? AND seq<=? "
                                  "ORDER BY seq LIMIT 32", (session_id, after, end)).fetchall()
            for after, raw in rows:
                yield raw.encode() + b"\n"
