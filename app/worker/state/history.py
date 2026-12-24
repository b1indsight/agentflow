"""Append-only standard history and attachment references in the worker database."""

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from sqlite3 import Connection
from uuid import uuid4

from app.contracts.conversation import ConversationFailure, HistoryItem
from app.worker.state.database import KeyValue, transaction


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
    _owner: str = field(default_factory=lambda: uuid4().hex, init=False, repr=False)

    @staticmethod
    def _key(session_id: str) -> str:
        return f"history/recorded/{session_id}"

    def start_session(self, session_id: str, *, resume: bool = False) -> None:
        """Bind a new thread or guard a recorded resume before submitting the turn."""
        key = self._key(session_id)
        with transaction(self.root, write=True) as db:
            if resume:
                if self._recorded_end(db, session_id) is None:
                    return  # Legacy sessions remain native.
            else:
                if db.execute("SELECT 1 FROM history_items WHERE session_id=? LIMIT 1", (session_id,)).fetchone():
                    raise ConversationFailure("history_unavailable")
                db.execute("INSERT INTO kv(key,value) VALUES (?, '0')", (key,))
            db.execute("INSERT INTO kv(key,value) VALUES (?,?)", (key + "/active", self._owner))

    def finish_turn(self, session_id: str) -> None:
        """Clear the restart guard only after terminal delivery and a successful drain."""
        with transaction(self.root, write=True) as db:
            db.execute("DELETE FROM kv WHERE key=? AND value=?", (self._key(session_id) + "/active", self._owner))

    def activate_recovery(self, session_id: str) -> None:
        """Explicitly select a completed import after the caller verifies its coverage and ownership."""
        with transaction(self.root, write=True) as db:
            count, last, imported = db.execute(
                "SELECT count(*),max(seq),min(source_key LIKE 'file:%') FROM history_items WHERE session_id=?",
                (session_id,),
            ).fetchone()
            if not imported or count != last:
                raise ConversationFailure("history_unavailable")
            db.execute("DELETE FROM kv WHERE key=?", (self._key(session_id) + "/active",))
            KeyValue.set_many(db, {self._key(session_id): str(last)})

    def recording_failed(self, session_id: str) -> None:
        """Never promote a legacy session or silently serve an interrupted recording."""
        with transaction(self.root, write=True) as db:
            db.execute("UPDATE kv SET value='failed' WHERE key=?", (self._key(session_id),))

    def _recorded_end(self, db: Connection, session_id: str) -> int | None:
        marker = db.execute("SELECT value FROM kv WHERE key=?", (self._key(session_id),)).fetchone()
        if marker is None:
            return None
        active = db.execute("SELECT value FROM kv WHERE key=?", (self._key(session_id) + "/active",)).fetchone()
        if (active and active[0] != self._owner) or not marker[0].isdecimal():
            raise ConversationFailure("history_unavailable")
        end = int(marker[0])
        last = db.execute("SELECT coalesce(max(seq),0) FROM history_items WHERE session_id=?",
                          (session_id,)).fetchone()[0]
        if end != last:
            raise ConversationFailure("history_unavailable")
        return end

    def _check_source(self, db: Connection, session_id: str, items: Sequence[HistoryItem]) -> int | None:
        # A new thread or explicitly completed recovery accepts future live turns only.
        end = self._recorded_end(db, session_id)
        sources = {item.id.partition(":")[0] for item in items}
        if end is not None:
            sources.add("live")
        else:
            existing = db.execute("SELECT source_key FROM history_items WHERE session_id=? AND seq=1",
                                  (session_id,)).fetchone()
            if existing:
                sources.add(existing[0].partition(":")[0])
        if len(sources) > 1:
            raise ValueError("cannot mix live and imported history for one session")
        return end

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
            end = self._check_source(db, session_id, [item for item, _ in batch])
            seq = end if end is not None else db.execute(
                "SELECT coalesce(max(seq),0) FROM history_items WHERE session_id=?", (session_id,),
            ).fetchone()[0]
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

            # The high-water mark advances atomically only for sessions recorded from the start.
            if end is not None:
                KeyValue.set_many(db, {self._key(session_id): str(seq)})

    def page(self, session_id: str, after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]:
        """Read a session in insertion order starting after the supplied sequence."""
        with transaction(self.root) as db:
            rows = db.execute("SELECT seq,item FROM history_items WHERE session_id=? AND seq>? ORDER BY seq LIMIT ?",
                              (session_id, after_seq, limit))
            return [(seq, HistoryItem.model_validate_json(raw)) for seq, raw in rows]

    @contextmanager
    def records(
        self, session_id: str, after_seq: int, limit: int,
    ) -> Iterator[Iterator[tuple[int, HistoryItem, list[Attachment]]] | None]:
        """Select the source and read its page in one snapshot. None means native history."""
        with transaction(self.root) as db:
            end = self._recorded_end(db, session_id)
            if end is None:
                yield None
                return
            if after_seq > end:
                raise ConversationFailure("cursor_invalid")
            yield self._rows(db, session_id, after_seq, min(limit, end - after_seq))

    @staticmethod
    def _rows(
        db: Connection, session_id: str, after_seq: int, limit: int,
    ) -> Iterator[tuple[int, HistoryItem, list[Attachment]]]:
        rows = db.execute("SELECT seq,item FROM history_items WHERE session_id=? AND seq>? ORDER BY seq LIMIT ?",
                          (session_id, after_seq, limit))
        for expected in range(after_seq + 1, after_seq + limit + 1):
            row = rows.fetchone()
            if row is None or row[0] != expected:
                raise ConversationFailure("history_unavailable")
            refs = [Attachment(*ref) for ref in db.execute(
                "SELECT handle,name,media_type,link FROM history_attachments "
                "WHERE session_id=? AND seq=? ORDER BY position", (session_id, expected),
            )]
            yield expected, HistoryItem.model_validate_json(row[1]), refs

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
