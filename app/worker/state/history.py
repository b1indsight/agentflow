"""Append live history or atomically rebuild a session and its attachment references."""

import asyncio
import fcntl
import os
import re
from collections.abc import AsyncIterator, Awaitable, Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from sqlite3 import Connection
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

from app.contracts.conversation import CODEX_THREAD_ID, ConversationFailure, HistoryItem
from app.worker.state.database import KeyValue, transaction


async def settle_history[T](work: Awaitable[T], *, abort: Event | None = None) -> T:
    """Keep the session lock and staging files alive until the owned work stops."""
    task = asyncio.ensure_future(work)
    cancelled = False
    try:
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
                if abort is not None:
                    abort.set()
        return task.result()
    finally:
        if cancelled:
            raise asyncio.CancelledError


def import_key(offset: int) -> str:
    """Within a session, one verified rollout owns each native byte offset."""
    return f"file:{offset}"


def import_offset(key: str) -> int:
    """Accept compact keys and previously stored file-digest keys without rewriting exports."""
    match = re.fullmatch(r"file:(?:[0-9a-f]{64}:)?([1-9][0-9]*)", key)
    if not match:
        raise ConversationFailure("history_unavailable")
    return int(match[1])


@dataclass(frozen=True)
class Attachment:
    handle: str
    name: str
    media_type: str
    link: str


@dataclass(frozen=True)
class HistoryDatabase:
    """Keep session order across attempts and commit each batch with its file references."""

    root: Path

    @staticmethod
    def _key(session_id: str) -> str:
        return f"history/recorded/{session_id}"

    @contextmanager
    def _exclusive(self, session_id: str) -> Iterator[None]:
        """Exclude recovery and execution across worker instances, including legacy resumes."""
        if not re.fullmatch(CODEX_THREAD_ID, session_id):
            raise ConversationFailure("history_unavailable")
        self.root.mkdir(parents=True, exist_ok=True)
        path = self.root / f"history-{session_id}.lock"
        # Keep the inode stable across releases. Closing the descriptor releases the lock on exit.
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ConversationFailure("query_busy") from None
            yield
        finally:
            os.close(fd)

    def _start_session(self, session_id: str) -> None:
        """Choose SQLite once for a new thread. Resumes keep their original source."""
        with transaction(self.root, write=True) as db:
            if self._source(db, session_id) is not None or db.execute(
                "SELECT 1 FROM history_items WHERE session_id=? LIMIT 1", (session_id,),
            ).fetchone():
                raise ConversationFailure("history_unavailable")
            db.execute("INSERT INTO kv(key,value) VALUES (?, 'sqlite')", (self._key(session_id),))

    async def _rebuild(
        self, session_id: str, rollout: Path, batches: AsyncIterator["RecoveryBatch"],
    ) -> None:
        """Consume the entire verified stream under lock without exposing a staging writer."""
        with self._exclusive(session_id):
            original = rollout.stat()
            # File registration and downloads exclude the worker's private files tree.
            private = self.root / "files"
            private.mkdir(mode=0o700, exist_ok=True)
            if private.is_symlink():
                raise ConversationFailure("history_unavailable")
            with TemporaryDirectory(dir=private, prefix="history-recovery-") as directory:
                stage = _Rebuild(Path(directory), session_id)
                async for batch in batches:
                    await settle_history(asyncio.to_thread(stage.append, batch))
                abort = Event()
                await settle_history(asyncio.to_thread(self._replace, stage, rollout, original, abort), abort=abort)

    def _replace(self, stage: "_Rebuild", rollout: Path, original: os.stat_result, abort: Event) -> None:
        """Publish the replacement only if it covers every known owner of this session."""
        sid = stage.session_id
        if not stage.offset:
            raise ConversationFailure("history_unavailable")
        with transaction(self.root, write=True) as db:
            db.execute("ATTACH DATABASE ? AS staged", (str(stage.root / "worker.sqlite3"),))
            missing = db.execute(
                "SELECT flow_id,attempt_id FROM main.history_items WHERE session_id=? "
                "EXCEPT SELECT flow_id,attempt_id FROM staged.history_items WHERE session_id=?", (sid, sid),
            ).fetchone()
            if missing:
                raise ConversationFailure("history_unavailable")
            for table in ("history_attachments", "history_items"):
                db.execute(f"DELETE FROM main.{table} WHERE session_id=?", (sid,))
            for table in ("history_items", "history_attachments"):
                db.execute(f"INSERT INTO main.{table} SELECT * FROM staged.{table} WHERE session_id=?", (sid,))
            KeyValue.set_many(db, {self._key(sid): f"recorded:{uuid4().hex}"})
            current = rollout.stat()
            if (not os.path.samestat(original, current) or original.st_size != current.st_size
                    or original.st_mtime_ns != current.st_mtime_ns or original.st_ctime_ns != current.st_ctime_ns):
                raise ConversationFailure("history_unavailable")
            if abort.is_set():
                raise asyncio.CancelledError

    def _source(self, db: Connection, session_id: str) -> str | None:
        row = db.execute("SELECT value FROM kv WHERE key=?", (self._key(session_id),)).fetchone()
        if row is None:
            return None
        # Older high-water marks and failure flags also identify the original SQLite source.
        return row[0] if row[0].startswith("recorded:") else "recorded"

    @staticmethod
    def _live(items: Iterable[HistoryItem]) -> None:
        if any(item.id.startswith("file:") for item in items):
            raise ValueError("file records require a complete rebuild")

    def _pending(self, session_id: str, items: list[HistoryItem]) -> list[HistoryItem]:
        """Avoid publishing files again for already committed events, including turn summaries."""
        with transaction(self.root) as db:
            self._live(items)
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

    def _append(self, session_id: str, batch: Sequence[tuple[HistoryItem, list[Attachment]]], *,
               flow_id: int, attempt_id: int) -> None:
        """Serialize writers before allocating sequence numbers. Replay keeps the original owner."""
        if not batch:
            return
        self._live(item for item, _ in batch)
        _insert(self.root, session_id, batch, flow_id, attempt_id)

    def page(self, session_id: str, after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]:
        """Read a session in insertion order starting after the supplied sequence."""
        with transaction(self.root) as db:
            rows = db.execute("SELECT seq,item FROM history_items WHERE session_id=? AND seq>? ORDER BY seq LIMIT ?",
                              (session_id, after_seq, limit))
            return [(seq, HistoryItem.model_validate_json(raw)) for seq, raw in rows]

    @contextmanager
    def records(
        self, session_id: str, after_seq: int, limit: int,
    ) -> Iterator[tuple[str, Iterator[tuple[int, HistoryItem, list[Attachment]]]] | None]:
        """Select the source and read its page in one snapshot. None means native history."""
        with transaction(self.root) as db:
            source = self._source(db, session_id)
            if source is None:
                yield None
                return
            end = db.execute("SELECT coalesce(max(seq),0) FROM history_items WHERE session_id=?",
                             (session_id,)).fetchone()[0]
            if after_seq > end:
                raise ConversationFailure("cursor_invalid")
            yield source, self._rows(db, session_id, after_seq, min(limit, end - after_seq))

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
            source = self._source(db, session_id)
            end = db.execute("SELECT max(seq) FROM history_items WHERE session_id=?", (session_id,)).fetchone()[0]
        after = 0
        while end and after < end:
            with transaction(self.root) as db:
                rows = db.execute("SELECT seq,item FROM history_items WHERE session_id=? AND seq>? AND seq<=? "
                                  "ORDER BY seq LIMIT 32", (session_id, after, end)).fetchall()
                if not rows or self._source(db, session_id) != source:
                    raise ConversationFailure("history_unavailable")
            for after, raw in rows:
                yield raw.encode() + b"\n"


def _insert(root: Path, session_id: str, batch: Sequence[tuple[HistoryItem, list[Attachment]]],
            flow_id: int, attempt_id: int) -> None:
    with transaction(root, write=True) as db:
        seq = db.execute(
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


@dataclass(frozen=True)
class RecoveryBatch:
    flow_id: int
    attempt_id: int
    rows: list[tuple[HistoryItem, list[Attachment]]]


@dataclass
class _Rebuild:
    root: Path
    session_id: str
    offset: int = 0

    def append(self, batch: RecoveryBatch) -> None:
        for item, _ in batch.rows:
            current = import_offset(item.id)
            if current <= self.offset:
                raise ConversationFailure("history_unavailable")
            self.offset = current
        _insert(self.root, self.session_id, batch.rows, batch.flow_id, batch.attempt_id)
