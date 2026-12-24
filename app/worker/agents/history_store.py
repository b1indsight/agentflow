"""Store live Codex events and atomically replace a session during recovery."""

from __future__ import annotations

import asyncio
import fcntl
import os
import re
from collections.abc import AsyncIterator, Iterable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from sqlite3 import Connection
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

from app.contracts.conversation import CODEX_THREAD_ID, Attachment, ConversationFailure, HistoryItem
from app.contracts.files import FileFailure
from app.domain.models import WorkspaceBinding
from app.worker.agents.history_links import link_record
from app.worker.state.database import KeyValue, transaction
from app.worker.state.history import import_offset, settle_history
from app.worker.transfer import InlineMedia, WorkerFileService

BATCH_ITEMS = 16


@dataclass(slots=True, eq=False)
class HistoryStore:
    """Share reads across turns. Only a store returned by recording() may append."""

    root: Path
    files: WorkerFileService
    _attempt: tuple[str, WorkspaceBinding, int] | None = field(default=None, init=False, repr=False)
    _writes: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    @asynccontextmanager
    async def recording(
        self, session_id: str, binding: WorkspaceBinding, attempt_id: int, *, new: bool = False,
    ) -> AsyncIterator[HistoryStore]:
        """Hold the session lock until the attempt stops accepting and finishes all writes."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        with self._exclusive(session_id):
            if new:
                await settle_history(asyncio.to_thread(self._start_session, session_id))
            writer = HistoryStore(self.root, self.files)
            writer._attempt = session_id, binding, attempt_id
            try:
                yield writer
            finally:
                writer._attempt = None
                # Drain a concurrent append before releasing the cross-process lock.
                await settle_history(writer._drain())

    async def _drain(self) -> None:
        async with self._writes:
            pass

    async def append(self, items: Iterable[HistoryItem]) -> None:
        """Resolve only new events against the allocation fixed at recording startup."""
        async with self._writes:
            if self._attempt is None:
                raise RuntimeError("history writer closed")
            session_id, binding, attempt_id = self._attempt
            iterator = iter(items)
            while batch := await settle_history(asyncio.to_thread(list, islice(iterator, BATCH_ITEMS))):
                pending = await settle_history(asyncio.to_thread(self._pending, session_id, batch))
                if pending:
                    rows = await self.link_batch(session_id, pending, binding)
                    await settle_history(asyncio.to_thread(
                        _insert, self.root, session_id, rows, binding.flow_id, attempt_id,
                    ))

    async def link_batch(
        self, session_id: str, items: Sequence[HistoryItem], binding: WorkspaceBinding,
    ) -> list[tuple[HistoryItem, list[Attachment]]]:
        """Resolve live and rebuilt references with the same batch deadline and allocation."""
        async def register(source: Path | str | InlineMedia, backend: str) -> str:
            if isinstance(source, str) or backend != "codex":
                raise FileFailure("file_not_found")
            return await self.files.register_history(source, binding)

        deadline = asyncio.get_running_loop().time() + 10
        return [await link_record(session_id, item, register, deadline=deadline) for item in items]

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
        self, session_id: str, rollout: Path, batches: AsyncIterator[RecoveryBatch],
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

    def _replace(self, stage: _Rebuild, rollout: Path, original: os.stat_result, abort: Event) -> None:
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

    def _pending(self, session_id: str, items: list[HistoryItem]) -> list[HistoryItem]:
        """Avoid publishing files again for already committed events, including turn summaries."""
        with transaction(self.root) as db:
            if any(item.id.startswith("file:") for item in items):
                raise ValueError("file records require a complete rebuild")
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
