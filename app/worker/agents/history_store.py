"""Store live Codex events and atomically replace a session during recovery."""

from __future__ import annotations

import asyncio
import fcntl
import os
import re
from collections.abc import AsyncIterator, Iterable, Iterator, Sequence
from contextlib import ExitStack, asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from sqlite3 import Connection
from sqlite3 import Error as SQLiteError
from tempfile import TemporaryDirectory
from threading import Event
from uuid import uuid4

from loguru import logger

from app.contracts.conversation import CODEX_THREAD_ID, Attachment, ConversationFailure, HistoryItem
from app.contracts.files import FileFailure
from app.domain.models import SessionBusy, WorkspaceBinding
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
    _attempt: tuple[WorkspaceBinding, int] | None = field(default=None, init=False, repr=False)
    _failed: bool = field(default=False, init=False, repr=False)
    _session: str | None = field(default=None, init=False, repr=False)
    _locks: ExitStack = field(default_factory=ExitStack, init=False, repr=False)
    _writes: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    @asynccontextmanager
    async def recording(
        self, binding: WorkspaceBinding, attempt_id: int, *, resume: str | None = None,
    ) -> AsyncIterator[HistoryStore]:
        """Create the attempt writer before launch, reserving a known resume against recovery."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        writer = HistoryStore(self.root, self.files)
        writer._attempt = binding, attempt_id
        with writer._locks:
            if resume is not None:
                try:
                    writer._locks.enter_context(self._exclusive(resume))
                except ConversationFailure as error:
                    if error.code == "query_busy":
                        raise SessionBusy(error.code) from error
                    raise
                writer._session = resume
            try:
                yield writer
            finally:
                writer._attempt = None
                await settle_history(writer._drain())

    async def _drain(self) -> None:
        async with self._writes:
            pass

    async def append(self, items: Iterable[HistoryItem], *, session_id: str | None = None) -> None:
        """The first batch binds a new thread, even when it has no visible items yet."""
        async with self._writes:
            if self._attempt is None or (session_id and self._session and session_id != self._session):
                raise RuntimeError("history writer unavailable")
            if self._session is None:
                if session_id is None:
                    raise RuntimeError("missing history session")
                self._locks.enter_context(self._exclusive(session_id))
                await settle_history(asyncio.to_thread(self._mark_source, session_id))
                self._session = session_id
            session_id = self._session
            binding, attempt_id = self._attempt
            if self._failed:
                return
            try:
                iterator = iter(items)
                while batch := await settle_history(asyncio.to_thread(list, islice(iterator, BATCH_ITEMS))):
                    pending = await settle_history(asyncio.to_thread(self._pending, session_id, batch))
                    if pending:
                        rows = await self._link_batch(pending)
                        await settle_history(asyncio.to_thread(
                            _insert, self.root, session_id, rows, binding.flow_id, attempt_id,
                        ))
            except (ConversationFailure, OSError, TypeError, ValueError, RuntimeError, SQLiteError) as error:
                self._failed = True
                logger.error("Stopped recording history for attempt {} ({})", attempt_id, type(error).__name__)

    async def register_files(self, path: Path) -> str:
        """Validate a file in this attempt's workspace and return its private handle."""
        if self._attempt is None or not isinstance(path, Path):
            raise FileFailure("file_not_found")
        return await self.files.register_history(path, self._attempt[0])

    async def _link_batch(self, items: Sequence[HistoryItem]) -> list[tuple[HistoryItem, list[Attachment]]]:
        async def register(source: Path | InlineMedia) -> str:
            if isinstance(source, InlineMedia) and self._attempt is not None:
                return await self.files.register_history(source, self._attempt[0])
            if isinstance(source, Path):
                return await self.register_files(source)
            raise FileFailure("file_not_found")

        deadline = asyncio.get_running_loop().time() + 10
        return [await link_record(item, register, deadline=deadline) for item in items]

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

    def _mark_source(self, session_id: str) -> None:
        """Choose SQLite once for a new thread. Resumes keep their original source."""
        with transaction(self.root, write=True) as db:
            if history_source(db, session_id) is not None or db.execute(
                "SELECT 1 FROM session_items WHERE session_id=? LIMIT 1", (session_id,),
            ).fetchone():
                raise ConversationFailure("history_unavailable")
            db.execute("INSERT INTO kv(key,value) VALUES (?, 'sqlite')", (_key(session_id),))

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
                stage = Path(directory)
                offset = 0
                writer = HistoryStore(stage, self.files)
                async for batch in batches:
                    for item in batch.items:
                        current = import_offset(item.id)
                        if current <= offset:
                            raise ConversationFailure("history_unavailable")
                        offset = current
                    writer._attempt = batch.binding, batch.attempt_id
                    rows = await writer._link_batch(batch.items)
                    await settle_history(asyncio.to_thread(
                        _insert, stage, session_id, rows, batch.binding.flow_id, batch.attempt_id,
                    ))
                if not offset:
                    raise ConversationFailure("history_unavailable")
                abort = Event()
                publish = asyncio.to_thread(self._replace, session_id, stage, rollout, original, abort)
                await settle_history(publish, abort=abort)

    def _replace(self, sid: str, stage: Path, rollout: Path, original: os.stat_result, abort: Event) -> None:
        """Publish the replacement only if it covers every known owner of this session."""
        with transaction(self.root, write=True) as db:
            db.execute("ATTACH DATABASE ? AS staged", (str(stage / "worker.sqlite3"),))
            if db.execute("SELECT key FROM main.kv WHERE value=? AND key GLOB 'attempt/*' "
                          "EXCEPT SELECT key FROM staged.kv", (sid,)).fetchone():
                raise ConversationFailure("history_unavailable")
            db.execute("DELETE FROM history_items WHERE (flow_id,attempt_id) IN "
                       "(SELECT flow_id,attempt_id FROM session_items WHERE session_id=?)", (sid,))
            db.execute("DELETE FROM main.kv WHERE value=? AND key GLOB 'attempt/*'", (sid,))
            db.execute("INSERT INTO main.kv SELECT * FROM staged.kv WHERE key GLOB 'attempt/*'")
            for table in ("history_items", "history_attachments"):
                db.execute(f"INSERT INTO main.{table} SELECT * FROM staged.{table}")
            KeyValue.set_many(db, {_key(sid): f"recorded:{uuid4().hex}"})
            current = rollout.stat()
            if (not os.path.samestat(original, current) or original.st_size != current.st_size
                    or original.st_mtime_ns != current.st_mtime_ns or original.st_ctime_ns != current.st_ctime_ns):
                raise ConversationFailure("history_unavailable")
            if abort.is_set():
                raise asyncio.CancelledError

    def _pending(self, session_id: str, items: list[HistoryItem]) -> list[HistoryItem]:
        """Avoid publishing files again for already committed events, including turn summaries."""
        pending: dict[str, HistoryItem] = {}
        for item in items:
            if item.id.startswith("file:"):
                raise ValueError("file records require a complete rebuild")
            pending.setdefault(item.id, item)
        with transaction(self.root) as db:
            for key, in db.execute(
                "SELECT source_key FROM session_items WHERE session_id=? AND source_key IN ("
                + ",".join("?" for _ in pending) + ")", (session_id, *pending),
            ):
                pending.pop(key, None)
        return list(pending.values())

    def page_attempt(self, flow_id: int, attempt_id: int, after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]:
        """Read only the requested assignment without renumbering session records."""
        with transaction(self.root) as db:
            rows = db.execute("SELECT seq,item FROM history_items WHERE flow_id=? AND attempt_id=? "
                              "AND seq>? ORDER BY seq LIMIT ?",
                              (flow_id, attempt_id, after_seq, limit))
            return [(seq, HistoryItem.model_validate_json(raw)) for seq, raw in rows]

    def export_jsonl(self, attempt_id: int) -> Iterator[bytes]:
        """Stream one attempt up to its initial high-water mark, releasing locks between batches."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        with transaction(self.root) as db:
            owners = db.execute("""
                SELECT flow_id, value, max(seq) FROM history_items
                LEFT JOIN kv ON key='attempt/'||json_array(flow_id, attempt_id)
                WHERE attempt_id=? GROUP BY flow_id
            """, (attempt_id,)).fetchall()
            if not owners:
                return
            if len(owners) != 1 or owners[0]["value"] is None:
                raise ConversationFailure("history_unavailable")
            flow_id, sid, end = owners[0]
            source = history_source(db, sid)
        after = 0
        while after < end:
            with transaction(self.root) as db:
                rows = db.execute("SELECT seq,item FROM history_items WHERE flow_id=? AND attempt_id=? "
                                  "AND seq>? AND seq<=? ORDER BY seq LIMIT 32", (flow_id, attempt_id, after, end)).fetchall()
                if not rows or history_source(db, sid) != source:
                    raise ConversationFailure("history_unavailable")
            for after, raw in rows:
                yield raw.encode() + b"\n"


def _key(session_id: str) -> str:
    return f"history/recorded/{session_id}"


def history_source(db: Connection, session_id: str) -> str | None:
    """Read the source identity in the current snapshot."""
    row = db.execute("SELECT value FROM kv WHERE key=?", (_key(session_id),)).fetchone()
    if row is None:
        return None
    # Older high-water marks and failure flags also identify the original SQLite source.
    return row[0] if row[0].startswith("recorded:") else "recorded"


def _insert(root: Path, session_id: str, batch: Sequence[tuple[HistoryItem, list[Attachment]]],
            flow_id: int, attempt_id: int) -> None:
    with transaction(root, write=True) as db:
        key = f"attempt/[{flow_id},{attempt_id}]"
        db.execute("INSERT OR IGNORE INTO kv VALUES (?,?)", (key, session_id))
        if db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()[0] != session_id:
            raise ConversationFailure("history_unavailable")
        seq = db.execute(
            "SELECT coalesce(max(seq),0) FROM session_items WHERE session_id=?", (session_id,),
        ).fetchone()[0]
        for item, attachments in batch:
            db.execute(
                "INSERT INTO history_items VALUES (?,?,?,?,?)",
                (flow_id, attempt_id, seq + 1, item.id, item.model_dump_json()),
            )
            seq += 1
            for position, ref in enumerate(attachments):
                db.execute("INSERT INTO history_attachments VALUES (?,?,?,?,?,?,?,?)",
                           (flow_id, attempt_id, seq, position, ref.name, ref.media_type, ref.handle, ref.link))


@dataclass(frozen=True)
class RecoveryBatch:
    binding: WorkspaceBinding
    attempt_id: int
    items: list[HistoryItem]
