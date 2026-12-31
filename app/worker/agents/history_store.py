"""Store and recover Codex history by Flow and Attempt."""

from __future__ import annotations

import asyncio
import fcntl
import os
from collections.abc import AsyncIterator, Awaitable, Generator, Iterable, Sequence
from contextlib import asynccontextmanager, closing, nullcontext
from dataclasses import dataclass, field
from itertools import batched
from pathlib import Path
from sqlite3 import Connection
from sqlite3 import Error as SQLiteError
from tempfile import TemporaryFile
from threading import Event
from typing import TYPE_CHECKING, Literal, cast, overload

from loguru import logger

from app.contracts.conversation import Attachment, ConversationFailure, HistoryItem
from app.contracts.files import FileFailure
from app.domain.models import WorkspaceBinding
from app.worker.agent_models import SessionBusy
from app.worker.agents.history_file import AmpAttachmentURL
from app.worker.agents.history_links import link_record
from app.worker.async_utils import shield_join
from app.worker.state.database import transaction
from app.worker.state.history import decode_history_item, encode_history_item, insert_history_row
from app.worker.transfer import InlineMedia, WorkerFileService

if TYPE_CHECKING:
    from app.worker.agents.codex.history import CodexHistory

BATCH_ITEMS = 16

# SQLite parameters only: source key, serialized UTF-8 and the applied attachments.
type _Insert = tuple[str, bytes, list[Attachment]]


def _attachments(db: Connection, flow_id: int, attempt_id: int, seq: int) -> list[Attachment]:
    refs = db.execute("SELECT handle,name,media_type,link FROM history_attachments "
                      "WHERE flow_id=? AND attempt_id=? AND seq=? ORDER BY position",
                      (flow_id, attempt_id, seq))
    return [Attachment(*ref) for ref in refs]


@dataclass(slots=True, eq=False)
class HistoryStore:
    """Share reads across turns. Only a store returned by recording() may append."""

    root: Path
    files: WorkerFileService
    _attempt: tuple[WorkspaceBinding, int] | None = field(default=None, init=False, repr=False)
    _closing: bool = field(default=False, init=False, repr=False)
    _failed: bool = field(default=False, init=False, repr=False)
    _writes: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    @asynccontextmanager
    async def recording(self, binding: WorkspaceBinding, attempt_id: int) -> AsyncIterator[HistoryStore]:
        """Keep recovery out of the flow until all in-flight appends finish."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        writer = HistoryStore(self.root, self.files)
        writer._attempt = binding, attempt_id
        self.root.mkdir(parents=True, exist_ok=True)
        path = self.root / f"history-flow-{binding.flow_id}.lock"
        with os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600), "r+b") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise SessionBusy("query_busy") from None
            try:
                yield writer
            finally:
                # Reject queued appends now, but keep the active batch bound through commit.
                writer._closing = True
                await _settle(writer._drain())

    async def _drain(self) -> None:
        async with self._writes:
            self._attempt = None

    async def append(self, items: Iterable[HistoryItem]) -> None:
        """Append new items to the bound attempt in source order."""
        async with self._writes:
            if self._closing or self._attempt is None:
                raise RuntimeError("history writer unavailable")
            binding, attempt_id = self._attempt
            if self._failed:
                return
            try:
                batches = batched(items, BATCH_ITEMS)
                while batch := await _settle(asyncio.to_thread(next, batches, ())):
                    pending = await _settle(asyncio.to_thread(self._pending, binding.flow_id, attempt_id, batch))
                    if pending:
                        rows = await self._link_batch(pending, live=True)
                        await _settle(asyncio.to_thread(self._insert, rows))
            except (ConversationFailure, OSError, TypeError, ValueError, RuntimeError, SQLiteError) as error:
                self._failed = True
                logger.error("Stopped recording history for attempt {} ({})", attempt_id, type(error).__name__)

    async def register_files(self, path: Path | InlineMedia | AmpAttachmentURL) -> str:
        """Validate a file in this attempt's workspace and return its private handle."""
        if self._attempt is None:
            raise FileFailure("file_not_found")
        if isinstance(path, AmpAttachmentURL):
            return await self.files.register_console(path.model_dump(mode="json"), "amp")
        if not isinstance(path, (Path, InlineMedia)):
            raise FileFailure("file_not_found")
        return await self.files.register_history(path, self._attempt[0])

    async def _link_batch(self, items: Sequence[HistoryItem], *, live: bool) -> list[_Insert]:
        deadline = asyncio.get_running_loop().time() + 10
        rows = []
        for item in items:
            linked = await link_record(item, self.register_files, deadline=deadline, live=live)
            raw, refs = await asyncio.to_thread(encode_history_item, linked)
            rows.append((linked.id, raw, refs))
        return rows

    def _pending(self, flow_id: int, attempt_id: int, items: Sequence[HistoryItem]) -> list[HistoryItem]:
        """Avoid publishing files again for already committed events, including turn summaries."""
        pending: dict[str, HistoryItem] = {}
        for item in items:
            if item.id.startswith("file:"):
                raise ValueError("file records require a complete rebuild")
            pending.setdefault(item.id, item)
        with transaction(self.root) as db:
            params = ",".join("?" for _ in pending)
            sql = f"SELECT source_key FROM history_items WHERE flow_id=? AND attempt_id=? AND source_key IN ({params})"
            for key, in db.execute(sql, (flow_id, attempt_id, *pending)):
                pending.pop(key, None)
        return list(pending.values())

    def _insert(self, batch: Sequence[_Insert], *, replace: tuple[Path, os.stat_result, Event] | None = None) -> None:
        """Append or atomically replace only the attempt bound by recording()."""
        if self._attempt is None:
            raise RuntimeError("history writer unavailable")
        binding, attempt_id = self._attempt
        flow_id = binding.flow_id
        with transaction(self.root, write=True) as db:
            if replace:
                db.execute("DELETE FROM history_items WHERE flow_id=? AND attempt_id=?", (flow_id, attempt_id))
            seq = db.execute(
                "SELECT seq+length(CAST(item AS BLOB))+1 FROM history_items WHERE flow_id=? AND attempt_id=? "
                "ORDER BY seq DESC LIMIT 1", (flow_id, attempt_id),
            ).fetchone()
            start = seq[0] if seq else 0
            for row in batch:
                start = insert_history_row(db, flow_id, attempt_id, start, *row)
            if replace:
                rollout, original, abort = replace
                current = rollout.stat()
                if (not os.path.samestat(original, current) or original.st_size != current.st_size
                        or original.st_mtime_ns != current.st_mtime_ns or original.st_ctime_ns != current.st_ctime_ns):
                    raise ConversationFailure("history_unavailable")
                if abort.is_set():
                    raise asyncio.CancelledError

    def _rows(
        self, attempt_id: int, offset: int, limit: int, with_attachments: bool,
    ) -> Generator[tuple[str, list[Attachment], bool]]:
        """Count and read the same snapshot, without fetching a lookahead row."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        with transaction(self.root) as db:
            count, flows = db.execute("SELECT count(*),count(DISTINCT flow_id) FROM history_items "
                                      "WHERE attempt_id=?", (attempt_id,)).fetchone()
            if flows > 1:
                raise ConversationFailure("history_unavailable")
            if not 0 <= offset <= count:
                raise ConversationFailure("cursor_invalid")
            rows = db.execute("SELECT flow_id,seq,item FROM history_items WHERE attempt_id=? "
                              "ORDER BY seq LIMIT ? OFFSET ?", (attempt_id, limit, offset))
            for index, (flow_id, seq, raw) in enumerate(rows, start=offset + 1):
                refs = _attachments(db, flow_id, attempt_id, seq) if with_attachments else []
                yield raw, refs, index < count

    def recent_items(self) -> Generator[HistoryItem]:
        """Stream the recording's history newest first without loading attachments."""
        if self._attempt is None:
            raise RuntimeError("history writer unavailable")
        binding, attempt_id = self._attempt
        try:
            with transaction(self.root) as db:
                rows = db.execute("SELECT item FROM history_items WHERE flow_id=? AND attempt_id=? ORDER BY seq DESC",
                                  (binding.flow_id, attempt_id))
                for raw, in rows:
                    yield decode_history_item(raw)
        except (OSError, SQLiteError, TypeError, ValueError, OverflowError, RecursionError) as error:
            raise ConversationFailure("history_unreadable") from error

    def read_items(self, attempt_id: int, *, offset: int, limit: int,
                   with_attachments: bool) -> Generator[tuple[HistoryItem, bool]]:
        """Yield items and whether another stored row follows, including beyond the limit."""
        try:
            with closing(self._rows(attempt_id, offset, limit, with_attachments)) as rows:
                for raw, refs, more in rows:
                    item = decode_history_item(raw)
                    item._attachments = refs
                    yield item, more
        except (OSError, SQLiteError, TypeError, ValueError, OverflowError, RecursionError) as error:
            raise ConversationFailure("history_unreadable") from error

    @overload
    def export_jsonl(self, attempt_id: int, *, offset: int = 0, limit: int = -1) -> Generator[bytes]: ...

    @overload
    def export_jsonl(self, attempt_id: int, *, offset: int, limit: int,
                     with_attachments: Literal[True]) -> Generator[tuple[bytes, list[Attachment]]]: ...

    def export_jsonl(self, attempt_id: int, *, offset: int = 0, limit: int = -1,
                     with_attachments: bool = False) -> Generator[bytes | tuple[bytes, list[Attachment]]]:
        """Export complete JSONL lines, optionally paired with their private references."""
        # Offline exports can pause between yields, so release the read lock first.
        with TemporaryFile() if limit < 0 and not with_attachments else nullcontext() as snapshot:
            with closing(self._rows(attempt_id, offset, limit, with_attachments)) as rows:
                for raw, refs, _ in rows:
                    line = raw.encode() + b"\n"
                    if with_attachments:
                        yield line, refs
                    elif snapshot is None:
                        yield line
                    else:
                        snapshot.write(line)
            if snapshot is not None:
                snapshot.seek(0)
                yield from snapshot


@dataclass(frozen=True)
class HistoryRecovery:
    """Restore one attempt from its trusted Codex rollout."""

    store: HistoryStore
    history: CodexHistory

    async def recover(self, path: Path, attempt: tuple[WorkspaceBinding, int]) -> None:
        """Use the same (binding, attempt_id) pair as live recording."""
        try:
            async with self.store.recording(*attempt) as writer:
                original = path.stat()
                batches = batched(self.history.from_file(path), BATCH_ITEMS)
                rows = []
                while batch := await _settle(asyncio.to_thread(next, batches, ())):
                    rows.extend(await writer._link_batch(batch, live=False))
                if not rows:
                    raise ConversationFailure("history_unavailable")
                abort = Event()
                write = asyncio.to_thread(writer._insert, rows, replace=(path, original, abort))
                await _settle(write, abort=abort)
        except SessionBusy as error:
            raise ConversationFailure("query_busy") from error
        except (OSError, ValueError, RecursionError, SQLiteError, OverflowError) as error:
            raise ConversationFailure("history_unavailable") from error


async def _settle[T](work: Awaitable[T], *, abort: Event | None = None) -> T:
    """Hold the flow lock until in-flight work settles."""
    task = asyncio.ensure_future(work)
    cancelled = False

    def on_cancel() -> None:
        nonlocal cancelled
        cancelled = True
        if abort is not None:
            abort.set()

    try:
        result, _ = await shield_join(task, on_cancel=on_cancel)
    finally:
        if cancelled:
            raise asyncio.CancelledError
    if task.cancelled():
        raise asyncio.CancelledError
    return cast(T, result)
