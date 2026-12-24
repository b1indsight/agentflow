"""Store and recover Codex history by Flow and Attempt."""

from __future__ import annotations

import asyncio
import fcntl
import os
from collections.abc import AsyncIterator, Awaitable, Generator, Iterable, Sequence
from contextlib import asynccontextmanager, nullcontext
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from sqlite3 import Error as SQLiteError
from tempfile import TemporaryFile
from threading import Event
from typing import TYPE_CHECKING

from loguru import logger

from app.contracts.conversation import Attachment, ConversationFailure, HistoryItem
from app.contracts.files import FileFailure
from app.domain.models import SessionBusy, WorkspaceBinding
from app.worker.agents.amp import AmpAttachment
from app.worker.agents.history_links import link_record
from app.worker.state.database import transaction
from app.worker.transfer import InlineMedia, WorkerFileService

if TYPE_CHECKING:
    from app.worker.agents.codex.history import CodexHistory

BATCH_ITEMS = 16


@dataclass(slots=True, eq=False)
class HistoryStore:
    """Share reads across turns. Only a store returned by recording() may append."""

    root: Path
    files: WorkerFileService
    _attempt: tuple[WorkspaceBinding, int] | None = field(default=None, init=False, repr=False)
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
                writer._attempt = None
                await _settle(writer._drain())

    async def _drain(self) -> None:
        async with self._writes:
            pass

    async def append(self, items: Iterable[HistoryItem]) -> None:
        """Append new items to the bound attempt in source order."""
        async with self._writes:
            if self._attempt is None:
                raise RuntimeError("history writer unavailable")
            binding, attempt_id = self._attempt
            if self._failed:
                return
            try:
                iterator = iter(items)
                while batch := await _settle(asyncio.to_thread(list, islice(iterator, BATCH_ITEMS))):
                    pending = await _settle(asyncio.to_thread(self._pending, binding.flow_id, attempt_id, batch))
                    if pending:
                        rows = await self._link_batch(pending)
                        await _settle(asyncio.to_thread(
                            _insert, self.root, rows, binding.flow_id, attempt_id,
                        ))
            except (ConversationFailure, OSError, TypeError, ValueError, RuntimeError, SQLiteError) as error:
                self._failed = True
                logger.error("Stopped recording history for attempt {} ({})", attempt_id, type(error).__name__)

    async def register_files(self, path: Path | InlineMedia | AmpAttachment) -> str:
        """Validate a file in this attempt's workspace and return its private handle."""
        if self._attempt is None:
            raise FileFailure("file_not_found")
        if isinstance(path, AmpAttachment):
            return await self.files.register(path.model_dump(mode="json"), "amp")
        if not isinstance(path, (Path, InlineMedia)):
            raise FileFailure("file_not_found")
        return await self.files.register_history(path, self._attempt[0])

    async def _link_batch(self, items: Sequence[HistoryItem]) -> list[tuple[HistoryItem, list[Attachment]]]:
        deadline = asyncio.get_running_loop().time() + 10
        return [await link_record(item, self.register_files, deadline=deadline) for item in items]

    def _pending(self, flow_id: int, attempt_id: int, items: list[HistoryItem]) -> list[HistoryItem]:
        """Avoid publishing files again for already committed events, including turn summaries."""
        pending: dict[str, HistoryItem] = {}
        for item in items:
            if item.id.startswith("file:"):
                raise ValueError("file records require a complete rebuild")
            pending.setdefault(item.id, item)
        with transaction(self.root) as db:
            for key, in db.execute(
                "SELECT source_key FROM history_items WHERE flow_id=? AND attempt_id=? AND source_key IN ("
                + ",".join("?" for _ in pending) + ")", (flow_id, attempt_id, *pending),
            ):
                pending.pop(key, None)
        return list(pending.values())

    def page_attempt(self, flow_id: int, attempt_id: int, after_seq: int, limit: int) -> list[tuple[int, HistoryItem]]:
        """Read the requested assignment in sequence order."""
        with transaction(self.root) as db:
            rows = db.execute("SELECT seq,item FROM history_items WHERE flow_id=? AND attempt_id=? "
                              "AND seq>? ORDER BY seq LIMIT ?",
                              (flow_id, attempt_id, after_seq, limit))
            return [(seq, HistoryItem.model_validate_json(raw)) for seq, raw in rows]

    def export_jsonl(
        self, attempt_id: int, *, offset: int = 0, limit: int = -1,
        attachments: dict[str, list[Attachment]] | None = None,
    ) -> Generator[bytes]:
        """Export a snapshot. Online readers request a slice and its private handles."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        # A console page is consumed synchronously. Offline exports can pause between yields.
        with TemporaryFile() if limit < 0 else nullcontext() as snapshot:
            with transaction(self.root) as db:
                count, flows = db.execute("SELECT count(*),count(DISTINCT flow_id) FROM history_items "
                                          "WHERE attempt_id=?", (attempt_id,)).fetchone()
                if flows > 1:
                    raise ConversationFailure("history_unavailable")
                if offset > count:
                    raise ConversationFailure("cursor_invalid")
                rows = db.execute("SELECT flow_id,seq,source_key,item FROM history_items WHERE attempt_id=? "
                                  "ORDER BY seq LIMIT ? OFFSET ?", (attempt_id, limit, offset))
                for flow_id, seq, key, raw in rows:
                    if attachments is not None:
                        refs = db.execute("SELECT handle,name,media_type,link FROM history_attachments "
                                          "WHERE flow_id=? AND attempt_id=? AND seq=? ORDER BY position",
                                          (flow_id, attempt_id, seq))
                        attachments[key] = [Attachment(*ref) for ref in refs]
                    line = raw.encode() + b"\n"
                    if snapshot is None:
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
                binding, attempt_id = attempt
                original = path.stat()
                items = self.history.from_file(path)
                rows = []
                while batch := await _settle(asyncio.to_thread(list, islice(items, BATCH_ITEMS))):
                    rows.extend(await writer._link_batch(batch))
                if not rows:
                    raise ConversationFailure("history_unavailable")
                abort = Event()
                write = asyncio.to_thread(_insert, writer.root, rows, binding.flow_id, attempt_id,
                                          replace=(path, original, abort))
                await _settle(write, abort=abort)
        except SessionBusy as error:
            raise ConversationFailure("query_busy") from error
        except (OSError, ValueError, RecursionError, SQLiteError, OverflowError) as error:
            raise ConversationFailure("history_unavailable") from error


def _insert(root: Path, batch: Sequence[tuple[HistoryItem, list[Attachment]]],
            flow_id: int, attempt_id: int, *, replace: tuple[Path, os.stat_result, Event] | None = None) -> None:
    with transaction(root, write=True) as db:
        if replace:
            db.execute("DELETE FROM history_items WHERE flow_id=? AND attempt_id=?", (flow_id, attempt_id))
        last_seq = db.execute(
            "SELECT coalesce(max(seq),0) FROM history_items WHERE flow_id=? AND attempt_id=?", (flow_id, attempt_id),
        ).fetchone()[0]
        for seq, (item, attachments) in enumerate(batch, last_seq + 1):
            db.execute("INSERT INTO history_items VALUES (?,?,?,?,?)",
                       (flow_id, attempt_id, seq, item.id, item.model_dump_json()))
            for position, ref in enumerate(attachments):
                db.execute("INSERT INTO history_attachments VALUES (?,?,?,?,?,?,?,?)",
                           (flow_id, attempt_id, seq, position, ref.name, ref.media_type, ref.handle, ref.link))
        if replace:
            rollout, original, abort = replace
            current = rollout.stat()
            if (not os.path.samestat(original, current) or original.st_size != current.st_size
                    or original.st_mtime_ns != current.st_mtime_ns or original.st_ctime_ns != current.st_ctime_ns):
                raise ConversationFailure("history_unavailable")
            if abort.is_set():
                raise asyncio.CancelledError


async def _settle[T](work: Awaitable[T], *, abort: Event | None = None) -> T:
    """Hold the flow lock until in-flight work settles."""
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
