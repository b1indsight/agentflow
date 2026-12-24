"""Store and recover Codex history by Flow and Attempt."""

from __future__ import annotations

import asyncio
import fcntl
import os
from collections.abc import AsyncIterator, Iterable, Iterator, Sequence
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from sqlite3 import Error as SQLiteError
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Event

from loguru import logger

from app.contracts.conversation import Attachment, ConversationFailure, HistoryItem
from app.contracts.files import FileFailure
from app.domain.models import SessionBusy, WorkspaceBinding
from app.worker.agents.history_links import link_record
from app.worker.state.database import transaction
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
    _writes: asyncio.Lock = field(default_factory=asyncio.Lock, init=False, repr=False)

    @asynccontextmanager
    async def recording(self, binding: WorkspaceBinding, attempt_id: int) -> AsyncIterator[HistoryStore]:
        """Keep recovery out of the flow until all in-flight appends finish."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        writer = HistoryStore(self.root, self.files)
        writer._attempt = binding, attempt_id
        with self._exclusive(binding.flow_id):
            try:
                yield writer
            finally:
                writer._attempt = None
                await settle_history(writer._drain())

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
                while batch := await settle_history(asyncio.to_thread(list, islice(iterator, BATCH_ITEMS))):
                    pending = await settle_history(asyncio.to_thread(self._pending, binding.flow_id, attempt_id, batch))
                    if pending:
                        rows = await self._link_batch(pending)
                        await settle_history(asyncio.to_thread(
                            _insert, self.root, rows, binding.flow_id, attempt_id,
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
    def _exclusive(self, flow_id: int) -> Iterator[None]:
        """Recovery can replace multiple attempts of the same flow."""
        self.root.mkdir(parents=True, exist_ok=True)
        path = self.root / f"history-flow-{flow_id}.lock"
        # Keep the inode stable across releases. Closing the descriptor releases the lock on exit.
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise SessionBusy("query_busy") from None
            yield
        finally:
            os.close(fd)

    async def _rebuild(
        self, flow_id: int, rollout: Path, batches: AsyncIterator[RecoveryBatch],
    ) -> None:
        """Consume the entire verified stream under lock without exposing a staging writer."""
        with self._exclusive(flow_id):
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
                        _insert, stage, rows, batch.binding.flow_id, batch.attempt_id,
                    ))
                if not offset:
                    raise ConversationFailure("history_unavailable")
                abort = Event()
                publish = asyncio.to_thread(self._replace, stage, rollout, original, abort)
                await settle_history(publish, abort=abort)

    def _replace(self, stage: Path, rollout: Path, original: os.stat_result, abort: Event) -> None:
        """Replace only the assignments explicitly supplied for recovery."""
        with transaction(self.root, write=True) as db:
            db.execute("ATTACH DATABASE ? AS staged", (str(stage / "worker.sqlite3"),))
            db.execute("DELETE FROM main.history_items WHERE (flow_id, attempt_id) IN "
                       "(SELECT flow_id, attempt_id FROM staged.history_items)")
            for table in ("history_items", "history_attachments"):
                db.execute(f"INSERT INTO main.{table} SELECT * FROM staged.{table}")
            current = rollout.stat()
            if (not os.path.samestat(original, current) or original.st_size != current.st_size
                    or original.st_mtime_ns != current.st_mtime_ns or original.st_ctime_ns != current.st_ctime_ns):
                raise ConversationFailure("history_unavailable")
            if abort.is_set():
                raise asyncio.CancelledError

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

    def export_jsonl(self, attempt_id: int) -> Iterator[bytes]:
        """Snapshot one attempt without holding the worker database open across yields."""
        if type(attempt_id) is not int or attempt_id <= 0:
            raise ValueError("invalid history attempt")
        with TemporaryFile() as snapshot:
            with transaction(self.root) as db:
                if db.execute("SELECT 1 FROM history_items WHERE attempt_id=? GROUP BY flow_id LIMIT 1 OFFSET 1",
                              (attempt_id,)).fetchone():
                    raise ConversationFailure("history_unavailable")
                rows = db.execute("SELECT item FROM history_items WHERE attempt_id=? ORDER BY seq", (attempt_id,))
                snapshot.writelines(raw.encode() + b"\n" for raw, in rows)
            snapshot.seek(0)
            yield from snapshot


def _insert(root: Path, batch: Sequence[tuple[HistoryItem, list[Attachment]]],
            flow_id: int, attempt_id: int) -> None:
    with transaction(root, write=True) as db:
        seq = db.execute(
            "SELECT coalesce(max(seq),0) FROM history_items WHERE flow_id=? AND attempt_id=?", (flow_id, attempt_id),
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
