"""Attempt-local, self-describing JSONL blocks and a rebuildable byte index."""

import asyncio
import fcntl
import hashlib
import os
from collections.abc import AsyncIterator
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path
from typing import BinaryIO
from uuid import uuid4

from pydantic import BaseModel

from app.contracts.conversation import ConversationFailure, HistoryPage
from app.controler.console.sync import drain


class Block(BaseModel):
    job: int
    origin: str
    live: bool
    start: str | None
    next_cursor: str
    end: str
    session: str
    offset: int
    length: int
    count: int
    digest: str
    previous: str | None


class Index(BaseModel):
    stamp: int = 0
    changed: int = 0
    blocks: list[Block] = []

    @property
    def size(self) -> int:
        return self.blocks[-1].offset + self.blocks[-1].length if self.blocks else 0


def _sync_directory(directory: Path) -> None:
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _open(stack: ExitStack, path: Path) -> BinaryIO:
    missing = []
    for parent in path.parents:
        if parent.exists():
            break
        missing.append(parent)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    for parent in reversed(missing):
        _sync_directory(parent.parent)
    file = stack.enter_context(
        open(path, "a+b", opener=lambda name, flags: os.open(name, flags | os.O_NOFOLLOW, 0o600))  # noqa: SIM115 - owned by the ExitStack
    )
    _sync_directory(path.parent)
    return file


def _save(path: Path, file: BinaryIO, index: Index) -> None:
    stat = os.fstat(file.fileno())
    index.stamp, index.changed = stat.st_mtime_ns, stat.st_ctime_ns
    data = index.model_dump_json().encode()
    tmp = path.with_suffix(f".{uuid4().hex}.tmp")
    try:
        with open(tmp, "xb", opener=lambda name, flags: os.open(name, flags, 0o600)) as out:
            out.write(hashlib.sha256(data).hexdigest().encode() + b" " + data)
            out.flush()
            os.fsync(out.fileno())
        os.replace(tmp, path.with_suffix(".idx"))
        _sync_directory(path.parent)
    finally:
        tmp.unlink(missing_ok=True)


def _load(path: Path) -> Index | None:
    try:
        raw = path.with_suffix(".idx").read_bytes()
        digest, _, data = raw.partition(b" ")
        if hashlib.sha256(data).hexdigest().encode() == digest:
            return Index.model_validate_json(data)
    except (FileNotFoundError, ValueError):
        pass
    return None


def _current(index: Index, stat: os.stat_result) -> bool:
    return (
        index.stamp == stat.st_mtime_ns
        and index.changed == stat.st_ctime_ns
        and index.size == stat.st_size
    )


def inspect(path: Path) -> Index | None:
    """Fast path for cached readers, including while a writer awaits the Worker."""
    index = _load(path)
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None if index else Index()
    if index and _current(index, stat):
        return index
    return None


def _decode(raw: bytes, offset: int) -> tuple[Block, HistoryPage]:
    # One JSON object per Worker byte window. Hash the full payload including
    # the native boundaries so loss of the sidecar cannot change provenance.
    prefix = b'{"sha256":"'
    if not raw.startswith(prefix) or not raw.endswith(b"}\n"):
        raise ValueError
    digest = raw[len(prefix) : len(prefix) + 64]
    marker = b'","block":'
    if not raw.startswith(marker, len(prefix) + 64):
        raise ValueError
    data = raw[len(prefix) + 64 + len(marker) : -2]
    if hashlib.sha256(data).hexdigest().encode() != digest:
        raise ValueError
    envelope = Envelope.model_validate_json(data)
    return envelope.block(offset, len(raw), digest.decode()), envelope.page


class Envelope(BaseModel):
    previous: str | None
    job: int
    origin: str
    live: bool
    start: str | None
    end: str
    page: HistoryPage

    def block(self, offset: int, length: int, digest: str) -> Block:
        if not self.page.next_cursor:
            raise ValueError
        return Block(
            job=self.job,
            origin=self.origin,
            live=self.live,
            start=self.start,
            end=self.end,
            next_cursor=self.page.next_cursor,
            session=self.page.session_id,
            offset=offset,
            length=length,
            count=len(self.page.items),
            digest=digest,
            previous=self.previous,
        )


def restore(path: Path, file: BinaryIO) -> Index:
    index = inspect(path)
    if index is not None:
        return index
    index = Index()
    file.seek(0)
    while raw := file.readline(4 * 1024 * 1024):
        try:
            block, _ = _decode(raw, index.size)
        except ValueError:
            break
        # Even without a sidecar a deleted middle line must break the prefix.
        if block.previous != (index.blocks[-1].digest if index.blocks else None):
            break
        index.blocks.append(block)
    file.truncate(index.size)
    os.fsync(file.fileno())
    _save(path, file, index)
    return index


def read(path: Path, block: Block) -> HistoryPage:
    with open(path, "rb", opener=lambda name, flags: os.open(name, flags | os.O_NOFOLLOW)) as file:
        file.seek(block.offset)
        raw = file.read(block.length)
    try:
        found, page = _decode(raw, block.offset)
        if found == block:
            return page
    except ValueError:
        pass
    raise ConversationFailure("history_unreadable")


def append(path: Path, file: BinaryIO, index: Index, envelope: Envelope) -> Block:
    data = envelope.model_dump_json(exclude={"page": {"snapshot_end"}}).encode()
    digest = hashlib.sha256(data).hexdigest()
    raw = b'{"sha256":"' + digest.encode() + b'","block":' + data + b"}\n"
    block = envelope.block(index.size, len(raw), digest)
    # The newline commits a whole, durable envelope during index recovery.
    file.write(raw[:-1])
    file.flush()
    os.fsync(file.fileno())
    file.write(b"\n")
    file.flush()
    os.fsync(file.fileno())
    index.blocks.append(block)
    _save(path, file, index)
    return block


@asynccontextmanager
async def writer(
    path: Path, expected: Index | None = None
) -> AsyncIterator[tuple[BinaryIO, Index]]:
    """Serialize one increment across controllers without holding a DB connection."""
    with ExitStack() as stack:
        file = await drain(asyncio.create_task(asyncio.to_thread(_open, stack, path)))
        async with asyncio.timeout(15):
            while True:
                try:
                    fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    await asyncio.sleep(0.05)
        stat = os.fstat(file.fileno())
        if expected is not None and (
            _current(expected, stat) or expected.size == stat.st_size == 0
        ):
            yield file, expected
        else:
            index = await drain(asyncio.create_task(asyncio.to_thread(restore, path, file)))
            yield file, index
