"""Merge controller activity with a contiguous prefix of each Attempt's history."""

import asyncio
import re
from datetime import datetime
from functools import partial
from pathlib import Path

from loguru import logger
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from app.contracts.console import (
    ActivityItem,
    ActivityPage,
    ConsoleFailure,
    ContentPage,
)
from app.contracts.conversation import ConversationFailure, HistoryItem, HistoryPage, HistoryQuery
from app.controler.console import history_file as files
from app.controler.console.history_file import Block, Envelope, Index
from app.controler.console.sync import ConsoleSynchronizer, drain
from app.controler.workers.conversation import ConversationBroker
from app.persistence.activity import ActivityCursor, ActivityStore
from app.persistence.console_page import worker_coverage
from app.persistence.database import Database
from app.persistence.job_history import JobHistoryStore, JobRange


def _timestamp(item: HistoryItem) -> datetime | None:
    if item.timestamp:
        try:
            value = datetime.fromisoformat(item.timestamp)
            if value.tzinfo is not None:
                return value
        except ValueError:
            pass
    return None


def _belongs(job: JobRange, block: Block) -> bool:
    # Numeric IDs may be reused after restoring a different database on this volume.
    return (
        job.job == block.job
        and job.origin == block.origin
        and (not job.source or job.source.session_id == block.session)
    )


def _sample(
    job: JobRange, blocks: list[Block], token: str | None, pinned: bool
) -> tuple[list[Block], int | None]:
    """A marker pins the sampled end, even if the last fetch stopped before that end."""
    if job.live:
        blocks = [b for b in blocks if b.live]
    if token == job.origin:
        return ([] if pinned and job.live else blocks), -1
    marker = next((i for i, block in enumerate(blocks) if block.digest == token), None)
    if pinned and job.live and marker is not None:
        end = blocks[marker].end
        for i in range(marker, len(blocks)):
            if blocks[i].next_cursor == end:
                return blocks[: i + 1], marker
    return blocks, marker


def _settled(job: JobRange, last: Block | None) -> bool:
    # A terminal without a locator is a visible gap, never a fetchable range.
    if job.gap and last is None:
        return True
    source = job.source
    return bool(
        source
        and source.end
        and (not last or _belongs(job, last))
        and (last.next_cursor if last else source.start) == source.end
    )


def _key(block: Block, i: int) -> str:
    return f"history:{block.job}:{block.offset:020}:{i:03}:{block.digest[:20]}"


def _position(item: ActivityItem) -> tuple[int, str]:
    return int(str(item.metadata["slot"])), item.key


def _matches(slot: int, key: str, position: ActivityCursor | None, backward: bool) -> bool:
    if not position:
        return True
    left, right = (slot, key), (position.slot, position.key)
    return (left < right if position.before else left <= right) == backward


def _pointer(job: JobRange, block: Block, i: int) -> ActivityItem:
    return ActivityItem(
        key=_key(block, i),
        version=job.slot if block.live else job.version,
        source="history_file",
        kind="history",
        attempt_id=job.attempt,
        occurred_at=job.started,
        updated_at=job.started,
        observed_at=job.started,
        author="worker",
        title="",
        body="",
        body_length=0,
        url=None,
        parent_key=None,
        deleted=False,
        prior=False,
        metadata={
            "slot": job.slot,
            "session_generation": job.generation,
            "session_id": block.session,
        },
    )


def _window(
    job: JobRange,
    blocks: list[Block],
    position: ActivityCursor | None,
    backward: bool,
    limit: int,
    pointers: dict[str, tuple[Block, int]],
) -> list[ActivityItem]:
    """Select only pointers in the requested byte interval, plus one paging seam."""
    result = []
    for block in reversed(blocks) if backward else blocks:
        if not block.count or not _matches(
            job.slot, _key(block, 0 if backward else block.count - 1), position, backward
        ):
            continue
        for i in reversed(range(block.count)) if backward else range(block.count):
            if _matches(job.slot, _key(block, i), position, backward):
                item = _pointer(job, block, i)
                result.append(item)
                pointers[item.key] = (block, i)
                if len(result) > limit:
                    return result
    return result


class JobHistory:
    def __init__(
        self,
        database: Database,
        broker: ConversationBroker,
        root: Path,
        console: ConsoleSynchronizer,
    ):
        self.store = JobHistoryStore(database)
        self.activity = ActivityStore(database)
        self.db = console.db
        self.broker = broker
        self.root = root

    def path(self, flow: int, attempt: int) -> Path:
        return self.root / f"flow-{flow}" / f"attempt-{attempt}.jsonl"

    async def index(self, flow: int, attempt: int) -> Index:
        path = self.path(flow, attempt)
        index = await asyncio.to_thread(files.inspect, path)
        if index is None:
            async with files.writer(path) as (_, index):
                return index
        return index

    async def run(self) -> None:
        """Claim one durable wakeup at a time. Failed claims become due again after the lease."""
        async with asyncio.TaskGroup() as tasks:
            for _ in range(2):
                tasks.create_task(self._drain_jobs())

    async def _drain_jobs(self) -> None:
        while True:
            try:
                due = await self.db(self.store.due)
                if not due:
                    await asyncio.sleep(1)
                    continue
                flow, target = due
                jobs = await self.db(partial(self.store.jobs, flow, 2**63 - 1))
                attempt = next(j.attempt for j in jobs if j.job == target)
                index = await self.index(flow, attempt)
                tails = {block.job: block for block in index.blocks}
                for job in jobs:
                    if job.attempt != attempt:
                        continue
                    last = tails.get(job.job)
                    if last and not _belongs(job, last):
                        break
                    if not _settled(job, last):
                        if job.live or not job.source:
                            break
                        block = await self.step(flow, job, index)
                        await self.db(
                            partial(
                                self.store.progress,
                                flow,
                                target,
                                job.job == target and _settled(job, block),
                            )
                        )
                        break
                    if job.job == target:
                        await self.db(partial(self.store.progress, flow, target, True))
                        break
            except (ConversationFailure, TimeoutError, OSError):
                continue
            except (DatabaseError, PoolTimeout, ValueError):
                logger.exception("History synchronization failed")
                await asyncio.sleep(1)

    async def step(self, flow: int, job: JobRange, expected: Index) -> Block | None:
        """Fetch one byte window. Recheck the prefix after acquiring the shared writer."""
        source = job.source
        if source is None:
            raise ConversationFailure("history_unavailable")
        path = self.path(flow, job.attempt)
        async with files.writer(path, expected) as (file, index):
            if index is not expected and index.blocks != expected.blocks:
                return None
            last = index.blocks[-1] if index.blocks and index.blocks[-1].job == job.job else None
            if last and not _belongs(job, last):
                raise ConversationFailure("history_unreadable")
            cursor = last.next_cursor if last else source.start
            continuing = last if last and last.end != cursor else None
            end = continuing.end if continuing else source.end
            query = HistoryQuery(
                session_id=source.session_id,
                cursor=cursor,
                end_cursor=end,
                limit=500,
                live_job_id=job.job if not end else None,
            )
            page = await self.broker.query(job.worker, query)
            end = end or page.snapshot_end
            if (
                not end
                or not page.next_cursor
                or page.status != "available"
                or page.session_id != source.session_id
            ):
                raise ConversationFailure("history_unavailable")
            continuation = HistoryQuery(
                session_id=source.session_id, cursor=page.next_cursor, end_cursor=end
            )
            if (
                continuation.end_position is None
                or continuation.position[0] < query.position[0]
                or page.has_more != (page.next_cursor != end)
            ):
                raise ConversationFailure("invalid_response")
            if page.next_cursor == cursor:
                if page.has_more or page.items:
                    raise ConversationFailure("invalid_response")
                return None
            if job.live and not continuing:
                current = await self.db(partial(self.store.jobs, flow, 2**63 - 1))
                if job not in current:
                    return None
            envelope = Envelope(
                job=job.job,
                origin=job.origin,
                live=continuing.live if continuing else job.live,
                start=cursor,
                end=end,
                page=page,
                previous=index.blocks[-1].digest if index.blocks else None,
            )
            return await drain(
                asyncio.create_task(asyncio.to_thread(files.append, path, file, index, envelope))
            )

    async def page(
        self,
        flow: int,
        *,
        cursor: str | None,
        backward: bool,
        snapshot: int | None,
        since: int | None,
        parent: str | None,
        limit: int,
        history_cursor: str | None = None,
    ) -> ActivityPage:
        read = partial(
            self.activity.page,
            flow,
            cursor=cursor,
            backward=backward,
            since=since,
            parent=parent,
            ordered=parent is None,
            limit=limit if parent is not None else limit + 1,
        )
        external = await self.db(partial(read, snapshot=snapshot))
        if parent is not None:
            return external
        jobs = await self.db(partial(self.store.jobs, flow, external.snapshot))
        position = ActivityCursor.decode(cursor) if cursor else None
        deadline = asyncio.get_running_loop().time() + 30
        sampled: set[int] = set()
        failed: set[int] = set()
        error = None
        retry_latest = False
        indexes: dict[int, Index] = {}
        unreadable: set[int] = set()
        last: dict[int, Block] = {}
        last_slot: dict[int, int] = {}
        pointers: dict[str, tuple[Block, int]] = {}
        matched: bool
        anchored: bool
        marker_job: int | None

        def include(job: JobRange, blocks: list[Block], marker: int | None = None) -> None:
            nonlocal matched, anchored, marker_job
            if marker is not None:
                matched = True
                marker_job = job.job
            if blocks:
                last[job.job] = blocks[-1]
            if job.live:
                page.history_cursor = blocks[-1].digest if blocks else job.origin
            if position and job.slot == position.slot:
                anchored |= any(
                    position.key.startswith(f"history:{b.job}:{b.offset:020}:")
                    and position.key.endswith(b.digest[:20])
                    for b in blocks
                )
            count = sum(b.count for b in blocks)
            page.total += count
            if since is not None and (job.version > since or marker_job == job.job):
                new = sum(b.count for b in blocks[marker + 1 :]) if marker is not None else count
                if new:
                    kind = "backfilled" if position and job.slot < position.slot else "new"
                    page.changes[kind] = page.changes.get(kind, 0) + new
            if not backward or not position or job.slot <= position.slot:
                last_slot[job.attempt] = max(last_slot.get(job.attempt, 0), job.slot)
            if position and (job.slot > position.slot if backward else job.slot < position.slot):
                return
            page.items.extend(_window(job, blocks, position, backward, limit, pointers))

        rebuild = True
        while True:
            if rebuild:
                # Only a concurrent publication invalidates the accumulated selection.
                page = external.model_copy(
                    update={"items": list(external.items), "changes": dict(external.changes)}
                )
                pointers.clear()
                last.clear()
                last_slot.clear()
                matched = not history_cursor
                anchored = not position or not position.key.startswith("history:")
                marker_job = None
                by_job: dict[int, list[Block]] = {}
                for attempt in dict.fromkeys(job.attempt for job in jobs):
                    if attempt not in indexes:
                        try:
                            indexes[attempt] = await self.index(flow, attempt)
                        except (TimeoutError, OSError, ConversationFailure):
                            indexes[attempt] = Index()
                            unreadable.add(attempt)
                    for entry in indexes[attempt].blocks:
                        by_job.setdefault(entry.job, []).append(entry)
                for job in jobs:
                    blocks = by_job.get(job.job, [])
                    if any(not _belongs(job, b) for b in blocks):
                        unreadable.add(job.attempt)
                        blocks = []
                    include(job, *_sample(job, blocks, history_cursor, snapshot is not None))
                rebuild = False
            pending: dict[int, JobRange] = {}
            missing = False
            for job in jobs:
                missing |= not job.live and not job.source
                if not _settled(job, last.get(job.job)):
                    pending.setdefault(job.attempt, job)
            page.history_pending = any(j.live or j.source for j in pending.values())
            if not anchored or not matched:
                raise ConsoleFailure("history_cursor_expired", 409)
            page.items.sort(key=_position)
            page.items = page.items[-limit - 1 :] if backward else page.items[: limit + 1]
            pointers = {i.key: pointers[i.key] for i in page.items if i.key in pointers}
            selected = page.items[-limit:] if backward else page.items[:limit]
            need = None
            more = len(page.items) > limit
            deferred_prefix = False
            # Select attempts in page order, but always fetch the first missing
            # block within the selected attempt. Later jobs may follow a comment.
            for job in reversed(pending.values()) if backward else pending.values():
                if job.attempt in failed or not job.source:
                    continue
                tail = last.get(job.job)
                continuing = bool(tail and tail.next_cursor != tail.end)
                if job.live and not continuing and (snapshot is not None or job.job in sampled):
                    continue
                if backward:
                    if position and job.slot >= position.slot:
                        continue
                    if (
                        len(selected) == limit
                        and last_slot[job.attempt] < _position(selected[0])[0]
                    ):
                        deferred_prefix = True
                        more = True
                        continue
                else:
                    if (
                        position
                        and last_slot[job.attempt] < position.slot
                        and (since is None or (not job.live and job.version <= since))
                    ):
                        # A growing job keeps its original slot even when a comment
                        # was displayed later. Refresh its range before returning since.
                        continue
                    if len(selected) == limit and job.slot >= _position(selected[-1])[0]:
                        more = True
                        continue
                if job.attempt in unreadable:
                    error = "history_unreadable"
                    continue
                need = job
                break
            if need is None:
                break
            try:
                async with asyncio.timeout_at(deadline):
                    added = await self.step(flow, need, indexes[need.attempt])
                if added is not None:
                    include(need, [added])
                else:
                    indexes.pop(need.attempt)
                    rebuild = True
                if need.live:
                    sampled.add(need.job)
                    if snapshot is None and added is None:
                        external = await self.db(partial(read, snapshot=None))
                        jobs = await self.db(partial(self.store.jobs, flow, external.snapshot))
            except (TimeoutError, OSError, ConversationFailure) as exc:
                error = error or (
                    exc.code
                    if isinstance(exc, ConversationFailure)
                    else "query_timeout"
                    if isinstance(exc, TimeoutError)
                    else "history_unreadable"
                )
                retry_latest |= need.live and not continuing
                failed.add(need.attempt)

        def encode(item: ActivityItem, before: bool = False) -> str:
            return ActivityCursor(
                flow=flow,
                snapshot=page.snapshot,
                time=item.occurred_at,
                key=item.key,
                parent=None,
                slot=_position(item)[0],
                before=before,
            ).encode()

        page.has_more = not backward and more
        page.next_cursor = encode(selected[-1]) if selected else cursor
        page.previous_cursor = None
        if backward and more:
            page.previous_cursor = (
                encode(page.items[-limit - 1])
                if len(page.items) > limit and not deferred_prefix
                else encode(selected[0], True)
            )
        page.items = selected
        page.error = error
        if retry_latest:
            page.history_cursor = None
        page.retry_latest = retry_latest
        if jobs:
            await self.hydrate(flow, page, pointers, missing)
        return page

    async def hydrate(
        self,
        flow: int,
        page: ActivityPage,
        pointers: dict[str, tuple[Block, int]],
        missing: bool = False,
        *,
        full: bool = False,
    ) -> None:
        cache: dict[tuple[int, int], HistoryPage] = {}
        visible = []
        replies = []
        truncated = False
        for item in page.items:
            if item.source == "history_file":
                assert item.attempt_id is not None
                block, i = pointers[item.key]
                key = item.attempt_id, block.offset
                try:
                    if key not in cache:
                        cache[key] = await asyncio.to_thread(
                            files.read, self.path(flow, item.attempt_id), block
                        )
                    record = cache[key].items[i]
                except (OSError, ConversationFailure):
                    page.error = "history_unreadable"
                    continue
                stamp = _timestamp(record)
                item.occurred_at = item.updated_at = stamp or item.occurred_at
                item.source = "worker"
                item.kind = record.kind
                item.author = record.role
                item.title = record.content.name or record.kind
                item.body = record.content.text or record.content.arguments or ""
                if (
                    record.role == "assistant"
                    and record.kind == "message"
                    and item.body.lstrip().startswith("{")
                ):
                    replies.append(item)
                item.metadata.update(
                    {
                        "attempt_id": item.attempt_id,
                        "record_id": record.id,
                        "role": record.role,
                        "source_truncated": record.truncated,
                        "timestamp_unknown": stamp is None,
                        "call_id": record.call_id,
                    }
                )
                truncated |= record.truncated
            visible.append(item)
        page.items = visible
        if replies:
            rendered = await self.db(
                partial(
                    self.activity.display_replies,
                    [r.body.replace("\0", "\\u0000") for r in replies],
                )
            )
            for reply, text in zip(replies, rendered, strict=True):
                reply.body = text
        for item in visible:
            if item.key in pointers:
                item.body_length = len(item.body)
                if not full:
                    item.body = item.body[:2000]
        if page.error:
            page.previous_cursor = page.next_cursor = None
        page.sources = worker_coverage(
            page.sources,
            pending=page.history_pending,
            error=page.error or ("history_unavailable" if missing else None),
            truncated=truncated,
        )

    async def versions(
        self,
        flow: int,
        key: str,
        cursor: str | None,
        snapshot: int | None,
        limit: int,
        *,
        full: bool = False,
    ) -> ActivityPage:
        page = await self.db(
            partial(
                self.activity.versions, flow, key, cursor=cursor, snapshot=snapshot, limit=limit
            )
        )
        match = re.fullmatch(r"history:([0-9]{1,19}):([0-9]{20}):([0-9]{3}):[0-9a-f]{20}", key)
        if not match or cursor:
            return page
        job_id, offset, i = map(int, match.groups())
        for job in await self.db(partial(self.store.jobs, flow, page.snapshot)):
            if job.job != job_id:
                continue
            try:
                index = await self.index(flow, job.attempt)
            except (OSError, TimeoutError, ConversationFailure):
                raise ConsoleFailure("history_unavailable", 503) from None
            for block in index.blocks:
                if (
                    block.offset == offset
                    and (not job.live or block.live)
                    and _belongs(job, block)
                    and i < block.count
                    and key == _key(block, i)
                ):
                    page.items = [_pointer(job, block, i)]
                    page.total = 1
                    await self.hydrate(flow, page, {key: (block, i)}, full=full)
                    return page
        return page

    async def content(
        self, flow: int, key: str, version: int, offset: int, limit: int, compare: bool
    ) -> ContentPage:
        if not key.startswith("history:") or compare:
            return await self.db(
                partial(self.activity.content, flow, key, version, offset, limit, compare=compare)
            )
        page = await self.versions(flow, key, None, version, 1, full=True)
        if page.error:
            raise ConsoleFailure("history_unavailable", 503)
        if not page.items or page.items[0].version != version:
            raise ConsoleFailure("content_not_found", 404)
        item = page.items[0]
        body = item.body
        if offset > len(body):
            raise ConsoleFailure("offset_invalid", 422)
        end = offset + limit
        return ContentPage(
            key=key,
            version=version,
            text=body[offset:end],
            total=len(body),
            next_offset=end if end < len(body) else None,
        )
