"""Route conversation reads to the owning worker's live connection."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path

from pydantic import ValidationError

from app.communication.gateway import Gateway
from app.communication.requests import BoundedQueryBroker
from app.contracts.conversation import (
    ConversationFailure,
    ConversationPage,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
    SessionHistory,
)
from app.contracts.protocol.common import call_header
from app.contracts.protocol.messages import ServerMessageUnion, WorkerMessageUnion
from app.contracts.protocol.queries import ConversationQuery, ConversationResult, HistoryArguments
from app.contracts.protocol.tools import FlowHistoryPage, FlowHistoryQuery
from app.controler.workers.history import (
    AttemptIdentity,
    HistoryCursors,
    HistorySource,
    HistoryWindows,
)
from app.controler.workflow.service import FlowReadOnly
from app.domain.models import Attempt
from app.persistence.activity import ActivityStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.jobs import JobStore


class ConversationBroker(BoundedQueryBroker[ConversationFailure]):
    """Own bounded history query waiters; Dispatcher correlates replies on their originating connection."""

    def __init__(self, peers: Gateway[WorkerMessageUnion, ServerMessageUnion]) -> None:
        # Amp export allows 20s, followed by up to 9s of descendant/process cleanup.
        super().__init__(peers, error_type=ConversationFailure, timeout=30.0)

    async def query(self, worker_id: str, query: HistoryQuery) -> HistoryPage:
        request = ConversationQuery(
            **call_header(), method="worker.history", arguments=HistoryArguments(**query.model_dump()),
        )
        response, message = await self.request(worker_id, request, ConversationResult)
        return self._validated(request, response, message)

    def _validated(
        self,
        request: ConversationQuery,
        response: ConversationResult,
        message: WorkerMessageUnion,
    ) -> HistoryPage:
        """Correlation alone does not make a worker's history page safe to expose."""
        if response.reply_to != request.message_id:
            raise ConversationFailure("invalid_response")
        if response.error is not None:
            raise ConversationFailure(response.error)
        page = response.page
        assert page is not None
        # Other results sharing the delivery do not consume this page's byte allowance.
        selected = message.model_copy(update={"payload": [response]})
        if (
            page.session_id != request.arguments.session_id
            or len(page.items) > request.arguments.limit
            or len(selected.model_dump_json().encode()) > 512 * 1024
            or (page.has_more and page.next_cursor is None)
            or any(not item.id.startswith(f"{page.session_id}:") for item in page.items)
        ):
            raise ConversationFailure("invalid_response")
        try:
            HistoryQuery(session_id=page.session_id, cursor=page.next_cursor)
        except (ConversationFailure, ValidationError) as exc:
            raise ConversationFailure("invalid_response") from exc
        return page


class WorkerHistory:
    """Worker transport for ingestion only. Consumers cannot read these pages."""

    def __init__(
        self, service: ConversationService, target: Attempt, *, observed: str | None = None, worker: str | None = None,
    ) -> None:
        self._service = service
        self.identity = AttemptIdentity(target.id, target.codex_session_id or observed, target.session_generation)
        self._worker_id = worker
        self.provisional = bool(observed)

    @property
    def archive_key(self) -> str | None:
        """Codex stores each attempt independently. Native backends share session files."""
        if not self.identity.session_id:
            return None
        query = self._query()
        if query.session_id.startswith(("T-", "agy-")):
            return query.session_id
        return f"attempt:{query.attempt_id}"

    def _query(self, cursor: str | None = None, limit: int = 100) -> HistoryQuery:
        if not self.identity.session_id:
            raise ConversationFailure("no_session")
        try:
            return HistoryQuery(
                session_id=self.identity.session_id, attempt_id=self.identity.attempt_id,
                cursor=cursor, limit=limit, read_only=self.provisional,
            )
        except ValidationError as exc:
            raise ConversationFailure("cursor_invalid" if cursor is not None else "history_unreadable") from exc

    async def read(self, cursor: str | None = None, limit: int = 100) -> HistoryPage:
        query = self._query(cursor, limit)
        if self._worker_id is None:
            self._worker_id = await asyncio.to_thread(self._service.attempts.session_worker, self.identity.attempt_id)
            if self._worker_id is None:
                raise ConversationFailure("worker_unavailable")
        page = await self._service.broker.query(self._worker_id, query)
        if page.has_more and (not page.next_cursor or page.next_cursor == cursor):
            raise ConversationFailure("cursor_invalid")
        return page


class ConversationService:
    """Serve published activity, authorized Attempt reads and live Worker ingestion."""

    def __init__(self, broker: ConversationBroker, *, database: Database, history_root: Path | None = None) -> None:
        self.sync_history: Callable[[int, Callable[[], Awaitable[None]] | None], Awaitable[None]] | None = None
        self.activity = ActivityStore(database, history_root)
        self.jobs = JobStore(database)
        self.attempts = AttemptStore(database)
        self.flows = FlowStore(database)
        self.broker = broker
        self._cursors = HistoryCursors()

    def _resolve(self, flow_id: int, include_observed: bool = False) -> tuple[str | None, list[WorkerHistory]]:
        flow = self.flows.get_flow(flow_id)
        if flow is None:
            raise ConversationFailure("flow_not_found")
        if flow.history_only:
            raise FlowReadOnly()
        execution = self.flows.get_flow_execution(flow_id)
        if execution is None:
            return None, []
        attempts: dict[str, WorkerHistory] = {}
        for attempt in self.attempts.list_attempts(flow_id):
            window = WorkerHistory(self, attempt)
            if include_observed and attempt.id == flow.current_attempt_id and not attempt.codex_session_id:
                observed = self.jobs.observed_session(attempt.id, execution)
                if observed:
                    window = WorkerHistory(self, attempt, observed=observed, worker=execution.worker_id)
            if key := window.archive_key:
                attempts.setdefault(key, window)
        if len(attempts) > 128:
            raise ConversationFailure("history_limit")
        return execution.worker_id, list(attempts.values())

    async def read_flow_history(
        self, query: FlowHistoryQuery, resolve: Callable[[], HistorySource],
    ) -> FlowHistoryPage:
        return await HistoryWindows.read_history(self, query, self._cursors, resolve)

    async def iter_items(self, attempt_id: int) -> AsyncIterator[HistoryItem]:
        """Read the selected Attempt without traversing earlier or later Attempts."""
        attempt = await asyncio.to_thread(self.attempts.get_attempt, attempt_id)
        if not attempt:
            raise ConversationFailure("no_session")
        identity = AttemptIdentity(attempt.id, attempt.codex_session_id, attempt.session_generation)
        window = await HistoryWindows.open(self, attempt.flow_id, identity)
        async for item in window.iter_items():
            yield item

    async def read(
        self, flow_id: int, cursor: str | None, limit: int, *, include_observed: bool = False,
    ) -> ConversationPage:
        """Read one session per sync page; control owns cross-session continuation."""
        worker_id, attempts = await asyncio.to_thread(self._resolve, flow_id, include_observed)
        if worker_id is None or not attempts:
            if cursor:
                raise ConversationFailure("cursor_invalid")
            return ConversationPage(
                flow_id=flow_id,
                unavailable_reason="no_worker" if worker_id is None else "no_session",
            )
        fingerprint = hashlib.sha256(
            json.dumps(
                ["observed-v1" if any(w.provisional for w in attempts) else "file-links-v4-revision-context", flow_id,
                 [window.identity for window in attempts]]
            ).encode()
        ).hexdigest()
        # Invalidate pre-link archive checkpoints once, using the existing bounded
        # cursor-invalid recovery. The worker's native cursor/digest never changes.
        index, inner_cursor = 0, None
        if cursor is not None:
            try:
                data = json.loads(base64.b64decode(cursor, altchars=b"-_", validate=True))
                if not isinstance(data, list) or len(data) != 3:
                    raise ValueError("invalid flow cursor")
                scope, index, inner_cursor = data
                if include_observed and scope != fingerprint:
                    # Replay the full projection when an observed session is confirmed.
                    scope, index, inner_cursor = fingerprint, 0, None
                if (
                    scope != fingerprint
                    or type(index) is not int
                    or not 0 <= index < len(attempts)
                    or (inner_cursor is not None and not isinstance(inner_cursor, str))
                ):
                    raise ValueError("invalid flow cursor scope")
            except (ValueError, TypeError) as exc:
                raise ConversationFailure("cursor_invalid") from exc
        window = attempts[index]
        gap = None
        try:
            page = await window.read(inner_cursor, limit)
        except ConversationFailure as exc:
            if exc.code not in ("worker_unavailable", "history_unavailable") or index + 1 == len(attempts):
                raise
            # Persist the historical gap and advance; the live tail retains its retry semantics.
            gap = exc.code
            page = None
        if window.provisional and page:
            for item in page.items:
                item._anonymous_id = item.call_id
        # Only control attaches trusted Flow/Attempt attribution to worker records.
        attribution = window.identity._asdict()
        next_index, next_inner = index, page.next_cursor if page else None
        has_more = page.has_more if page else False
        if not has_more and index + 1 < len(attempts):
            next_index, next_inner, has_more = index + 1, None, True
        # At the final session, retain its EOF cursor so later polls see appended records.
        next_cursor = base64.urlsafe_b64encode(
            json.dumps(
                [fingerprint, next_index, next_inner],
            ).encode()
        ).decode()
        return ConversationPage(
            flow_id=flow_id,
            items=page.items if page else [],
            sessions=[
                SessionHistory.model_validate(
                    {
                        **attribution,
                        "status": page.status if page else gap,
                        "starts_at_beginning": inner_cursor is None,
                        "reached_end": page is not None and not page.has_more,
                    }
                )
            ],
            next_cursor=next_cursor,
            has_more=has_more,
        )
