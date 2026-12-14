"""Replayable owner-console SSE, woken by committed application events."""

import asyncio
import json
from collections import deque
from collections.abc import AsyncGenerator
from contextlib import suppress
from itertools import pairwise
from time import time, time_ns
from uuid import uuid4

from app.contracts.protocol.execution import AgentUsage
from app.domain.models import Flow, Job, JobState
from app.plugins.hookspecs import hookimpl

KEEP_ALIVE_SECONDS = 15
REPLAY_LIMIT = 256
READY = "event: ready\ndata: {}\n\n"


class FlowEventStream:
    """Broadcast committed workflow notifications to authenticated tabs in this serve process."""

    def __init__(self, first_listen: asyncio.Event | None = None) -> None:
        self._first_listen = first_listen
        self._loop = asyncio.get_running_loop()
        self._server = uuid4()
        self._ms = self._seq = 0
        self._recent = deque([(self._identity(), READY)], maxlen=REPLAY_LIMIT + 1)
        self._changed = asyncio.Event()
        self._session_usage: dict[int, dict[str, object]] = {}
        self._agent_usage: dict[str, list[dict[str, object]]] = {}

    def _identity(self) -> str:
        return f"{self._ms:013d}-{self._seq:019d}-{self._server}"

    @staticmethod
    def _status(flow: Flow) -> dict[str, object]:
        return {"lifecycle": flow.state, **flow.model_dump(mode="json", include={
            "current_attempt_id", "updated_at", "archive_reason",
        })}

    @hookimpl
    def on_flow_state(self, flow: Flow) -> None:
        self._publish("flow.status.v1", flow.id, status=self._status(flow))

    def notify_detail(self, flow_id: int) -> None:
        self._publish("flow.detail.v1", flow_id)

    def notify_resync(self) -> None:
        self._schedule(READY)

    @hookimpl
    def on_job_finished(self, job: Job, state: JobState, flow: Flow | None) -> None:
        if job.flow_id is not None:
            self._publish("flow.job.finished.v2", job.flow_id, job_id=job.id, kind=job.kind,
                          state=state, status=self._status(flow) if flow is not None else None)

    @hookimpl
    def on_agent_usage(self, worker_id: str, attempt_id: int, usage: AgentUsage) -> None:
        """Share quota across the worker but isolate session totals by attempt."""
        with suppress(RuntimeError):
            self._loop.call_soon_threadsafe(self._update_usage, worker_id, attempt_id, usage)

    def _update_usage(self, worker_id: str, attempt_id: int, usage: AgentUsage) -> None:
        key = f"{usage.quota_group}:{worker_id}"
        snapshot = [window.model_dump() for window in usage.windows
                    if window.resets_at is None or window.resets_at > time()]
        update: dict[str, object] = {"quota_key": key, "attempt_id": attempt_id}
        if snapshot and snapshot != self._agent_usage.get(key):
            self._agent_usage[key] = update["windows"] = snapshot
        if usage.tokens:
            update["tokens"] = usage.tokens.model_dump()
        # Keep the model group with the attempt even when the quota is unchanged.
        session = {"quota_key": key, "tokens": update.get("tokens")}
        self._session_usage.pop(attempt_id, None)
        self._session_usage[attempt_id] = session
        if len(self._session_usage) > REPLAY_LIMIT:
            del self._session_usage[next(iter(self._session_usage))]
        data = json.dumps(update)
        self._append(f"event: agent.usage.v1\ndata: {data}\n\n")

    def _publish(self, event: str, flow_id: int, **payload: object) -> None:
        data = json.dumps({"flow_id": flow_id, "payload": payload})
        self._schedule(f"event: {event}\ndata: {data}\n\n")

    def _schedule(self, frame: str) -> None:
        with suppress(RuntimeError):  # A worker thread can finish after serve shuts down.
            self._loop.call_soon_threadsafe(self._append, frame)

    def _append(self, frame: str) -> None:
        self._ms = max(self._ms, time_ns() // 1_000_000)
        self._seq += 1
        self._recent.append((self._identity(), frame))
        self._changed.set()

    async def frames(self, expires_at: int, last_id: str | None = None) -> AsyncGenerator[str]:
        """Resume after the tab's cursor, or send ready so it reloads its snapshot."""
        if self._first_listen is not None:
            # A snapshot taken before LISTEN could miss a commit during startup.
            try:
                async with asyncio.timeout(expires_at - time()):
                    await self._first_listen.wait()
            except TimeoutError:
                return
        heartbeat = self._loop.time() + KEEP_ALIVE_SECONDS
        while (remaining := expires_at - time()) > 0:
            head = self._recent[-1][0]
            if (delay := heartbeat - self._loop.time()) <= 0:
                heartbeat = self._loop.time() + KEEP_ALIVE_SECONDS
                yield ": keep-alive\n\n"
            elif last_id == head:
                self._changed.clear()
                with suppress(TimeoutError):
                    async with asyncio.timeout(min(delay, remaining)):
                        await self._changed.wait()
            else:
                # A live tab normally needs only the newest pair.
                last_id, frame = next((newer for newer, (cursor, _) in pairwise(reversed(self._recent))
                                       if cursor == last_id), (head, READY))
                if frame == READY and (self._agent_usage or self._session_usage):
                    data = json.dumps({"agent_usage": self._agent_usage, "session_usage": self._session_usage})
                    frame = f"event: ready\ndata: {data}\n\n"
                yield f"id: {last_id}\n{frame}"
