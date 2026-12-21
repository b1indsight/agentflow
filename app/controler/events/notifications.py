"""Deliver frozen results independently of GitHub availability and Worker dispatch."""

import asyncio
from collections.abc import Callable
from functools import partial

from loguru import logger
from pydantic import TypeAdapter, ValidationError

from app.contracts.turn import CodingNotice, NotificationMember, TurnContext
from app.controler.events.consumer import Callbacks, consume, cycle
from app.controler.tasks import periodic
from app.controler.workflow import review_requests
from app.controler.workflow.service import ControlService
from app.domain.identity import IdentityRef
from app.domain.models import FlowState
from app.github import GitHubApp, GitHubError, retry_delay
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import Database
from app.persistence.notifications import Notification, NotificationClaim, NotificationStore

_RECIPIENT = TypeAdapter(IdentityRef)
_RESULT = "coding_result"


def _publish(tx: Database, item: Notification, state: str, reason: str = "") -> None:
    try:
        notice: CodingNotice
        if item.event_type == review_requests.REVIEW:
            notice = review_requests.ReviewNotice.model_validate(item.payload)
            job_id = notice.job_id
        else:
            notice = CodingNotice.model_validate(item.payload)
            job_id = int(item.event_id)
    except (ValidationError, ValueError):
        # A corrupt snapshot cannot identify a trustworthy activity stream.
        return
    labels = {"pending": "稍后重试", "failed": "未送达", "queued": "已入队", "published": "已发布"}
    published = state == "published"
    now = tx.now()
    ActivityStore(tx).append(notice.flow_id, Observation(
        key=f"notification:{item.request_id}", source="workflow_result", kind="message",
        attempt_id=notice.attempt_id, author="Agent", title=f"{item.recipient} · {labels[state]}",
        body=f"{notice.message}\n\n{notice.summary}" if published else reason or labels[state],
        occurred_at=now, updated_at=now, metadata={"job_id": job_id, "recipient": item.recipient if published else None},
    ))


def _deliver(tx: Database, item: Notification, owner: str | None) -> tuple[str, str]:
    recipient = _RECIPIENT.validate_python(item.recipient)
    notice: CodingNotice
    target = None
    if item.event_type == review_requests.REVIEW:
        notice = review_requests.ReviewNotice.model_validate(item.payload)
        if item.event_id != notice.reference:
            raise ValueError("invalid PR review ID")
        if recipient.startswith("flow:"):
            target_id = int(recipient[5:])
            target = tx.lock_workflows([notice.flow_id, target_id]).get(target_id)
        else:
            tx.lock_workflow(notice.flow_id)
        if not review_requests.current(tx, item):
            return "failed", "评审版本或接收对象已失效"
    else:
        notice = CodingNotice.model_validate(item.payload)
        if not (item.event_id.isascii() and item.event_id.isdecimal() and 0 < len(item.event_id) <= 19):
            raise ValueError("invalid coding result ID")
    if recipient.startswith("user:"):
        return ("published", "") if recipient == owner else ("failed", "无法确认接收用户")
    if item.event_type == _RESULT:
        tx.lock_workers()
        target = tx.lock_workflow(int(recipient[5:]))
    if (not target or target.history_only or target.archive_reason or not item.target_attempt
            or target.current_attempt_id != item.target_attempt
            or target.state in {FlowState.ARCHIVED, FlowState.FINALIZING}):
        return "failed", "目标不可用或已更换 Attempt"
    turn = TurnContext(source=f"flow:{notice.flow_id}", source_attempt_id=notice.attempt_id,
                       request_id=str(item.request_id))
    member = NotificationMember(turn=turn, reference=notice.reference, message=notice.message, summary=notice.summary)
    ControlService(database=tx).enqueue_locked_input(
        tx, target, member.instruction(), turn.request_id, turn, notification=member,
    )
    return "queued", ""


class NotificationConsumer:
    def __init__(self, database: Database, owner: Callable[[], str | None], github: GitHubApp | None = None) -> None:
        self.database = database
        self.owner = owner
        self.github = github
        self.wakeup = asyncio.Event()

    async def run(self) -> None:
        async with asyncio.TaskGroup() as tasks:
            if self.github:
                tasks.create_task(self._reviews())
            while True:
                self.wakeup.clear()
                await cycle(self.wakeup, self.sweep)

    async def _reviews(self) -> None:
        async for _ in periodic(1, subscribe=lambda: self.wakeup):
            try:
                await self.sweep_reviews()
            except Exception:  # noqa: BLE001 -- leases recover after database outages
                logger.exception("PR notification sweep unavailable")

    async def sweep_reviews(self) -> None:
        """Read GitHub without holding a database transaction, then fence delivery by lease."""
        if not self.github:
            return
        owner = self.owner()
        store = NotificationStore(self.database)
        for _ in range(50):
            claim = await asyncio.to_thread(store.claim, review_requests.REVIEW, owner_known=owner is not None)
            if not claim:
                break
            try:
                if claim.tries > 5:
                    self._fail(claim, "AttemptsExhausted", True)
                    continue
                item = await asyncio.to_thread(store.lock, claim)
                if not item:
                    continue
                review = review_requests.ReviewNotice.model_validate(item.payload)
                if not await review.matches(self.github):
                    self._fail(claim, "PR 已关闭、改投或更新", True)
                    continue
                await asyncio.to_thread(self._commit_review, owner, claim)
            except GitHubError as exc:
                self._fail(claim, exc.kind.value, not exc.retryable or claim.tries >= 5)
            except Exception as exc:  # noqa: BLE001 -- isolate each failed recipient
                self._fail(claim, type(exc).__name__, isinstance(exc, ValueError) or claim.tries >= 5)

    def _commit_review(self, owner: str | None, claim: NotificationClaim) -> None:
        with self.database.transaction() as tx:
            tx.exec("SET LOCAL statement_timeout = '2s'")
            self._apply(owner, tx, claim, [])

    def sweep(self) -> int:
        owner = self.owner()
        store = NotificationStore(self.database)
        count = consume(
            self.database, partial(store.claim, _RESULT, owner_known=owner is not None),
            partial(self._apply, owner), self._fail, limit=5,
        )
        with self.database.transaction() as tx:
            for kind in (_RESULT, review_requests.REVIEW):
                for item in NotificationStore(tx).retire_stale(kind):
                    _publish(tx, item, "failed", "目标已归档或更换 Attempt")
        return count

    @staticmethod
    def _apply(owner: str | None, tx: Database, claim: NotificationClaim, callbacks: Callbacks) -> bool:
        store = NotificationStore(tx)
        item = store.lock(claim)
        if not item:
            return False
        state, reason = _deliver(tx, item, owner)
        if not store.settle(claim, state, reason):
            raise RuntimeError("lost notification lease")
        _publish(tx, item, state, reason)
        return True

    def _fail(self, claim: NotificationClaim, code: str, permanent: bool) -> None:
        with self.database.transaction() as tx:
            state = "failed" if permanent else "pending"
            delay = 0.0 if permanent else retry_delay(claim.tries, tx.now())
            if item := NotificationStore(tx).settle(claim, state, code, delay):
                _publish(tx, item, state, code)
