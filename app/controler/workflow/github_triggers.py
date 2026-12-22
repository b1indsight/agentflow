"""Transactional handoff of targets and non-replayable GitHub action evidence."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from dataclasses import dataclass

from loguru import logger

from app.controler.config import ServerSettings
from app.controler.review.feedback import discussion_update, ignored_feedback
from app.controler.workflow.service import ControlService
from app.domain.models import ReviewItemKind
from app.github import GitHubApp, Repository
from app.github.console import SourcePage, read_source
from app.github.events import (
    Check,
    Feedback,
    GitHubEvent,
    IssueChange,
    PullChange,
    Push,
    after_issue_cutoff,
)
from app.github.repositories import label_key
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.reconciliation import ReconcileStore, SyncSource
from app.persistence.reviews import ReviewStore
from app.persistence.webhooks import WebhookStore
from app.persistence.workers import SettingsStore, TextSetting


class ReceiptContext:
    def __init__(
        self,
        service: ControlService,
        settings: ServerSettings,
        *,
        bot_login: str,
        database: Database,
    ) -> None:
        self.database = database
        self.label_present: bool | None = None
        self.flows = FlowStore(database)
        self.reconcile_store = ReconcileStore(database)
        self.reviews = ReviewStore(database)
        self.webhook_store = WebhookStore(database)
        self.service = service
        self.settings = settings
        self.bot_login = bot_login.casefold()


@dataclass(frozen=True)
class IssueTarget:
    repo: Repository
    number: int


class IssueService:
    """The same current Issue snapshot supports label commands and periodic console refresh."""

    async def handle(self, target: IssueTarget) -> SourcePage:
        return await read_source(target.repo, target.number, None, "issue.description")

    @staticmethod
    def eligible(event: GitHubEvent, settings: ServerSettings, bot_login: str) -> bool:
        fact = event.fact
        if (not isinstance(fact, IssueChange) or event.action not in {"labeled", "unlabeled"}
                or not fact.label or label_key(fact.label) != label_key(settings.trigger_label)
                or event.sender.automated(bot_login)):
            return False
        if event.action == "labeled" and event.sender.login not in settings.allowlist:
            logger.warning("trigger by non-allowlisted user {} ignored", event.sender.login)
            return False
        return True

    def prepare(
        self, github: GitHubApp, event: GitHubEvent, settings: ServerSettings, loop: asyncio.AbstractEventLoop | None,
    ) -> bool | None:
        if not self.eligible(event, settings, github.bot_login):
            return None
        fact = event.fact
        assert isinstance(fact, IssueChange) and fact.label
        if event.installation_id is None:
            raise ValueError("missing installation")
        target = IssueTarget(Repository(github.installation(event.installation_id), event.repository), fact.number)
        if loop is None:
            return asyncio.run(self.confirm(target, fact.label))
        # The inbox worker runs in a database thread. Keep SDK clients on their owning loop.
        return asyncio.run_coroutine_threadsafe(self.confirm(target, fact.label), loop).result()

    async def confirm(self, target: IssueTarget, label: str) -> bool:
        async with asyncio.timeout(20):
            page = await self.handle(target)
        if page.issue_labels is None:
            raise RuntimeError("Issue response omitted labels")
        return any(label_key(name) == label_key(label) for name in page.issue_labels)


def issue_trigger(ctx: ReceiptContext, fact: IssueChange, event: GitHubEvent) -> None:
    if event.sender.automated(ctx.bot_login) or not ctx.webhook_store.reserve(event.audit, None):
        return
    repo = event.repository
    if ctx.label_present is None or ctx.label_present != (event.action == "labeled"):
        return
    if event.action == "labeled":
        ctx.service.create_flow(repo, fact.number, event.installation_id)
    elif event.action == "unlabeled":
        flow = ctx.flows.get_active_flow(repo, fact.number)
        if flow:
            ctx.service.cancel(flow)


def pull_request_trigger(ctx: ReceiptContext, fact: PullChange, event: GitHubEvent) -> SyncSource | None:
    if event.action not in {"closed", "reopened", "synchronize"}:
        return None
    if fact.number is None:
        raise ValueError("missing PR number")
    delivery = AttemptStore(ctx.database).get_delivery_by_pr(event.repository, fact.number)
    if delivery is None:
        return None
    flow_id = delivery.flow_id
    if event.action == "closed" and fact.merged is True:
        # An immutable merge may belong to an earlier Attempt that no scan would discover.
        flow = ctx.flows.get_flow(flow_id)
        if flow is not None:
            ctx.service.on_merged(flow, event)
        return None
    with ctx.flows.locked(flow_id) as context:
        if (ctx.webhook_store.using(context.database).reserve(event.audit, flow_id)
                and context.matches(attempt_id=delivery.attempt_id)):
            ctx.reconcile_store.using(context.database).hint(flow_id)
            return "pull_request"
    return None


def ci_trigger(ctx: ReceiptContext, fact: Check, event: GitHubEvent) -> SyncSource | None:
    # Providers are usually bots. Only the scanner may schedule a revision.
    if (ctx.webhook_store.reserve(event.audit, None) and fact.failed and fact.sha
            and ctx.reconcile_store.hint_ci(event.repository, fact.sha)):
        return "ci"
    return None


def feedback_trigger(ctx: ReceiptContext, fact: Feedback, event: GitHubEvent) -> SyncSource | None:
    if event.sender.automated(ctx.bot_login):
        return None
    if fact.number is None:
        raise ValueError("missing discussion number")
    conversation = event.audit.event_type == "issue_comment"
    review = event.audit.event_type == "pull_request_review"
    flow = ctx.flows.get_flow_by_pr(event.repository, fact.number)
    if conversation and flow is None and not fact.on_pr:
        flow = ctx.flows.get_active_flow(event.repository, fact.number)
    allowed = {"submitted", "edited", "dismissed"} if review else {"created", "edited", "deleted"}
    action = event.action
    if flow is None or action not in allowed or ignored_feedback(fact.author, fact.state, ctx.bot_login):
        ctx.webhook_store.reserve(event.audit, flow.id if flow else None)
        return None
    authorized = event.sender.login in ctx.settings.allowlist and event.sender.login == fact.author.login
    if conversation and action == "created" and fact.body.strip() == "/flow stop":
        if not ctx.webhook_store.reserve(event.audit, flow.id) or not authorized:
            return None
        cutoff = ctx.reviews.issue_comment_cutoff(flow) if fact.number == flow.issue_number else None
        if after_issue_cutoff(fact.created_at, cutoff):
            ctx.service.cancel(flow)
        return None
    if fact.github_id is None:
        raise ValueError("missing feedback id")
    # Preserve versions only where the original action supplies information
    # a current page cannot recover (edit order, tombstone or submitted review).
    if action == "created":
        with ctx.flows.locked(flow.id) as lock:
            if not ctx.webhook_store.using(lock.database).reserve(event.audit, flow.id):
                return None
            if not lock.matches(attempt_id=flow.current_attempt_id):
                return None
    else:
        kind = (ReviewItemKind.CONVERSATION if conversation else
                ReviewItemKind.REVIEW_BODY if review else ReviewItemKind.INLINE)
        update = discussion_update(
            kind, fact.github_id, fact.author.login or "unknown", fact.body, fact.updated_at or ctx.database.now(),
            fact.state, action=action, authorized=authorized, inline=fact if kind is ReviewItemKind.INLINE else None,
        )
        if not ctx.reviews.ingest(
            flow.id, event, update, settle_seconds=ctx.settings.settle_seconds,
            submit_grace_seconds=ctx.settings.submit_grace_seconds,
        ):
            return None
    source: SyncSource
    if conversation:
        source = "pr_comments" if flow.issue_number != fact.number else "issue_comments"
    else:
        source = "reviews" if review else "threads"
    ctx.reconcile_store.hint(flow.id, source)
    return source


class SkillService:
    def __init__(self, request: Callable[[], None]) -> None:
        self.request = request

    def handle(self, tx: Database, event: GitHubEvent, callbacks: list[Callable[[], None]]) -> None:
        if isinstance(event.fact, Push) and event.fact.default_branch_updated:
            configured = SettingsStore(tx).get_value(TextSetting.SKILL_REPOSITORY)
            if configured is not None and configured.casefold() == event.repository.casefold():
                callbacks.append(self.request)
