"""Map durable receipts to targets; publish wakeups only after commit."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial

from loguru import logger
from pluggy import PluginManager

from app.controler.config import ServerSettings
from app.controler.events.consumer import Callbacks, cycle, fail_receipt, process_receipt
from app.controler.workflow.github_triggers import (
    IssueService,
    ReceiptContext,
    SkillService,
    ci_trigger,
    feedback_trigger,
    issue_trigger,
    pull_request_trigger,
)
from app.controler.workflow.service import ControlService
from app.github import GitHubApp, GitHubError, retry_delay
from app.github.events import (
    Check,
    Feedback,
    GitHubEvent,
    IssueChange,
    PullChange,
    normalize_webhook,
)
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database
from app.persistence.reconciliation import SyncSource
from app.persistence.webhooks import Webhook, WebhookStore


class WebhookConsumer:
    def __init__(
        self,
        settings: ServerSettings,
        github: GitHubApp,
        *,
        database: Database,
        plugins: PluginManager,
        request_skill_sync: Callable[[], None],
        notify_sync: Callable[[SyncSource], None] | None = None,
    ) -> None:
        self.database = database
        self.webhook_store = WebhookStore(database)
        self.settings = settings
        self.github = github
        self.issues = IssueService()
        self.plugins = plugins
        self.skills = SkillService(request_skill_sync)
        self.notify_sync = notify_sync
        self.wakeup = asyncio.Event()

    @staticmethod
    def dispatch(ctx: ReceiptContext, event: GitHubEvent) -> SyncSource | None:
        match event.fact:
            case Check() as check:
                return ci_trigger(ctx, check, event)
            case Feedback() as feedback:
                return feedback_trigger(ctx, feedback, event)
            case PullChange() as pull:
                return pull_request_trigger(ctx, pull, event)
            case IssueChange() as issue:
                issue_trigger(ctx, issue, event)
            case _:
                if not event.sender.automated(ctx.bot_login):
                    ctx.webhook_store.reserve(event.audit, None)
        return None

    def _prepare(self, event: GitHubEvent, loop: asyncio.AbstractEventLoop | None) -> bool | None:
        if not isinstance(event.fact, IssueChange) or event.action not in {"labeled", "unlabeled"}:
            return None
        return self.issues.prepare(self.github, event, self.settings, loop)

    def sweep(self, loop: asyncio.AbstractEventLoop | None = None) -> int:
        """Create services per receipt and publish notifications after its transaction commits."""
        bot_login = self.github.bot_login
        inbox = self.webhook_store

        def apply(tx: Database, item: Webhook, callbacks: Callbacks) -> bool:
            leased = self.webhook_store.using(tx)
            if not leased.lock(item):
                return False
            service = ControlService(
                plugins=self.plugins,
                after_commit=callbacks,
                database=tx,
            )
            ctx = ReceiptContext(service, self.settings, bot_login=bot_login, database=tx)
            ctx.label_present = label_present
            source = self.dispatch(ctx, event)
            if source is not None and self.notify_sync is not None:
                callbacks.append(partial(self.notify_sync, source))
            self.skills.handle(tx, event, callbacks)
            ConsoleSyncStore(tx).observe_webhook(event.console)
            if not leased.complete(item):
                raise RuntimeError("webhook claim changed")
            callbacks.append(lambda: logger.bind(event="webhook_applied", reason_code="ok",
                                                 delivery_id=item.delivery_id).info(""))
            return True

        def fail(item: Webhook, code: str, stop: bool) -> None:
            inbox.fail(item, code, permanent=stop)

        handled = 0
        for _ in range(50):
            item = inbox.claim()
            if item is None:
                break
            if item.attempts > 10:
                fail(item, "AttemptsExhausted", True)
                continue
            try:
                if item.payload is None:
                    raise ValueError("pending webhook payload missing")
                event = normalize_webhook(item.event_type, item.delivery_id, item.payload)
                label_present = self._prepare(event, loop)
            except Exception as error:  # noqa: BLE001 -- never log untrusted payloads or credentials
                fail_receipt(item, type(error).__name__, isinstance(error, (KeyError, TypeError, ValueError)),
                             limit=10, fail=fail)
                continue
            handled += process_receipt(self.database, item, apply, fail, limit=10, loop=loop)
        return handled

    def _cycle(self, loop: asyncio.AbstractEventLoop) -> None:
        self.sweep(loop)
        self.webhook_store.cleanup()

    async def run(self) -> None:
        while True:
            self.wakeup.clear()
            try:
                await self.github.resolve_bot_login()
                await cycle(self.wakeup, partial(self._cycle, asyncio.get_running_loop()))
            except GitHubError as error:
                logger.warning("webhook App lookup deferred: reason={}", error.kind.value)
                await asyncio.sleep(retry_delay(1, datetime.now(UTC), error))
                continue
            except Exception as error:  # noqa: BLE001 -- DB outage leaves durable claims for the next sweep
                logger.warning("webhook sweep unavailable: reason={}", type(error).__name__)
