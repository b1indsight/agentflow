"""Replay durable webhook receipts through one transaction-bound router."""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import UTC, datetime
from functools import partial

from loguru import logger
from pluggy import PluginManager

from app.controler.config import ServerSettings
from app.controler.events.consumer import Callbacks, consume, cycle
from app.controler.events.router import EventRouter
from app.controler.workflow.service import ControlService
from app.github import GitHubApp, GitHubError, retry_delay
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database
from app.persistence.webhooks import Webhook, WebhookStore
from app.persistence.workers import SettingsStore, TextSetting


def _updates_skill_source(payload: dict, database: Database) -> bool:
    # Workers clone the default branch, regardless of which ref triggered a push.
    repo = payload["repository"]
    if payload.get("deleted") or payload.get("ref") != f"refs/heads/{repo['default_branch']}":
        return False
    configured = SettingsStore(database).get_value(TextSetting.SKILL_REPOSITORY)
    return configured is not None and configured.casefold() == repo["full_name"].casefold()


class WebhookConsumer:
    def __init__(
        self,
        settings: ServerSettings,
        github: GitHubApp,
        *,
        database: Database,
        plugins: PluginManager,
        request_skill_sync: Callable[[], None],
    ) -> None:
        self.database = database
        self.webhook_store = WebhookStore(database)
        self.settings = settings
        self.github = github
        self.plugins = plugins
        self.request_skill_sync = request_skill_sync
        self.wakeup = asyncio.Event()

    def sweep(self, loop: asyncio.AbstractEventLoop | None = None) -> int:
        """Create services per receipt and publish notifications after its transaction commits."""
        bot_login = self.github.bot_login
        inbox = self.webhook_store

        def apply(tx: Database, item: Webhook, callbacks: Callbacks) -> bool:
            leased = self.webhook_store.using(tx)
            if not leased.lock(item):
                return False
            if item.payload is None:
                raise ValueError("pending webhook payload missing")
            # dispatch is synchronous DB-only work; nested transactions share this connection.
            service = ControlService(
                plugins=self.plugins,
                after_commit=callbacks,
                database=tx,
            )
            router = EventRouter(service, self.settings, bot_login=bot_login, database=tx)
            router.dispatch(
                item.event_type,
                item.delivery_id,
                item.payload,
            )
            if item.event_type == "push" and _updates_skill_source(item.payload, tx):
                callbacks.append(self.request_skill_sync)
            ConsoleSyncStore(tx).observe_webhook(item.event_type, item.payload)
            if not leased.complete(item):
                raise RuntimeError("webhook claim changed")
            callbacks.append(lambda: logger.bind(event="webhook_applied", reason_code="ok",
                                                 delivery_id=item.delivery_id).info(""))
            return True

        return consume(self.database, inbox.claim, apply,
                       lambda item, code, stop: inbox.fail(item, code, permanent=stop), limit=10, loop=loop)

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
