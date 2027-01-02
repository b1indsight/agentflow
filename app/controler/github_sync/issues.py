"""Confirm current Issue labels before applying a command."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from loguru import logger

from app.controler.config import ServerSettings
from app.controler.tasks import database_work
from app.controler.workflow.creation import FlowService
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository
from app.github.console import SourcePage, read_source
from app.github.issue_triggers import latest_label_actor, open_labeled_issues
from app.github.repositories import label_key
from app.github.webhooks import (
    Actor,
    GitHubEvent,
    IssueChange,
)
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.telemetry.metrics import Metrics


def _authorized(actor: Actor, settings: ServerSettings, bot_login: str) -> bool:
    return not actor.automated(bot_login) and actor.login in settings.allowlist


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
        if event.action == "labeled" and not _authorized(event.sender, settings, bot_login):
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


class IssueRecovery:
    """Recover missing first triggers without treating a label snapshot as authorization."""

    def __init__(self, settings: ServerSettings, database: Database, metrics: Metrics) -> None:
        self.settings = settings
        self.flows = FlowStore(database)
        self.service = FlowService(database)
        self.metrics = metrics

    async def scan(self, repo: Repository) -> None:
        if not self.settings.allowlist:
            return
        cursor = None
        label = self.settings.trigger_label
        while True:
            try:
                page = await open_labeled_issues(repo, label, cursor)
                tracked = await database_work(self.flows.tracked_issues, repo.full_name, page.items)
            except Exception as error:  # noqa: BLE001 -- isolate repositories; retry on the next sweep
                self._failed(repo, None, error)
                return
            for number in page.items:
                if number in tracked:
                    continue
                try:
                    bot_login = await repo.installation.app.resolve_bot_login()
                    actor = await latest_label_actor(repo, number, label)
                    if not actor or not _authorized(actor, self.settings, bot_login):
                        continue
                    flow = await database_work(self.service.recover_missing_issue, repo.full_name,
                                               number, repo.installation.installation_id)
                except Exception as error:  # noqa: BLE001 -- a failed Issue must not hide its siblings
                    self._failed(repo, number, error)
                    continue
                if flow is not None:
                    self.metrics.issue_repairs.labels("recovered").set_to_current_time()
                    logger.bind(event="issue_flow_recovered", reason_code="ok", repository=repo.full_name,
                                issue_number=number, flow_id=flow.id).info("")
            cursor = page.next_cursor
            if cursor is None:
                return

    def _failed(self, repo: Repository, number: int | None, error: Exception) -> None:
        self.metrics.issue_repairs.labels("failed").set_to_current_time()
        logger.bind(event="issue_repair_failed", repository=repo.full_name,
                    issue_number=number).opt(exception=error).warning("")
        if isinstance(error, GitHubError) and (error.kind == GitHubErrorKind.RATE_LIMITED or error.retry_after):
            raise error
