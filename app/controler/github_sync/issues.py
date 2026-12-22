"""Confirm current Issue labels before applying a command."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass

from loguru import logger

from app.controler.config import ServerSettings
from app.github import GitHubApp, Repository
from app.github.console import SourcePage, read_source
from app.github.repositories import label_key
from app.github.webhooks import (
    GitHubEvent,
    IssueChange,
)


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
