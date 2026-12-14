"""Publish the configured skills source to each connected execution worker."""

from loguru import logger

from app.communication.dispatch import Dispatcher
from app.contracts.protocol.common import call_header
from app.contracts.protocol.messages import WorkerMessageUnion
from app.contracts.protocol.workspace import SkillRepositorySource, SyncSkills
from app.controler.workers.callbacks import ServerCallbacks
from app.github import GitHubApp, GitHubError
from app.persistence.workers import SettingsStore, TextSetting


class WorkerSkillSync:
    """Coalesce refresh requests and queue the latest source before job dispatch."""

    def __init__(self, worker: ServerCallbacks, settings: SettingsStore, github: GitHubApp) -> None:
        self.worker = worker
        self.settings = settings
        self.github = github
        self._pending = worker.register.execute
        self._source_configured = False

    def bind(self, routes: Dispatcher[WorkerMessageUnion]) -> None:
        routes.before_wait(self.sync)

    def request(self) -> None:
        """Refresh from the latest settings when this execution connection is ready."""
        if self.worker.register.execute:
            self._pending = True
            self.worker.session.wake()

    async def sync(self) -> None:
        """Queue the latest skills configuration before this connection dispatches work."""
        while self.worker.registered and self._pending:
            self._pending = False
            repository = self.settings.get_value(TextSetting.SKILL_REPOSITORY)
            if not repository and not self._source_configured:
                return

            source = None
            if repository:
                try:
                    token = await self.github.repository_read_token(repository)
                except GitHubError as error:
                    logger.warning("skill repository read credential unavailable: {}", error.kind)
                    token = None
                if self._pending:
                    continue  # A newer refresh arrived during token issuance.
                source = SkillRepositorySource(repository=repository, token=token)

            self.worker.enqueue_message(SyncSkills(**call_header(), method="worker.sync_skills", source=source))
            self._source_configured = source is not None
