"""Publish the configured skills source to each connected execution worker."""

from loguru import logger

from app.contracts.protocol import SkillRepositorySource, SyncSkills, call_header
from app.controler.workers.callbacks import ServerCallbacks
from app.github import GitHubApp, GitHubError
from app.persistence.settings import SettingsStore, TextSetting


class WorkerSkillSync:
    """Coalesce refresh requests and queue the latest source before job dispatch."""

    def __init__(self, settings: SettingsStore, github: GitHubApp) -> None:
        self.settings = settings
        self.github = github
        self._revision = 0
        self._source_configured = False

    def request(self, worker: ServerCallbacks) -> None:
        """Queue a refresh for an execution worker; a newer request supersedes an in-flight read."""
        if worker.register.execute:
            self._revision += 1
            worker.enqueue_message_job(self.prepare)

    async def prepare(self) -> SyncSkills | None:
        revision = self._revision
        repository = self.settings.get_value(TextSetting.SKILL_REPOSITORY)
        if not repository and not self._source_configured:
            return None

        source = None
        if repository:
            try:
                token = await self.github.repository_read_token(repository)
            except GitHubError as error:
                logger.warning("skill repository read credential unavailable: {}", error.kind)
                token = None
            if revision != self._revision:
                return None
            source = SkillRepositorySource(repository=repository, token=token)

        self._source_configured = source is not None
        return SyncSkills(**call_header(), method="worker.sync_skills", source=source)
