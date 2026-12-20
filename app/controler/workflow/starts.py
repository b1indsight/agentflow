"""Admit one initial job after every current upstream Attempt has succeeded."""

import asyncio

from loguru import logger

from app.contracts.console import BaselineWait
from app.controler.workflow.attempts import AttemptService
from app.domain.models import Flow
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository
from app.github import repositories as repo_api
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.starts import Prerequisites, StartStore


class StartScheduler:
    def __init__(self, database: Database, github: GitHubApp) -> None:
        self.database = database
        self.github = github
        self.starts = StartStore(database)

    async def run(self, interval: float) -> None:
        while True:
            try:
                await self.sweep()
            except Exception:  # noqa: BLE001 -- recover after database outages
                logger.exception("dependency scan failed")
            await asyncio.sleep(interval)

    async def sweep(self) -> None:
        due = await asyncio.to_thread(self.starts.due)
        await asyncio.gather(*(self._check(flow) for flow in due))

    async def _check(self, flow: Flow) -> None:
        try:
            facts = await asyncio.to_thread(self.starts.read, flow.id)
            baseline: str | BaselineWait | None = None
            if facts.merges and not facts.wait.pending and not facts.wait.blocked:
                baseline = await self._baseline(flow, facts.merges)
            await asyncio.to_thread(self._apply, flow, facts, baseline)
        except Exception:  # noqa: BLE001 -- one broken dependency must not stop other starts
            logger.exception("could not check start dependencies for Flow {}", flow.id)

    async def _baseline(self, flow: Flow, merges: dict[int, str]) -> str | BaselineWait:
        if flow.installation_id is None:
            return BaselineWait(reason="verification_unavailable")
        installation = self.github.installation(flow.installation_id)
        try:
            ref = await repo_api.fetch_ref(installation, flow.repo, flow.base_branch)
            repo = Repository(installation, flow.repo)
            missing = [i for i, sha in merges.items()
                       if sha != ref.sha and not await repo.compare_commits(sha, ref.sha)]
        except GitHubError as error:
            if error.endpoint == "get_ref" and error.kind is GitHubErrorKind.NOT_FOUND:
                return BaselineWait(reason="branch_missing")
            return BaselineWait(reason="verification_unavailable")
        if missing:
            return BaselineWait(reason="missing_merge", missing_flow_ids=missing)
        return ref.sha

    def _apply(self, flow: Flow, facts: Prerequisites, baseline: str | BaselineWait | None) -> None:
        # Remote reads are deliberately outside this short, all-or-nothing write.
        with self.database.transaction() as tx:
            flows = FlowStore(tx)
            if not self.starts.using(tx).lock_current(flow, facts):
                return
            if isinstance(baseline, BaselineWait):
                flows.defer_start(flow.id, facts.wait.model_copy(update={"baseline": baseline}), delay=30)
            elif facts.wait.pending or facts.wait.blocked:
                flows.defer_start(flow.id, facts.wait, delay=2)
            elif flows.release_start(flow):
                AttemptService(tx).enqueue_initial(flow, base_sha=baseline)
