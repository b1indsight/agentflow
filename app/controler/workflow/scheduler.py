"""Schedule first starts from the current dependency graph, independently of Worker assignment."""

import asyncio
from collections.abc import Iterator
from itertools import batched

from loguru import logger

from app.contracts.console import BaselineWait
from app.controler.tasks import periodic
from app.controler.workflow.attempts import AttemptService
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository, retry_delay
from app.github import repositories as repo_api
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.starts import PendingStart, StartStore, start_order


def select_starts(nodes: dict[int, PendingStart]) -> Iterator[PendingStart]:
    """Visiting a predecessor never implies that it has succeeded."""
    order, affected = start_order(nodes)
    if affected:
        logger.error("Cycle in Flow start dependencies affects {}", sorted(affected))
    for key in order:
        if nodes[key].facts.ready:
            yield nodes[key]


type BaselineRequest = tuple[int | None, str, str, tuple[tuple[int, int | None, int | None, str | None], ...]]


def _request(node: PendingStart) -> BaselineRequest:
    flow = node.flow
    inputs = tuple((key, attempt, pr, node.facts.merges.get(key))
                   for key, (attempt, pr) in node.facts.evidence.items())
    return flow.installation_id, flow.repo, flow.base_branch, inputs


class FlowSchedulingService:
    def __init__(self, database: Database, github: GitHubApp) -> None:
        self.database = database
        self.github = github
        self.starts = StartStore(database)
        self._backoff: dict[BaselineRequest, tuple[float, BaselineWait]] = {}

    async def run(self, interval: float) -> None:
        """Rebuild on startup, committed Flow changes, reconnect or periodic recovery."""
        async for _ in periodic(interval, subscribe=self.database.listener.next_flow_change):
            try:
                await self.schedule_once()
            except Exception:  # noqa: BLE001 -- recover after database outages
                logger.exception("dependency scan failed")

    async def schedule_once(self) -> None:
        nodes = await asyncio.to_thread(self.starts.snapshot)
        now = self.database.now().timestamp()
        self._backoff = {k: v for k, v in self._backoff.items() if v[0] > now}
        for batch in batched(select_starts(nodes), 8):
            await asyncio.gather(*(self._check(node) for node in batch))

    async def _check(self, node: PendingStart) -> None:
        try:
            base_sha = None
            if node.facts.merges:
                base_sha = await self._baseline(node)
                if base_sha is None:
                    return
            await asyncio.to_thread(self._apply, node, base_sha)
        except Exception:  # noqa: BLE001 -- one broken dependency must not stop other starts
            logger.exception("could not check start dependencies for Flow {}", node.flow.id)

    def baseline_wait(self, node: PendingStart) -> BaselineWait | None:
        """Read only an unexpired retry reason for exactly this set of inputs."""
        cached = self._backoff.get(_request(node))
        return cached[1] if cached and cached[0] > self.database.now().timestamp() else None

    async def _baseline(self, node: PendingStart) -> str | None:
        flow, merges = node.flow, node.facts.merges
        if flow.installation_id is None or self.baseline_wait(node):
            return None
        installation = self.github.installation(flow.installation_id)
        delay = 30.0
        try:
            ref = await repo_api.fetch_ref(installation, flow.repo, flow.base_branch)
            repo = Repository(installation, flow.repo)
            missing = [i for i, sha in merges.items()
                       if sha != ref.sha and not await repo.compare_commits(sha, ref.sha)]
        except GitHubError as error:
            delay = max(delay, retry_delay(1, self.database.now(), error))
            if error.endpoint == "get_ref" and error.kind is GitHubErrorKind.NOT_FOUND:
                reason = BaselineWait(reason="branch_missing")
            else:
                reason = BaselineWait(reason="verification_unavailable")
        else:
            if not missing:
                return ref.sha
            reason = BaselineWait(reason="missing_merge", missing_flow_ids=missing)
        self._backoff[_request(node)] = (self.database.now().timestamp() + delay, reason)
        return None

    def _apply(self, node: PendingStart, base_sha: str | None) -> None:
        with self.database.transaction() as tx:
            flows = FlowStore(tx)
            if not self.starts.using(tx).lock_current(node):
                return
            if flows.release_start(node.flow):
                AttemptService(tx).enqueue_initial(node.flow, base_sha=base_sha)
