"""Schedule first starts from the current dependency graph, independently of Worker assignment."""

import asyncio
from collections.abc import Iterator
from graphlib import CycleError, TopologicalSorter
from itertools import batched

from loguru import logger

from app.contracts.console import BaselineWait, DependencyBlock, StartWait
from app.controler.workflow.attempts import AttemptService
from app.domain.models import Flow
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository, retry_delay
from app.github import repositories as repo_api
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.starts import PendingStart, StartStore


def select_starts(nodes: dict[int, PendingStart]) -> Iterator[tuple[PendingStart, StartWait | None]]:
    """Yield a wait reason or a candidate (None). Visiting a predecessor never implies success."""
    graph = TopologicalSorter({key: node.facts.evidence.keys() for key, node in nodes.items()})
    try:
        graph.prepare()
    except CycleError as error:
        # get_ready still exposes all components independent of this cycle.
        logger.error("Cycle in Flow start dependencies: {}", error.args[1])
    remaining = dict(nodes)
    while graph.is_active():
        layer = graph.get_ready()
        for key in layer:
            node = remaining.pop(key, None)
            if node is not None:
                wait = node.facts.wait
                yield node, wait if wait.pending or wait.blocked else None
        graph.done(*layer)

    for node in remaining.values():
        wait = node.facts.wait.model_copy(deep=True)
        wait.pending = [key for key in wait.pending if key not in remaining]
        blocked = {block.flow_id for block in wait.blocked}
        for key in node.facts.evidence:
            if key in remaining and key not in blocked:
                wait.blocked.append(DependencyBlock(flow_id=key, reason="unavailable"))
        yield node, wait


type BaselineRequest = tuple[int, str, str, tuple[tuple[int, str], ...]]


class FlowSchedulingService:
    def __init__(self, database: Database, github: GitHubApp) -> None:
        self.database = database
        self.github = github
        self.starts = StartStore(database)
        self._backoff: dict[BaselineRequest, tuple[float, BaselineWait]] = {}

    async def run(self, interval: float) -> None:
        """Rebuild on startup, committed Flow changes, reconnect or periodic recovery."""
        while True:
            changed = self.database.listener.next_flow_change()
            try:
                await self.schedule_once()
            except Exception:  # noqa: BLE001 -- recover after database outages
                logger.exception("dependency scan failed")
            try:
                await asyncio.wait_for(changed.wait(), timeout=interval)
            except TimeoutError:
                pass

    async def schedule_once(self) -> None:
        nodes = await asyncio.to_thread(self.starts.snapshot)
        now = self.database.now().timestamp()
        self._backoff = {k: v for k, v in self._backoff.items() if v[0] > now}
        changes = ((node, wait) for node, wait in select_starts(nodes)
                   if wait is None or wait.model_dump() != node.previous_wait)
        for batch in batched(changes, 8):
            await asyncio.gather(*(self._check(node, wait) for node, wait in batch))

    async def _check(self, node: PendingStart, wait: StartWait | None) -> None:
        try:
            base_sha = None
            if wait is None and node.facts.merges:
                baseline = await self._baseline(node.flow, node.facts.merges)
                if isinstance(baseline, BaselineWait):
                    wait = StartWait(baseline=baseline)
                else:
                    base_sha = baseline
            if wait is None or wait.model_dump() != node.previous_wait:
                await asyncio.to_thread(self._apply, node, wait, base_sha)
        except Exception:  # noqa: BLE001 -- one broken dependency must not stop other starts
            logger.exception("could not check start dependencies for Flow {}", node.flow.id)

    async def _baseline(self, flow: Flow, merges: dict[int, str]) -> str | BaselineWait:
        if flow.installation_id is None:
            return BaselineWait(reason="verification_unavailable")
        request = (flow.installation_id, flow.repo, flow.base_branch, tuple(merges.items()))
        if cached := self._backoff.get(request):
            return cached[1]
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
        self._backoff[request] = (self.database.now().timestamp() + delay, reason)
        return reason

    def _apply(self, node: PendingStart, wait: StartWait | None, base_sha: str | None) -> None:
        with self.database.transaction() as tx:
            flows = FlowStore(tx)
            if not self.starts.using(tx).lock_current(node):
                return
            if wait is not None:
                flows.set_start_wait(node.flow.id, wait)
            elif flows.release_start(node.flow):
                AttemptService(tx).enqueue_initial(node.flow, base_sha=base_sha)
