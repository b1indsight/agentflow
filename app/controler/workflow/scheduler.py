"""Schedule first starts from the current dependency graph, independently of Worker assignment."""

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass
from graphlib import CycleError, TopologicalSorter
from itertools import batched
from types import MappingProxyType

from loguru import logger

from app.contracts.console import BaselineWait
from app.controler.tasks import periodic
from app.controler.workflow.attempts import AttemptService
from app.domain.models import Flow
from app.domain.prerequisites import BaselineRequest, Prerequisites
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository, retry_delay
from app.github import repositories as repo_api
from app.persistence.database import Database
from app.persistence.flows import FlowStore


@dataclass
class PendingStart:
    flow: Flow
    facts: Prerequisites


class FlowSchedulingService:
    def __init__(self, database: Database, github: GitHubApp) -> None:
        self.database = database
        self.github = github
        self._backoff: dict[BaselineRequest, tuple[float, BaselineWait]] = {}

    @property
    def baseline_failures(self) -> MappingProxyType[BaselineRequest, tuple[float, BaselineWait]]:
        """Expose the current retry reasons without granting access to scheduling operations."""
        return MappingProxyType(self._backoff)

    @staticmethod
    def snapshot(tx: Database) -> dict[int, PendingStart]:
        """Build the active graph from one read snapshot."""
        flows = FlowStore(tx)
        candidates = flows.start_candidates()
        if not candidates:
            return {}
        evidence = flows.upstream_evidence({key for flow in candidates for key in flow.depends_on})
        return {flow.id: PendingStart(flow, Prerequisites.evaluate(flow, evidence)) for flow in candidates}

    @staticmethod
    def _start_order(nodes: dict[int, PendingStart]) -> tuple[list[int], set[int]]:
        """Return the traversable order and nodes in or downstream of an invalid cycle."""
        graph = TopologicalSorter({key: node.facts.evidence.keys() for key, node in nodes.items()})
        try:
            graph.prepare()
        except CycleError:
            # get_ready still exposes all components independent of the cycle.
            pass
        order: list[int] = []
        while graph.is_active():
            layer = graph.get_ready()
            order.extend(key for key in layer if key in nodes)
            graph.done(*layer)
        return order, nodes.keys() - set(order)

    def select_starts(self, nodes: dict[int, PendingStart]) -> Iterator[PendingStart]:
        """Visiting a predecessor never implies that it has succeeded."""
        order, affected = self._start_order(nodes)
        if affected:
            logger.error("Cycle in Flow start dependencies affects {}", sorted(affected))
        for key in order:
            if nodes[key].facts.ready:
                yield nodes[key]

    def _load_graph(self) -> dict[int, PendingStart]:
        with self.database.read_snapshot() as tx:
            return self.snapshot(tx)

    async def run(self, interval: float) -> None:
        """Rebuild on startup, committed Flow changes, reconnect or periodic recovery."""
        async for _ in periodic(interval, subscribe=self.database.listener.next_flow_change):
            try:
                await self.schedule_once()
            except Exception:  # noqa: BLE001 -- recover after database outages
                logger.exception("dependency scan failed")

    async def schedule_once(self) -> None:
        nodes = await asyncio.to_thread(self._load_graph)
        now = self.database.now().timestamp()
        # Keep the mapping behind the console's read-only view alive across scans.
        for key, (deadline, _) in list(self._backoff.items()):
            if deadline <= now:
                del self._backoff[key]
        for batch in batched(self.select_starts(nodes), 8):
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

    async def _baseline(self, node: PendingStart) -> str | None:
        flow, merges = node.flow, node.facts.merges
        key = node.facts.baseline_request(flow)
        cached = self._backoff.get(key)
        if flow.installation_id is None or (cached and cached[0] > self.database.now().timestamp()):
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
        self._backoff[key] = (self.database.now().timestamp() + delay, reason)
        return None

    def _apply(self, node: PendingStart, base_sha: str | None) -> None:
        with self.database.transaction() as tx:
            flows = FlowStore(tx)
            if not flows.lock_start(node.flow):
                return
            evidence = flows.upstream_evidence(set(node.flow.depends_on))
            if Prerequisites.evaluate(node.flow, evidence) == node.facts:
                AttemptService(tx).enqueue_initial(node.flow, base_sha=base_sha)
