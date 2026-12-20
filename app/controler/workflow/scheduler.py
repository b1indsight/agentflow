"""Schedule first starts from the current dependency graph, independently of Worker assignment."""

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import datetime
from graphlib import CycleError, TopologicalSorter
from itertools import batched

from loguru import logger

from app.contracts.console import BaselineWait, BlockReason, DependencyBlock, StartWait
from app.controler.tasks import periodic
from app.controler.workflow.attempts import AttemptService
from app.domain.models import Flow
from app.domain.vcs import is_commit_sha
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository, retry_delay
from app.github import repositories as repo_api
from app.persistence.database import Database, Row
from app.persistence.flows import FlowStore


@dataclass
class Prerequisites:
    evidence: dict[int, tuple[int | None, int | None]] = field(default_factory=dict)
    merges: dict[int, str] = field(default_factory=dict)
    pending: list[int] = field(default_factory=list)
    blocked: dict[int, BlockReason] = field(default_factory=dict)

    @property
    def ready(self) -> bool:
        return not self.pending and not self.blocked

    @classmethod
    def evaluate(cls, flow: Flow, evidence: dict[int, Row]) -> "Prerequisites":
        facts = cls()
        for upstream in flow.depends_on:
            facts.observe(flow, upstream, evidence.get(upstream))
        return facts

    def observe(self, flow: Flow, upstream: int, row: Row | None) -> None:
        if not row:
            self.evidence[upstream] = (None, None)
            self.blocked[upstream] = "unavailable"
            return
        self.evidence[upstream] = (row["current_attempt_id"], row["delivery_pr_number"])
        reason: BlockReason
        if (row["history_only"] or row["repo"] != flow.repo or flow.installation_id is None
                or row["installation_id"] != flow.installation_id):
            reason = "unavailable"
        elif row["delivery_state"] == "closed":
            reason = "pr_closed"
        elif row["archive_reason"] == "abandoned":
            reason = "abandoned"
        elif row["state"] == "blocked":
            reason = "execution_blocked"
        elif row["state"] != "archived":
            self.pending.append(upstream)
            return
        elif self._success(row):
            if row["delivery_pr_number"] is not None:
                self.merges[upstream] = row["delivery_merge_commit_sha"]
            return
        else:
            reason = "missing_evidence"
        self.blocked[upstream] = reason

    @staticmethod
    def _success(row: Row) -> bool:
        archive = row["archive"]
        if not archive or row["archive_reason"] != "succeeded" or archive.get("repo") != row["repo"]:
            return False
        pr = row["delivery_pr_number"]
        if archive.get("pr_number") != pr:
            return False
        if pr is None:
            return (row["delivery_state"] in (None, "none")
                    and archive.get("archive_reason") == "succeeded"
                    and bool((archive.get("archive_summary") or "").strip()))
        # A late merge only counts if the archive was actually corrected.
        evidence = row["correction"] or archive
        try:
            merged_at = datetime.fromisoformat(evidence["merged_at"])
        except (KeyError, TypeError, ValueError):
            return False
        return bool(row["delivery_state"] == "merged" and merged_at == row["delivery_merged_at"]
                    and is_commit_sha(row["delivery_merge_commit_sha"]) and evidence.get("pr_number") == pr
                    and evidence.get("merge_commit_sha") == row["delivery_merge_commit_sha"]
                    and evidence.get("after", evidence.get("archive_reason")) == "succeeded")


@dataclass
class PendingStart:
    flow: Flow
    facts: Prerequisites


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
        self._backoff: dict[BaselineRequest, tuple[float, BaselineWait]] = {}

    @staticmethod
    def snapshot(tx: Database, flow_ids: list[int] | None = None) -> dict[int, PendingStart]:
        """Build one graph from the caller's read snapshot, scoped to active ancestors for queries."""
        flows = FlowStore(tx)
        candidates = flows.start_candidates(flow_ids)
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

    def start_waits(self, tx: Database, flow_ids: list[int]) -> dict[int, StartWait]:
        """Explain the requested starts without dispatch, remote reads or backoff changes."""
        if not flow_ids:
            return {}
        nodes = self.snapshot(tx, flow_ids)
        _, affected = self._start_order(nodes)
        waits = {}
        for key in flow_ids:
            if key not in nodes:
                continue
            node = nodes[key]
            facts = node.facts
            wait = StartWait(
                pending=[i for i in facts.pending if i not in affected],
                blocked=[DependencyBlock(flow_id=i, reason=facts.blocked.get(i, "unavailable"))
                         for i in facts.evidence if i in facts.blocked or i in affected],
            )
            if facts.ready:
                wait.baseline = self._baseline_wait(node) or BaselineWait(reason="checking")
            waits[key] = wait
        return waits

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
        self._backoff = {k: v for k, v in self._backoff.items() if v[0] > now}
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

    def _baseline_wait(self, node: PendingStart) -> BaselineWait | None:
        """Read only an unexpired retry reason for exactly this set of inputs."""
        cached = self._backoff.get(_request(node))
        return cached[1] if cached and cached[0] > self.database.now().timestamp() else None

    async def _baseline(self, node: PendingStart) -> str | None:
        flow, merges = node.flow, node.facts.merges
        if flow.installation_id is None or self._baseline_wait(node):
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
            if not flows.lock_start(node.flow):
                return
            evidence = flows.upstream_evidence(set(node.flow.depends_on))
            if Prerequisites.evaluate(node.flow, evidence) == node.facts:
                AttemptService(tx).enqueue_initial(node.flow, base_sha=base_sha)
