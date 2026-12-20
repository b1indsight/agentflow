"""Read start dependencies and current, attempt-scoped completion evidence."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from graphlib import CycleError, TopologicalSorter

from app.contracts.console import BlockReason
from app.domain.models import Flow
from app.domain.vcs import is_commit_sha
from app.persistence.database import Repository, Row


@dataclass
class Prerequisites:
    evidence: dict[int, tuple[int | None, int | None]] = field(default_factory=dict)
    merges: dict[int, str] = field(default_factory=dict)
    pending: list[int] = field(default_factory=list)
    blocked: dict[int, BlockReason] = field(default_factory=dict)

    @property
    def ready(self) -> bool:
        return not self.pending and not self.blocked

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


def start_order(nodes: dict[int, PendingStart]) -> tuple[list[int], set[int]]:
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


# Admission is permanent across Attempts, even if the first INITIAL was cancelled.
_WAITING = (
    "cardinality(f.depends_on)>0 AND NOT EXISTS"
    " (SELECT FROM jobs j WHERE j.flow_id=f.id AND j.kind='initial')"
)
_ACTIVE = (
    "f.state='queued' AND NOT f.history_only"
    f" AND f.archive_reason IS NULL AND f.current_attempt_id IS NOT NULL AND {_WAITING}"
)


class StartStore(Repository):
    def awaiting_start(self, flow: Flow) -> bool:
        return bool(flow.depends_on) and self._db.exists(
            f"SELECT FROM flows f WHERE f.id=%s AND {_WAITING}", (flow.id,),
        )

    def snapshot(self, flow_ids: list[int] | None = None) -> dict[int, PendingStart]:
        """Load the active graph, optionally restricted to a page and its active ancestors."""
        active = f"SELECT f.* FROM flows f WHERE {_ACTIVE}"
        with self._db.read_snapshot() as tx:
            if flow_ids is None:
                rows = tx.all(active + " ORDER BY f.id")
            else:
                # UNION visits shared ancestors once and terminates even on corrupt cycles.
                rows = tx.all(
                    f"WITH RECURSIVE active AS NOT MATERIALIZED ({active}), reachable(id) AS ("
                    " SELECT id FROM active WHERE id=ANY(%s)"
                    " UNION SELECT unnest(a.depends_on::bigint[]) FROM reachable r JOIN active a ON a.id=r.id)"
                    " SELECT a.* FROM active a JOIN reachable r ON r.id=a.id", (flow_ids,),
                )
            nodes = {row["id"]: PendingStart(Flow.model_validate(row), Prerequisites()) for row in rows}
            if nodes:
                self.using(tx)._populate(nodes)
            return nodes

    def read(self, flow: Flow) -> Prerequisites:
        node = PendingStart(flow, Prerequisites())
        self._populate({flow.id: node})
        return node.facts

    def _populate(self, nodes: dict[int, PendingStart]) -> None:
        ids = {key for node in nodes.values() for key in node.flow.depends_on}
        evidence = {row["id"]: row for row in self._db.all(
            "SELECT f.id,f.current_attempt_id,f.state,f.history_only,f.archive_reason,f.repo,f.installation_id,"
            " a.delivery_state,a.delivery_pr_number,a.delivery_merged_at,a.delivery_merge_commit_sha,"
            " archive.metadata AS archive,correction.metadata AS correction"
            " FROM flows f JOIN attempts a ON a.id=f.current_attempt_id AND a.flow_id=f.id"
            " LEFT JOIN console_activity archive ON archive.flow_id=f.id AND archive.attempt_id=a.id"
            " AND archive.source='flow' AND archive.kind='archive'"
            " LEFT JOIN console_activity correction ON correction.flow_id=f.id AND correction.attempt_id=a.id"
            " AND correction.source='flow' AND correction.kind='archive_correction'"
            " WHERE f.id=ANY(%s)", (list(ids),),
        )}
        for node in nodes.values():
            for upstream in node.flow.depends_on:
                node.facts.observe(node.flow, upstream, evidence.get(upstream))

    def lock_current(self, node: PendingStart) -> bool:
        # Lock all related Flows in one order. Never hold these locks over remote I/O.
        flow = node.flow
        self._db.all("SELECT id FROM flows WHERE id=ANY(%s) ORDER BY id FOR NO KEY UPDATE",
                     ([flow.id, *node.facts.evidence],))
        # Use a new statement after waiting for locks to see another scheduler's committed INITIAL.
        return self._db.exists(
            f"SELECT FROM flows f WHERE {_ACTIVE} AND f.id=%s AND f.current_attempt_id=%s"
            " AND repo=%s AND installation_id IS NOT DISTINCT FROM %s AND base_branch=%s"
            " AND depends_on::bigint[]=%s::bigint[]",
            (flow.id, flow.required_attempt_id, flow.repo, flow.installation_id, flow.base_branch, flow.depends_on),
        ) and self.read(flow) == node.facts
