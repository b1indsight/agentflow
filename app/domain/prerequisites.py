"""Evaluate first-start prerequisites from a single set of observed facts."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Literal

from app.domain.models import Flow
from app.domain.vcs import is_commit_sha

type BlockReason = Literal["execution_blocked", "pr_closed", "abandoned", "unavailable", "missing_evidence"]
type BaselineRequest = tuple[int | None, str, str, tuple[tuple[int, int | None, int | None, str | None], ...]]


def cycle_dependents(active: Mapping[int, Flow]) -> set[int]:
    """Find page ancestors on or leading to a cycle without sorting or scheduling them."""
    affected: set[int] = set()
    done: set[int] = set()
    for root in active:
        if root in done:
            continue
        # Only a repeat on the current path is a cycle. Siblings may share ancestors.
        path = {root}
        stack = [(root, iter(active[root].depends_on))]
        while stack:
            current, parents = stack[-1]
            parent = next(parents, None)
            if parent is None:
                stack.pop()
                path.remove(current)
                done.add(current)
                if stack and current in affected:
                    affected.add(stack[-1][0])
            elif parent in path or parent in affected:
                affected.add(current)
            elif parent in active and parent not in done:
                path.add(parent)
                stack.append((parent, iter(active[parent].depends_on)))
    return affected


@dataclass(frozen=True)
class UpstreamEvidence:
    id: int
    current_attempt_id: int
    state: str
    history_only: bool
    archive_reason: str | None
    repo: str
    installation_id: int | None
    delivery_state: str | None
    delivery_pr_number: int | None
    delivery_merged_at: datetime | None
    delivery_merge_commit_sha: str | None
    archive: Mapping[str, Any] | None
    correction: Mapping[str, Any] | None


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
    def evaluate(cls, flow: Flow, evidence: Mapping[int, UpstreamEvidence]) -> "Prerequisites":
        facts = cls()
        for upstream in flow.depends_on:
            facts._observe(flow, upstream, evidence.get(upstream))
        return facts

    def baseline_request(self, flow: Flow) -> BaselineRequest:
        inputs = tuple((key, attempt, pr, self.merges.get(key)) for key, (attempt, pr) in self.evidence.items())
        return flow.installation_id, flow.repo, flow.base_branch, inputs

    def _observe(self, flow: Flow, upstream: int, row: UpstreamEvidence | None) -> None:
        if not row:
            self.evidence[upstream] = (None, None)
            self.blocked[upstream] = "unavailable"
            return
        self.evidence[upstream] = (row.current_attempt_id, row.delivery_pr_number)
        reason: BlockReason
        if (row.history_only or row.repo != flow.repo or flow.installation_id is None
                or row.installation_id != flow.installation_id):
            reason = "unavailable"
        elif row.delivery_state == "closed":
            reason = "pr_closed"
        elif row.archive_reason == "abandoned":
            reason = "abandoned"
        elif row.state == "blocked":
            reason = "execution_blocked"
        elif row.state != "archived":
            self.pending.append(upstream)
            return
        elif self._success(row):
            if row.delivery_pr_number is not None and row.delivery_merge_commit_sha is not None:
                self.merges[upstream] = row.delivery_merge_commit_sha
            return
        else:
            reason = "missing_evidence"
        self.blocked[upstream] = reason

    @staticmethod
    def _success(row: UpstreamEvidence) -> bool:
        archive = row.archive
        if not archive or row.archive_reason != "succeeded" or archive.get("repo") != row.repo:
            return False
        pr = row.delivery_pr_number
        if archive.get("pr_number") != pr:
            return False
        if pr is None:
            return (row.delivery_state in (None, "none")
                    and archive.get("archive_reason") == "succeeded"
                    and bool((archive.get("archive_summary") or "").strip()))
        # A late merge only counts if the archive was actually corrected.
        evidence = row.correction or archive
        try:
            merged_at = datetime.fromisoformat(evidence["merged_at"])
        except (KeyError, TypeError, ValueError):
            return False
        return bool(row.delivery_state == "merged" and merged_at == row.delivery_merged_at
                    and is_commit_sha(row.delivery_merge_commit_sha) and evidence.get("pr_number") == pr
                    and evidence.get("merge_commit_sha") == row.delivery_merge_commit_sha
                    and evidence.get("after", evidence.get("archive_reason")) == "succeeded")
