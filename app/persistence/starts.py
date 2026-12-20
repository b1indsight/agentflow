"""Persist immutable start edges and read current, attempt-scoped completion evidence."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from app.contracts.console import BaselineWait, BlockReason, DependencyBlock, StartWait
from app.domain.models import Flow
from app.domain.vcs import is_commit_sha
from app.persistence.database import Repository, Row
from app.persistence.flows import FlowStore


class InvalidDependency(ValueError):
    """Do not disclose whether an inaccessible target exists."""


@dataclass
class Prerequisites:
    attempts: dict[int, int] = field(default_factory=dict)
    merges: dict[int, str] = field(default_factory=dict)
    wait: StartWait = field(default_factory=StartWait)

    def observe(self, row: Row) -> None:
        upstream = row["id"]
        self.attempts[upstream] = row["current_attempt_id"]
        reason: BlockReason
        if row["history_only"] or not row["same_scope"]:
            reason = "unavailable"
        elif row["delivery_state"] == "closed":
            reason = "pr_closed"
        elif row["archive_reason"] == "abandoned":
            reason = "abandoned"
        elif row["state"] == "blocked":
            reason = "execution_blocked"
        elif row["state"] != "archived":
            self.wait.pending.append(upstream)
            return
        elif self._success(row):
            if row["delivery_pr_number"] is not None:
                self.merges[upstream] = row["delivery_merge_commit_sha"]
            return
        else:
            reason = "missing_evidence"
        self.wait.blocked.append(DependencyBlock(flow_id=upstream, reason=reason))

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


class StartStore(Repository):
    def attach(self, flow: Flow, ids: list[int]) -> None:
        # Only the not-yet-selected new Flow can acquire edges. Every target
        # already has a committed Attempt, so a cycle cannot be introduced.
        count = self._db.exec(
            "INSERT INTO flow_start_dependencies(flow_id,upstream_flow_id,position)"
            " SELECT %s,f.id,d.pos FROM unnest(%s::bigint[]) WITH ORDINALITY d(id,pos)"
            " JOIN flows f ON f.id=d.id WHERE f.repo=%s AND f.installation_id=%s"
            " AND NOT f.history_only AND f.current_attempt_id IS NOT NULL"
            " AND EXISTS (SELECT FROM flows WHERE id=%s AND current_attempt_id IS NULL)",
            (flow.id, ids, flow.repo, flow.installation_id, flow.id),
        )
        if count != len(ids):
            raise InvalidDependency()
        FlowStore(self._db).defer_start(flow.id, self.read(flow.id).wait, delay=0)

    def read(self, flow_id: int) -> Prerequisites:
        facts = Prerequisites()
        for row in self._db.all(
            "SELECT f.id,f.current_attempt_id,f.state,f.history_only,f.archive_reason,f.repo,"
            " (f.repo=child.repo AND f.installation_id=child.installation_id) AS same_scope,"
            " a.delivery_state,a.delivery_pr_number,a.delivery_merged_at,a.delivery_merge_commit_sha,"
            " archive.metadata AS archive,correction.metadata AS correction"
            " FROM flow_start_dependencies d JOIN flows child ON child.id=d.flow_id"
            " JOIN flows f ON f.id=d.upstream_flow_id"
            " JOIN attempts a ON a.id=f.current_attempt_id"
            " LEFT JOIN console_activity archive ON archive.flow_id=f.id AND archive.attempt_id=a.id"
            " AND archive.source='flow' AND archive.kind='archive'"
            " LEFT JOIN console_activity correction ON correction.flow_id=f.id AND correction.attempt_id=a.id"
            " AND correction.source='flow' AND correction.kind='archive_correction'"
            " WHERE d.flow_id=%s ORDER BY d.position", (flow_id,),
        ):
            facts.observe(row)
        if not facts.attempts:
            raise InvalidDependency()
        if not facts.wait.pending and not facts.wait.blocked:
            facts.wait.baseline = BaselineWait(reason="checking")
        return facts

    def due(self) -> list[Flow]:
        return self._db.all(
            "SELECT * FROM flows WHERE start_wait IS NOT NULL AND state='queued' AND NOT history_only"
            " AND start_check_at<=%s ORDER BY start_check_at,id LIMIT 32", (self._db.now(),), model=Flow,
        )

    def lock_current(self, flow: Flow, facts: Prerequisites) -> bool:
        # No Worker is owned by a waiting Flow. Do not touch upstream worker
        # slots or jobs. Lock all Flow rows in one order before comparing facts.
        self._db.all("SELECT id FROM flows WHERE id=ANY(%s) ORDER BY id FOR NO KEY UPDATE",
                     ([flow.id, *facts.attempts],))
        return self._db.exists(
            "SELECT FROM flows WHERE id=%s AND current_attempt_id=%s AND state='queued'"
            " AND NOT history_only AND archive_reason IS NULL AND start_wait IS NOT NULL"
            " AND start_check_at=%s AND start_released_attempt_id IS NULL",
            (flow.id, flow.required_attempt_id, flow.start_check_at),
        ) and self.read(flow.id) == facts
