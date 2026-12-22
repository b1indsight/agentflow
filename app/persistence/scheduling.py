"""Durable evidence for diagnostic waits. No dispatch or lifecycle writes."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID, uuid4

from psycopg.types.json import Jsonb

from app.domain.models import Flow
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import LIVE_FLOW_SQL, Repository, Row


@dataclass(frozen=True)
class WaitTransition:
    flow_id: int
    job: Row | None
    since: datetime
    evidence: list[Row] | None
    alert_id: UUID | None
    opening: bool
    resolution: tuple[UUID, int] | None


class WaitStore(Repository):
    def resume(self, attempt_id: int) -> None:
        """A prequeued input may run after a higher numbered job has declared a wait."""
        self._db.exec("DELETE FROM scheduling_edges WHERE source_attempt=%s", (attempt_id,))

    def begin_recovery(self) -> None:
        self._db.exec(
            "UPDATE scheduling_waits SET recheck_until=%s WHERE alert_id IS NOT NULL",
            (self._db.now() + self._db.recovery_grace,),
        )

    def declare(self, flow: Flow, job_id: int, children: list[int]) -> None:
        """Pin both attempts at result commit. Never grant access through a declaration."""
        targets = sorted(set(children).intersection(flow.child_flow_ids) - {flow.id})
        self.resume(flow.required_attempt_id)
        self._db.exec(
            "INSERT INTO scheduling_edges(source_attempt,source_job,target_attempt)"
            " SELECT %s,%s,a.id FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            f" WHERE f.id=ANY(%s) AND {LIVE_FLOW_SQL} AND coalesce(a.delivery_version,0)=0",
            (flow.required_attempt_id, job_id, targets),
        )

    def candidates(self) -> list[int]:
        return [row["flow_id"] for row in self._db.all(
            "SELECT flow_id FROM scheduling_waits UNION SELECT j.flow_id FROM jobs j"
            " JOIN flows f ON f.current_attempt_id=j.attempt_id"
            f" WHERE j.state='queued' AND j.kind='initial' AND {LIVE_FLOW_SQL}",
        )]

    def pending(self, ids: list[int], *, lock: bool) -> dict[int, Row]:
        # Only an unbound first assignment can be excluded by other Flows' bindings.
        return {row["flow_id"]: row for row in self._db.all(
            "SELECT j.flow_id,j.id,j.attempt_id,j.attempt,f.repo FROM jobs j"
            " JOIN flows f ON f.current_attempt_id=j.attempt_id"
            " WHERE j.flow_id=ANY(%s) AND j.kind='initial' AND j.state='queued'"
            " ORDER BY j.id" + (" FOR UPDATE OF j" if lock else ""), (ids,),
        )}

    def current(self, ids: list[int]) -> dict[int, Row]:
        return {row["flow_id"]: row for row in self._db.all(
            "SELECT w.*,j.attempt_id FROM scheduling_waits w JOIN jobs j ON j.id=w.job_id"
            " WHERE w.flow_id=ANY(%s)", (ids,),
        )}

    def plan(
        self, ids: list[int], blocked: dict[int, Row], evidence: dict[int, list[Row]], uncertain: set[int],
    ) -> list[WaitTransition]:
        """Decide continuity once, including incomplete evidence during staggered recovery."""
        prior = self.current(ids)
        now = self._db.now()
        continuing = {
            i for i, job in blocked.items() if i in prior and
            (prior[i]["job_id"], prior[i]["dispatch_attempt"]) == (job["id"], job["attempt"])
        }
        # A previously proven wait may depend on another Flow whose Worker has
        # not reconnected yet. Only carry uncertainty along still-current waits.
        recovering = {
            i for i in continuing if i not in evidence and prior[i]["alert_id"]
            and prior[i]["recheck_until"] and prior[i]["recheck_until"] > now
        }
        dependents: dict[int, set[int]] = defaultdict(set)
        for i in recovering:
            for slot in prior[i]["evidence"]:
                dependents[slot["target"]].add(i)
        defer = recovering & uncertain
        pending = list(defer)
        while pending:
            for dependent in dependents[pending.pop()] - defer:
                defer.add(dependent)
                pending.append(dependent)

        changes = []
        for i in sorted((prior.keys() | blocked.keys()) - defer):
            old, proof = prior.get(i), evidence.get(i)
            same = i in continuing
            if old and same and not old["recheck_until"] and old["evidence"] == proof:
                continue
            previous = old["alert_id"] if old else None
            retain = bool(previous and same and proof)
            changes.append(WaitTransition(
                flow_id=i, job=blocked.get(i), since=old["since"] if old and same else now,
                evidence=proof, alert_id=previous if retain else uuid4() if proof else None,
                opening=bool(proof and not retain),
                resolution=(previous, old["attempt_id"]) if old and previous and not retain else None,
            ))
        return changes

    def apply(self, change: WaitTransition) -> None:
        """Publish the locked plan and persist its current indication atomically."""
        now = self._db.now()
        flow_id, job = change.flow_id, change.job
        if change.resolution:
            alert, attempt_id = change.resolution
            ActivityStore(self._db).append(flow_id, Observation(
                key=f"scheduling:{alert}:resolved", source="workflow_result", kind="message",
                attempt_id=attempt_id, author="Controller", title="调度循环等待已解除",
                body="当前已不满足循环等待条件。", occurred_at=now, updated_at=now,
            ))
        if change.resolution or change.alert_id:
            self._db.exec("UPDATE console_flows SET state_version=state_version+1 WHERE flow_id=%s", (flow_id,))
        if not job:
            self._db.exec("DELETE FROM scheduling_waits WHERE flow_id=%s", (flow_id,))
            return
        if change.opening:
            seconds = max(0, int((now - change.since).total_seconds()))
            ActivityStore(self._db).append(flow_id, Observation(
                key=f"scheduling:{change.alert_id}:opened", source="workflow_result", kind="message",
                attempt_id=job["attempt_id"], author="Controller", title="调度循环等待",
                body=f"Flow {flow_id} 已等待 {seconds} 秒，全部可用目录被循环等待占用。",
                occurred_at=now, updated_at=now,
            ))
        self._db.exec(
            "INSERT INTO scheduling_waits(flow_id,job_id,dispatch_attempt,since,alert_id,evidence)"
            " VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(flow_id) DO UPDATE SET recheck_until=NULL,"
            " (job_id,dispatch_attempt,since,alert_id,evidence)="
            " (excluded.job_id,excluded.dispatch_attempt,excluded.since,excluded.alert_id,excluded.evidence)",
            (flow_id, job["id"], job["attempt"], change.since, change.alert_id,
             Jsonb(change.evidence) if change.evidence else None),
        )
