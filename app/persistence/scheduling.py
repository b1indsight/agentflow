"""Durable evidence for diagnostic waits. No dispatch or lifecycle writes."""

from uuid import uuid4

from psycopg.types.json import Jsonb

from app.domain.models import Flow
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import LIVE_FLOW_SQL, Repository, Row


class WaitStore(Repository):
    def declare(self, flow: Flow, job_id: int, children: list[int]) -> None:
        """Pin both attempts at result commit. Never grant access through a declaration."""
        targets = sorted(set(children).intersection(flow.child_flow_ids) - {flow.id})
        self._db.exec(
            "DELETE FROM scheduling_edges WHERE source_attempt=%s", (flow.required_attempt_id,),
        )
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

    def pending(self, ids: list[int]) -> dict[int, Row]:
        # Only an unbound first assignment can be excluded by other Flows' bindings.
        return {row["flow_id"]: row for row in self._db.all(
            "SELECT j.flow_id,j.id,j.attempt_id,j.attempt,f.repo FROM jobs j"
            " JOIN flows f ON f.current_attempt_id=j.attempt_id"
            " WHERE j.flow_id=ANY(%s) AND j.kind='initial' AND j.state='queued'"
            " ORDER BY j.id FOR UPDATE OF j", (ids,),
        )}

    def current(self, ids: list[int]) -> dict[int, Row]:
        return {row["flow_id"]: row for row in self._db.all(
            "SELECT w.*,j.attempt_id FROM scheduling_waits w JOIN jobs j ON j.id=w.job_id"
            " WHERE w.flow_id=ANY(%s)", (ids,),
        )}

    def update(self, flow_id: int, old: Row | None, job: Row | None, evidence: list[Row] | None) -> None:
        """Publish transitions in the same transaction as the durable current indication."""
        now = self._db.now()
        same = old is not None and job is not None and (old["job_id"], old["dispatch_attempt"]) == (job["id"], job["attempt"])
        alert = old["alert_id"] if old else None
        if old and alert and not (same and evidence):
            ActivityStore(self._db).append(flow_id, Observation(
                key=f"scheduling:{alert}:resolved", source="workflow_result", kind="message",
                attempt_id=old["attempt_id"], author="Controller", title="调度循环等待已解除",
                body="当前已不满足循环等待条件。", occurred_at=now, updated_at=now,
            ))
            alert = None
        if old and same and old["evidence"] == evidence:
            return
        if (old and old["alert_id"]) or evidence:
            self._db.exec("UPDATE console_flows SET state_version=state_version+1 WHERE flow_id=%s", (flow_id,))
        if not job:
            if old:
                self._db.exec("DELETE FROM scheduling_waits WHERE flow_id=%s", (flow_id,))
            return
        since = old["since"] if same and old else now
        if evidence and not alert:
            alert = uuid4()
            ActivityStore(self._db).append(flow_id, Observation(
                key=f"scheduling:{alert}:opened", source="workflow_result", kind="message",
                attempt_id=job["attempt_id"], author="Controller", title="调度循环等待",
                body=f"Flow {flow_id} 已等待 {max(0, int((now-since).total_seconds()))} 秒，全部可用目录被循环等待占用。",
                occurred_at=now, updated_at=now,
            ))
        self._db.exec(
            "INSERT INTO scheduling_waits(flow_id,job_id,dispatch_attempt,since,alert_id,evidence)"
            " VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT(flow_id) DO UPDATE SET"
            " (job_id,dispatch_attempt,since,alert_id,evidence)="
            " (excluded.job_id,excluded.dispatch_attempt,excluded.since,excluded.alert_id,excluded.evidence)",
            (flow_id, job["id"], job["attempt"], since, alert, Jsonb(evidence) if evidence else None),
        )
