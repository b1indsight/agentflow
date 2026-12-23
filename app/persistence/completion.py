"""Join permanent finish evidence to the creator's individual notification receipts."""

from dataclasses import dataclass

from app.contracts.turn import TurnContext
from app.domain.models import Flow
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import Repository, Row
from app.persistence.job_activity import activity_keys
from app.persistence.results import UNCONFIRMED_EFFECT_SQL, ResultStore


@dataclass(frozen=True)
class FinishEvidence:
    job_id: int
    activity_version: int
    delivery_version: int | None
    summary: str
    queued_input: bool
    delivered: bool
    settled: bool


class CompletionStore(Repository):
    def created_by(self, child: Flow, caller: Flow) -> bool:
        saved = self._db.scalar(
            "SELECT metadata->>'turn' FROM console_activity WHERE flow_id=%s AND source='flow' AND kind='created'",
            (child.id,),
        )
        return bool(saved and TurnContext.model_validate_json(saved).source == f"flow:{caller.id}")

    def finishes(self, child: Flow, caller: Flow) -> list[FinishEvidence]:
        # Keep missing recipients in the result. Batch activation still updates each original notification.
        rows = self._db.all(
            "SELECT r.metadata, r.version, n.state='active' AS delivered,"
            " EXISTS (SELECT FROM console_activity s WHERE s.flow_id=r.flow_id AND s.attempt_id=r.attempt_id"
            " AND s.source='workflow_result' AND s.key IN ('job:'||(r.metadata->>'job_id')||':settled',"
            " 'settled:'||(r.metadata->>'job_id'))) AS settled"
            " FROM console_activity r LEFT JOIN notify n ON n.event_type='coding_result'"
            " AND n.event_id=r.metadata->>'job_id' AND n.recipient=%s AND n.target_attempt=%s"
            " AND n.payload->>'flow_id'=r.flow_id::text AND n.payload->>'attempt_id'=r.attempt_id::text"
            " WHERE r.flow_id=%s AND r.attempt_id=%s AND r.source='workflow_result' AND r.kind='message'"
            # Constant prefixes give the index bounds that per-row metadata cannot provide.
            " AND (starts_with(r.key,'job:') OR starts_with(r.key,'workflow_result:'))"
            " AND r.key IN ('job:'||(r.metadata->>'job_id')||':result',"
            " 'workflow_result:'||(r.metadata->>'job_id')) ORDER BY r.version",
            (f"flow:{caller.id}", caller.required_attempt_id, child.id, child.required_attempt_id),
        )

        # Before v65 the activity only carried a Job ID. Recover explicit finishes
        # from the validated result plan, never by splitting agent-controlled prose.
        finishes = []
        seen: set[int] = set()
        for row in rows:
            facts = row["metadata"]
            job_id = facts["job_id"]
            # A replay under another spelling must not move the post-finish input boundary.
            if job_id in seen:
                continue
            seen.add(job_id)
            version = facts.get("delivery_version")
            summary = facts.get("summary", "")
            # Incomplete current metadata cannot prove the queue was empty.
            queued_input = facts.get("queued_input") is not False
            if "delivery_version" not in facts:
                plan = ResultStore(self._db).get_plan(job_id)
                if plan and not plan.finish_summary:
                    continue
                if (plan and plan.delivery and plan.attempt_id == child.required_attempt_id
                        and plan.flow_id == child.id and plan.finish_summary):
                    version = plan.delivery.version + 1
                    summary = plan.finish_summary
                    # Legacy plans predate the queue snapshot. Live jobs and later inputs
                    # are still checked under the workflow lock before archival.
                    queued_input = False
            finishes.append(FinishEvidence(
                job_id=job_id, activity_version=row["version"], delivery_version=version,
                summary=summary, queued_input=queued_input, settled=row["settled"],
                delivered=version is not None and row["delivered"] is True,
            ))
        return finishes

    def pending_pr(self, child: Flow) -> bool:
        return self._db.exists(
            "SELECT FROM result_effects e JOIN jobs j ON j.id=e.job_id"
            f" WHERE j.attempt_id=%s AND e.payload->>'kind'='pull_request' AND {UNCONFIRMED_EFFECT_SQL}",
            (child.required_attempt_id,),
        )

    def has_work(self, child: Flow, version: int) -> bool:
        # Inputs accepted after the result invalidate it even if the queued job was later withdrawn.
        return self._db.exists(
            "SELECT FROM jobs WHERE attempt_id=%s AND state IN ('queued','running')"
            " UNION ALL SELECT FROM console_activity WHERE flow_id=%s AND attempt_id=%s"
            " AND source='agent_task' AND version>%s",
            (child.required_attempt_id, child.id, child.required_attempt_id, version),
        )

    def receipts(self, child: Flow, key: str) -> list[Row]:
        return self._db.all(
            "SELECT DISTINCT attempt_id,metadata FROM console_activity"
            " WHERE flow_id=%s AND source='workflow_result' AND key=ANY(%s)",
            (child.id, activity_keys(key)),
        )

    def record(self, child: Flow, caller: Flow, key: str, title: str, **facts: str | int | None) -> None:
        now = self._db.now()
        ActivityStore(self._db).append(child.id, Observation(
            key=key, source="workflow_result", kind="message", attempt_id=child.required_attempt_id,
            occurred_at=now, updated_at=now, author=f"flow:{caller.id}", title=title,
            metadata={"creator": caller.id, "creator_attempt": caller.required_attempt_id, **facts},
        ))
