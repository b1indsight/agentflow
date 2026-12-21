"""Join permanent finish evidence to the creator's individual notification receipts."""

from app.contracts.turn import TurnContext
from app.domain.models import Flow
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import Repository, Row
from app.persistence.results import UNCONFIRMED_EFFECT_SQL, ResultStore


class CompletionStore(Repository):
    def created_by(self, child: Flow, caller: Flow) -> bool:
        saved = self._db.scalar(
            "SELECT metadata->>'turn' FROM console_activity WHERE flow_id=%s AND source='flow' AND kind='created'",
            (child.id,),
        )
        return bool(saved and TurnContext.model_validate_json(saved).source == f"flow:{caller.id}")

    def finishes(self, child: Flow, caller: Flow) -> list[Row]:
        # Keep missing recipients in the result. Batch activation still updates each original notification.
        rows = self._db.all(
            "SELECT r.metadata, r.version, s.key IS NOT NULL AS settled, n.state='active' AS delivered"
            " FROM console_activity r LEFT JOIN notify n ON n.event_type='coding_result'"
            " AND n.event_id=r.metadata->>'job_id' AND n.recipient=%s AND n.target_attempt=%s"
            " AND n.payload->>'flow_id'=r.flow_id::text AND n.payload->>'attempt_id'=r.attempt_id::text"
            " LEFT JOIN console_activity s ON s.flow_id=r.flow_id AND s.attempt_id=r.attempt_id"
            " AND s.source='workflow_result' AND s.key='settled:'||(r.metadata->>'job_id')"
            " WHERE r.flow_id=%s AND r.attempt_id=%s AND r.source='workflow_result'"
            " AND r.key='workflow_result:'||(r.metadata->>'job_id') ORDER BY r.version",
            (f"flow:{caller.id}", caller.required_attempt_id, child.id, child.required_attempt_id),
        )

        # Before v65 the activity only carried a Job ID. Recover explicit finishes
        # from the validated result plan, never by splitting agent-controlled prose.
        finishes = []
        for row in rows:
            facts = row["metadata"]
            if "delivery_version" not in facts:
                plan = ResultStore(self._db).get_plan(facts["job_id"])
                if plan and not plan.finish_summary:
                    continue
                if (plan and plan.delivery and plan.attempt_id == child.required_attempt_id
                        and plan.flow_id == child.id):
                    facts.update(delivery_version=plan.delivery.version + 1, summary=plan.finish_summary)
                else:
                    row["delivered"] = False
            finishes.append(row)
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

    def receipt(self, child: Flow, key: str) -> Row | None:
        return self._db.one(
            "SELECT attempt_id,metadata FROM console_activity"
            " WHERE flow_id=%s AND source='workflow_result' AND key=%s",
            (child.id, key),
        )

    def record(self, child: Flow, caller: Flow, key: str, title: str, **facts: str | int | None) -> None:
        now = self._db.now()
        ActivityStore(self._db).append(child.id, Observation(
            key=key, source="workflow_result", kind="message", attempt_id=child.required_attempt_id,
            occurred_at=now, updated_at=now, author=f"flow:{caller.id}", title=title,
            metadata={"creator": caller.id, "creator_attempt": caller.required_attempt_id, **facts},
        ))
