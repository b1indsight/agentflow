"""Persistence for prepared results, ordered external effects, and Flow tool receipts."""

from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime, timedelta

from psycopg.types.json import Jsonb

from app.contracts.result_models import EffectReceipt, EffectRecord, EffectState, ResultPlan
from app.domain.delivery_models import DeliveryReceipt
from app.domain.models import FlowToolCall, Job
from app.github import GitHubError, retry_delay
from app.persistence.database import Repository, required

# Settlement predicate for result_effects AS e, shared by archive, stop, and binding release.
# Skipped display labels retain uncertain-write evidence without blocking business settlement.
UNCONFIRMED_EFFECT_SQL = (
    "e.dispatched_at IS NOT NULL AND e.receipt IS NULL"
    " AND (e.state<>'skipped' OR e.payload->>'kind' IS DISTINCT FROM 'label')"
)

# A dispatched execution with no result needs an exact stop confirmation.
UNSETTLED_EXECUTION_SQL = (
    "(j.state='running' OR ((j.started_at IS NOT NULL OR j.dispatch_authorized_at IS NOT NULL)"
    " AND j.result_received_at IS NULL AND NOT EXISTS (SELECT 1 FROM execution_stops s"
    " WHERE s.job_id=j.id AND s.assignment_token=j.assignment_token AND s.state='confirmed')))"
)

# Only an unassigned Control notice owns no executor or directory. Keep
# unknown/corrupt inboxes resource-blocking; terminal.type alone grants nothing.
# Shared settlement queries use jobs AS j.
RESOURCE_JOB_SQL = (
    "NOT COALESCE(j.kind='archive' AND j.assigned_worker_id IS NULL"
    " AND j.assignment_token IS NULL AND j.workspace IS NULL AND j.generation IS NULL"
    " AND j.started_at IS NULL AND j.dispatch_authorized_at IS NULL"
    " AND jsonb_typeof(j.result_payload->'version')='number'"
    " AND j.result_payload->>'version'='3' AND j.result_payload->>'source'='control'"
    " AND j.result_payload->'terminal'->>'type'='merge_archive',FALSE)"
)


class ResultStore(Repository):
    """Share the database context's connection, including its explicit transaction when preparing."""

    def get_plan(self, job_id: int) -> ResultPlan | None:
        """Read executable intent only; frozen historical JSON stays untouched and unparsed."""
        row = self._db.one(
            "SELECT r.plan,r.digest,j.flow_id,j.attempt_id,j.result_digest"
            " FROM result_applications r JOIN jobs j ON j.id=r.job_id JOIN flows f ON f.id=j.flow_id"
            " WHERE r.job_id=%s AND NOT f.history_only",
            (job_id,),
        )
        if row is None:
            return None
        data = row["plan"]
        if (data.get("job_id") != job_id or data.get("flow_id") != row["flow_id"]
                or data.get("digest") != row["digest"] or row["digest"] != row["result_digest"]):
            raise ValueError("result plan owner or digest conflicts with inbox")
        plan = ResultPlan.model_validate(data)
        if plan.attempt_id != row["attempt_id"] or (plan.delivery is not None and
                (plan.delivery.flow_id, plan.delivery.attempt_id) != (plan.flow_id, plan.attempt_id)):
            raise ValueError("result plan belongs to another Attempt")
        return plan

    def defer_verification(
        self, job: Job, error: GitHubError, *, deadline: datetime | None = None, prepared: bool = False,
    ) -> bool:
        """Persist the next allowed read. Return False if it would exceed the retry window."""
        assert job.flow_id is not None
        with self._db.transaction() as tx:
            tx.lock_workflow(job.flow_id)
            current = tx.lock_job(job.id)
            if (current is None or current.result_digest != job.result_digest
                    or current.result_applied_at is not None
                    or (job.continues_pr and not prepared and ResultStore(tx).get_plan(job.id) is not None)):
                return True
            failures = current.verify_failures + 1
            now = tx.now()
            delay = retry_delay(failures, now, error)
            if deadline is not None and delay >= (deadline - now).total_seconds():
                return False
            next_at = now + timedelta(seconds=delay)
            tx.exec(
                "UPDATE jobs SET verify_failures=%s,verify_next_at=GREATEST(verify_next_at,%s),"
                " verify_last_error=%s,last_error=%s WHERE id=%s",
                (failures, next_at, str(error), str(error), job.id),
            )
            return True

    def prepare(self, plan: ResultPlan) -> None:
        """Reserve a frozen plan and its effects atomically; caller holds the workflow/job locks."""
        now = self._db.now()
        with self._db.connection() as connection:
            inserted = connection.execute(
                "INSERT INTO result_applications(job_id,digest,plan,created_at)"
                " VALUES (%s,%s,%s,%s) ON CONFLICT(job_id) DO NOTHING RETURNING job_id",
                (plan.job_id, plan.digest, Jsonb(plan.model_dump(mode="json")), now),
            ).fetchone()
            if inserted is None:
                previous = self.get_plan(plan.job_id)
                if previous is None or previous.digest != plan.digest:
                    raise ValueError("result plan digest conflicts with persisted result")
                return
            # A completed verification also retires its mirrored error, not unrelated failures.
            connection.execute(
                "UPDATE jobs SET verify_failures=0,verify_next_at=NULL,"
                " last_error=NULLIF(last_error,verify_last_error),verify_last_error=NULL WHERE id=%s",
                (plan.job_id,),
            )
            for position, effect in enumerate(plan.effects):
                connection.execute(
                    "INSERT INTO result_effects(job_id,effect_key,position,payload,state,"
                    " next_attempt_at) VALUES (%s,%s,%s,%s,%s,%s)",
                    (plan.job_id, effect.key, position, Jsonb(effect.model_dump(mode="json")),
                     EffectState.PENDING, now),
                )

    def list_effects(self, job_id: int) -> list[EffectRecord]:
        return self._db.all(
            "SELECT * FROM result_effects WHERE job_id=%s ORDER BY position",
            (job_id,), model=EffectRecord,
        )

    def claim(self, job_id: int, token: str) -> EffectRecord | None:
        """Claim only the first unfinished effect, including reconciliation of an expired sender."""
        now = self._db.now()
        return self._db.one(
            "UPDATE result_effects SET state=%s,claimed_by=%s,claim_expires_at=%s,"
            " attempts=attempts+1 WHERE (job_id,position)=(SELECT job_id,position"
            " FROM result_effects WHERE job_id=%s AND state NOT IN (%s,%s)"
            " ORDER BY position LIMIT 1) AND state<>%s AND next_attempt_at<=%s"
            " AND (claimed_by IS NULL OR claim_expires_at<=%s) RETURNING *",
            (EffectState.RUNNING, token, now + timedelta(minutes=5), job_id,
             EffectState.SUCCEEDED, EffectState.SKIPPED, EffectState.FAILED, now, now),
            model=EffectRecord,
        )

    def mark_dispatched(self, record: EffectRecord) -> None:
        """Persist the uncertain-outcome boundary before making a potentially non-idempotent call."""
        now = self._db.now()
        updated = self._db.exec(
            "UPDATE result_effects SET dispatched_at=COALESCE(dispatched_at,%s)"
            " WHERE job_id=%s AND effect_key=%s AND claimed_by=%s AND state=%s",
            (now, record.job_id, record.effect_key, record.claimed_by, EffectState.RUNNING),
        )
        if updated != 1:
            raise RuntimeError("effect claim expired before dispatch")
        record.dispatched_at = record.dispatched_at or now

    def finish(
        self,
        record: EffectRecord,
        state: EffectState,
        *,
        receipt: EffectReceipt | None = None,
        error: str | None = None,
        delay: float = 0,
        definitely_unsent: bool = False,
    ) -> None:
        updated = self._db.exec(
            "UPDATE result_effects SET state=%s,receipt=%s,last_error=%s,"
            " next_attempt_at=%s,claimed_by=NULL,claim_expires_at=NULL,"
            " dispatched_at=CASE WHEN %s THEN NULL ELSE dispatched_at END"
            " WHERE job_id=%s AND effect_key=%s AND claimed_by=%s AND state=%s",
            (state, Jsonb(receipt.model_dump(mode="json", exclude_unset=True)) if receipt else None,
             error, self._db.now() + timedelta(seconds=delay), definitely_unsent,
             record.job_id, record.effect_key, record.claimed_by, EffectState.RUNNING),
        )
        if updated != 1:
            raise RuntimeError("effect completion lost its claim")

    def skip_remaining(self, job_id: int, reason: str) -> None:
        self._db.exec(
            "UPDATE result_effects SET state=%s,last_error=%s,claimed_by=NULL,"
            " claim_expires_at=NULL WHERE job_id=%s AND state NOT IN (%s,%s)",
            (EffectState.SKIPPED, reason, job_id, EffectState.SUCCEEDED, EffectState.FAILED),
        )

    def retire_for_merge(self, job_id: int) -> None:
        """Skip unsent work, retaining active senders and uncertain writes for read-only recovery."""
        now = self._db.now()
        self._db.exec(
            "UPDATE result_effects SET state=CASE WHEN dispatched_at IS NULL THEN %s ELSE %s END,"
            " last_error=%s,claimed_by=NULL,claim_expires_at=NULL,next_attempt_at=%s"
            " WHERE job_id=%s AND state NOT IN (%s,%s)"
            " AND (claimed_by IS NULL OR claim_expires_at<=%s)"
            " AND (dispatched_at IS NULL OR state=%s)",
            (EffectState.SKIPPED, EffectState.UNCERTAIN, "PR merged; no further writes",
             now, job_id, EffectState.SUCCEEDED, EffectState.SKIPPED, now, EffectState.FAILED),
        )

    def get_pending_plan(self, flow_id: int) -> ResultPlan | None:
        """Find a unique unapplied inbox plan; the caller holds the workflow lock."""
        jobs = self._db.all(
            "SELECT id FROM jobs WHERE flow_id=%s AND result_received_at IS NOT NULL"
            " AND budget IS NULL AND result_applied_at IS NULL FOR UPDATE",
            (flow_id,),
        )
        return self.get_plan(jobs[0]["id"]) if len(jobs) == 1 else None

    def retry_failed_effects(self, job_id: int) -> bool:
        """Rearm definite rejections after control validates the plan under its workflow lock."""
        with self._db.connection() as connection:
            effects = self.list_effects(job_id)
            failed = [effect for effect in effects if effect.state is EffectState.FAILED]
            if (not failed or any(effect.dispatched_at is not None for effect in failed)
                    or any(effect.state in {EffectState.RUNNING, EffectState.UNCERTAIN}
                           for effect in effects)):
                return False
            connection.execute(
                "UPDATE result_effects SET state=%s,next_attempt_at=%s,last_error=NULL"
                " WHERE job_id=%s AND state=%s",
                (EffectState.RETRY, self._db.now(), job_id, EffectState.FAILED),
            )
            connection.execute("UPDATE jobs SET last_error=NULL WHERE id=%s", (job_id,))
            return True

    def recover_claims(self) -> None:
        """Called once after the old single-serve process has stopped, before accepting work."""
        self._db.exec(
            "UPDATE result_effects SET state=CASE WHEN dispatched_at IS NULL THEN %s ELSE %s END,"
            " claimed_by=NULL,claim_expires_at=NULL WHERE state=%s",
            (EffectState.PENDING, EffectState.UNCERTAIN, EffectState.RUNNING),
        )


class ToolCallStore(Repository):
    """Track Flow tool requests and their replayable receipts across worker retries."""

    def reserve(
        self,
        *,
        call_id: str,
        flow_id: int,
        attempt_id: int,
        job_id: int,
        name: str,
        arguments: Mapping[str, object],
    ) -> tuple[FlowToolCall, bool]:
        """Create an idempotency record or return an exactly matching prior call."""
        now, args = self._db.now(), dict(arguments)
        row = self._db.one(
            "INSERT INTO flow_tool_calls(call_id, flow_id, attempt_id, job_id, name,"
            " arguments, created_at, updated_at) VALUES (%s,%s,%s,%s,%s,%s,%s,%s)"
            " ON CONFLICT(call_id) DO NOTHING RETURNING *",
            (call_id, flow_id, attempt_id, job_id, name, Jsonb(args), now, now),
            model=FlowToolCall,
        )
        created = row is not None
        call = row or required(self.get(call_id))
        if (call.flow_id, call.attempt_id, call.job_id, call.name, call.arguments) != (
            flow_id, attempt_id, job_id, name, args,
        ):
            raise ValueError(f"tool call {call_id} conflicts with its persisted request")
        return call, created

    def complete(self, call_id: str, response: DeliveryReceipt) -> None:
        updated = self._db.exec(
            "UPDATE flow_tool_calls SET response=%s, updated_at=%s WHERE call_id=%s",
            (Jsonb(response.model_dump(mode="json")), self._db.now(), call_id),
        )
        if updated != 1:
            raise ValueError(f"tool call {call_id} does not exist")

    def for_delivery(self, job_id: int, receipt: DeliveryReceipt | None) -> FlowToolCall | None:
        """Repeated calls can confirm the same delivery; return the first matching success."""
        if receipt is None:
            return None
        return self._db.one(
            "SELECT * FROM flow_tool_calls WHERE job_id=%s AND name='flow.open_pr' AND response=%s"
            " ORDER BY created_at,call_id LIMIT 1",
            (job_id, Jsonb(receipt.model_dump(mode="json"))), model=FlowToolCall,
        )

    def get(self, call_id: str) -> FlowToolCall | None:
        return self._db.one("SELECT * FROM flow_tool_calls WHERE call_id=%s", (call_id,), model=FlowToolCall)
