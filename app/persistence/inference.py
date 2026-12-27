"""Durable inference calls: enqueue, cancellation, result settlement, and loss recovery."""

from __future__ import annotations

import asyncio
import hashlib
from collections.abc import Mapping
from datetime import datetime, timedelta
from typing import Literal
from uuid import uuid4

import psycopg
from psycopg.types.json import Jsonb

from app.contracts.protocol.inference import StoredInferenceResult
from app.domain.inference_models import (
    InferenceError,
    InferenceFailure,
    InferenceJob,
    InferenceTask,
)
from app.domain.inference_policy import decide_inference_cancellation, decide_inference_settlement
from app.domain.models import Flow, Job, JobKind, JobState
from app.persistence.activity import InferenceNoticeStore
from app.persistence.database import Repository, required
from app.persistence.flows import FlowStore
from app.persistence.jobs import (
    ACTIVE_ASSIGNMENT_SQL,
    CURRENT_WORKSPACE_SQL,
    WRITABLE_JOB_SQL,
    JobStore,
)
from app.persistence.reviews import ReviewStore


class InferenceStore(Repository):
    """One logical inference call from enqueue to settlement.

    Calls are jobs of kind ``inference``. Claiming one is the assignment store's job;
    everything after the claim, and every way a call ends, is decided here with
    ``app.domain.inference_policy``.
    """

    def enqueue_inference(
        self, task: InferenceTask, *, flow_id: int | None = None,
        batch_id: int | None = None, initial_id: int | None = None, validation: Literal["text", "review"] = "text",
    ) -> Job:
        """Freeze a logical call once; a batch's consumed recoverable failure allows another call.

        Polling/restarts never replenish the existing job's attempts or deadline. The
        batch link is independent of its revision job, and is serialized with workflow
        currentness and the batch row before any new call is created. Review jobs are
        reusable only for their frozen context. A generic request ID may only replay the
        same frozen input, validation contract and attribution.
        """
        if batch_id is not None and flow_id is None:
            raise ValueError("review inference requires its source Flow")
        now = self._db.now()
        with self._db.transaction() as tx:
            flow = tx.lock_workflow(flow_id) if flow_id is not None else None
            if flow_id is not None and flow is None:
                raise ValueError("inference source Flow does not exist")
            if flow is not None and flow.history_only:
                raise ValueError("history-only Flow cannot enqueue inference")
            attempt_id = flow.required_attempt_id if flow else None
            if initial_id is not None:
                if flow is None or batch_id is not None:
                    raise ValueError("placement requires a source Flow without a review batch")
                # Serialize competing scans with cancellation and assignment. Once linked,
                # recover the original call even if the prompt has since changed.
                initial = tx.lock_job(initial_id)
                if (initial is None or initial.flow_id != flow_id or initial.attempt_id != attempt_id
                        or initial.kind is not JobKind.INITIAL or initial.state is not JobState.QUEUED
                        or initial.placement_content is None
                        or not flow.accepts(JobKind.INFERENCE)):
                    raise InferenceError(InferenceFailure(code="cancelled"))
                linked = tx.one(
                    "SELECT * FROM jobs WHERE source_job_id=%s AND source_key='placement'",
                    (initial_id,), model=Job,
                )
                if linked is not None:
                    return linked
            previous = None
            batch = None
            if batch_id is not None:
                tx.exec("SELECT id FROM review_batches WHERE id=%s FOR UPDATE", (batch_id,))
                batch = ReviewStore(tx).get_batch(batch_id)
                if batch.flow_id != flow_id:
                    raise ValueError("batch belongs to another Flow")
                if batch.inference_job_id is not None:
                    previous = JobStore(tx).get_job(batch.inference_job_id)
                    assert previous is not None and previous.inference is not None
                    summary = previous.inference.summary
                    repeatable = summary is not None and (
                        InferenceFailure(code=summary.last_failure_code).recoverable
                        or summary.last_failure_code == "unavailable"
                        or (summary.attempts == 0 and summary.stop_reason == "deadline")
                    )
                    same_context = previous.inference.context_digest == (
                        batch.context.digest if batch.context else None
                    )
                    if same_context and (previous.state is not JobState.FAILED or not previous.inference.consumed
                            or not repeatable or (previous.inference.cancel_failure is not None
                                                  and previous.inference.cancel_failure.code == "cancelled")
                            or not ReviewStore(tx).current(batch)):
                        return previous
                if not ReviewStore(tx).current(batch) or batch.decision is not None:
                    raise ValueError("review batch is no longer awaiting inference")
            # Generic idempotency survives consumption too; callers choose a new logical ID.
            if batch is None:
                tx.exec("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (f"inference:{task.request_id}",))
                existing = tx.one(
                    "SELECT * FROM jobs WHERE kind='inference' AND inference->'task'->>'request_id'=%s",
                    (task.request_id,), model=Job,
                )
                if existing is not None:
                    if (existing.flow_id != flow_id or existing.attempt_id != attempt_id
                            or existing.inference is None or existing.inference.batch_id is not None):
                        raise ValueError("logical inference request belongs to another caller")
                    if existing.inference.task != task or existing.inference.validation != validation:
                        raise ValueError("logical inference request does not match its frozen call")
                    if initial_id is not None or existing.source_job_id is not None:
                        raise ValueError("logical inference request belongs to another source")
                    return existing
            frozen = InferenceTask.model_validate_json(task.model_dump_json())
            if previous is not None:
                frozen = frozen.model_copy(update={"request_id": uuid4().hex})
            inference = InferenceJob(
                task=frozen, deadline_at=now + timedelta(seconds=frozen.timeout_seconds),
                validation=validation, batch_id=batch_id,
                source_attempt_id=attempt_id,
                context_digest=batch.context.digest if batch and batch.context else None,
            )
            job = required(tx.one(
                "INSERT INTO jobs(flow_id,attempt_id,kind,state,inference,created_at,updated_at,source_job_id,source_key)"
                " VALUES (%s,%s,'inference','queued',%s,%s,%s,%s,%s) RETURNING *",
                (flow_id, attempt_id, Jsonb(inference.model_dump(mode="json")), now, now,
                 initial_id, "placement" if initial_id is not None else None),
                model=Job,
            ))
            if batch is not None:
                tx.exec("UPDATE review_batches SET inference_job_id=%s WHERE id=%s", (job.id, batch.id))
            return job

    async def wait_for_inference(self, job: Job) -> Job:
        """Subscribe before reading state so a fast completion cannot be missed."""
        jobs = JobStore(self._db)
        try:
            with self._db.listener.inference_finished(job.id) as changed:
                while True:
                    changed.clear()
                    current = required(await asyncio.to_thread(jobs.get_job, job.id))
                    if current.state in (JobState.DONE, JobState.FAILED):
                        return current
                    await changed.wait()
        except psycopg.Error as exc:
            raise InferenceError(InferenceFailure(code="connection_closed")) from exc

    def consume_inference(self, job_id: int) -> None:
        """Record that a caller observed a failed call, without creating another job."""
        self._db.exec(
            "UPDATE jobs SET inference=jsonb_set(inference,'{consumed}','true'::jsonb)"
            " WHERE id=%s AND kind='inference' AND state='failed'", (job_id,),
        )

    def _lock_inference(self, job_id: int) -> tuple[Job, Flow | None] | None:
        """Use the same worker -> Flow -> job order, with no fabricated generic Flow."""
        job = JobStore(self._db).get_job(job_id)
        if job is None or job.kind is not JobKind.INFERENCE:
            return None
        flow: Flow | None = None
        if job.flow_id is not None:
            flow = self._db.lock_workflow(job.flow_id)
        elif job.assigned_worker_id is not None:
            self._db.lock_worker(job.assigned_worker_id)
        current = self._db.lock_job(job_id)
        # A queued generic call can be claimed between the initial read and worker
        # lock. Never acquire its new worker after the job lock; let the caller retry.
        if current is None or (current.assigned_worker_id, current.assignment_token) != (
            job.assigned_worker_id, job.assignment_token,
        ):
            return None
        return current, flow

    def _cancellation(self, job: Job, now: datetime, *, flow: Flow | None = None) -> InferenceFailure | None:
        """Read the source facts of a locked call and decide whether it must stop."""
        call = required(job.inference)
        if flow is None and job.flow_id is not None:
            flow = FlowStore(self._db).get_flow(job.flow_id)
        batch, batch_current = None, False
        if call.batch_id is not None:
            reviews = ReviewStore(self._db)
            batch = reviews.get_batch(call.batch_id)
            batch_current = reviews.current(batch)
        return decide_inference_cancellation(
            job, flow=flow, batch=batch, batch_current=batch_current, now=now)

    def cancel_locked_inference(self, job: Job, *, flow: Flow | None = None) -> JobState | None:
        """Apply cancellation to a job already locked in worker -> Flow -> job order."""
        if job.state not in {JobState.QUEUED, JobState.RUNNING}:
            return None
        failure = self._cancellation(job, self._db.now(), flow=flow)
        if failure is None:
            return None
        assert job.inference is not None
        job.inference = job.inference.model_copy(update={"cancel_failure": failure})
        if job.state is JobState.QUEUED:
            return self.settle_inference(job, failure, flow=flow)
        self._db.exec(
            "UPDATE jobs SET inference=%s WHERE id=%s",
            (Jsonb(job.inference.model_dump(mode="json")), job.id),
        )
        return job.state

    def authorize_dispatch(self, claimed: Job, epoch: str) -> InferenceTask | None:
        """Recheck a queued assignment before sending. No worker cleanup is needed yet."""
        with self._db.transaction() as tx:
            inference = InferenceStore(tx)
            locked = inference._lock_inference(claimed.id)
            if locked is None:
                return None
            job, flow = locked
            if (job.result_received_at is not None or job.dispatch_authorized_at is not None
                    or job.inference is None or job.inference.assignment_epoch != epoch):
                return None
            if not tx.exists(
                "SELECT 1 FROM jobs WHERE " + ACTIVE_ASSIGNMENT_SQL,
                (job.id, claimed.assigned_worker_id, claimed.assignment_token, epoch),
            ):
                return None
            now = tx.now()
            failure = inference._cancellation(job, now, flow=flow)
            if failure is not None:
                inference.settle_inference(job, failure, flow=flow)
                return None
            # Queue time consumes the original budget. Persist the exact task
            # sent to the worker so receipt validation uses the same digest.
            call = job.inference
            task = required(call.current_task).model_copy(update={
                "timeout_seconds": (call.deadline_at - now).total_seconds(),
            })
            authorized = call.model_copy(update={"current_task": task})
            tx.exec(
                "UPDATE jobs SET dispatch_authorized_at=%s,attempt=attempt+1,updated_at=%s,inference=%s WHERE id=%s",
                (now, now, Jsonb(authorized.model_dump(mode="json")), job.id),
            )
            return task

    def inference_needs_cancel(self, job_id: int) -> bool:
        """Retire expired queued work, or persist a running cancellation until cleanup.

        True means this call must not dispatch/continue. A running slot is deliberately
        retained until its matching cleanup result or connection-loss recovery arrives.
        """
        with self._db.transaction() as tx:
            inference = InferenceStore(tx)
            locked = inference._lock_inference(job_id)
            if locked is None:
                return False
            job, flow = locked
            return inference.cancel_locked_inference(job, flow=flow) is not None

    def cancel_flow_inference(self, flow_id: int, *, flow: Flow | None = None) -> None:
        """Mark the Flow's active calls cancelled under the workflow lock.

        Queued calls end at once; a running call keeps its slot until cleanup arrives.
        """
        failure = InferenceFailure(code="cancelled")
        with self._db.transaction() as tx:
            locked_flow = flow if flow is not None else tx.lock_workflow(flow_id)
            inference = InferenceStore(tx)
            cancelled = tx.all(
                "WITH target AS (SELECT id FROM jobs WHERE flow_id=%s AND kind='inference'"
                " AND state IN ('queued','running') ORDER BY id FOR UPDATE)"
                " UPDATE jobs SET inference=jsonb_set(inference,'{cancel_failure}',%s)"
                " FROM target WHERE jobs.id=target.id RETURNING jobs.*",
                (flow_id, Jsonb(failure.model_dump(mode="json"))),
                model=Job,
            )
            for job in cancelled:
                if job.state is JobState.QUEUED:
                    inference.settle_inference(job, failure, flow=locked_flow)

    def complete_inference_result(self, job_id: int, *, failure: InferenceFailure | None = None) -> bool:
        """Apply caller validation to a durable result after worker cleanup, never before it.

        The original StoredInferenceResult JSON is retained for restart/replay. Validation
        failures override worker success; cancellation overrides either outcome. Retry
        budgeting, backoff, summary and batch notice publication share this transaction.
        """
        with self._db.transaction() as tx:
            inference = InferenceStore(tx)
            locked = inference._lock_inference(job_id)
            if locked is None:
                return False
            job, flow = locked
            if (job.state is not JobState.RUNNING or job.result_payload is None
                    or job.result_received_at is None or job.result_applied_at is not None):
                return False
            if not tx.exists("SELECT 1 FROM jobs WHERE id=%s AND " + CURRENT_WORKSPACE_SQL, (job.id,)):
                return False
            result = StoredInferenceResult.model_validate(job.result_payload)
            assert job.inference is not None
            current_task = job.inference.current_task
            if (result.job_id != job.id or result.assignment_token != job.assignment_token
                    or current_task is None or result.reply_to != current_task.request_id
                    # Same immutable-result hash as record_assignment_result, independent of JSONB key order.
                    or hashlib.sha256(result.model_dump_json().encode()).hexdigest() != job.result_digest
                    or (result.output is not None and result.output.adapter_version != job.inference.backend)):
                failure = InferenceFailure(code="invalid_response")
            inference.settle_inference(job, failure or result.failure, flow=flow)
            return True

    def settle_inference(
        self, job: Job, failure: InferenceFailure | None, *, flow: Flow | None = None,
    ) -> JobState:
        """Transition a cleaned-up (or disconnected) call the caller already locked, without coding effects."""
        if job.state is JobState.RUNNING and not self._db.exists(
            "SELECT 1 FROM jobs WHERE id=%s AND " + CURRENT_WORKSPACE_SQL, (job.id,),
        ):
            raise ValueError("inference settlement lost its workspace generation")
        now = self._db.now()
        settled = decide_inference_settlement(
            job, failure, cancellation=self._cancellation(job, now, flow=flow), now=now)
        state, call, failure = settled.state, settled.call, settled.failure
        with self._db.connection() as connection:
            connection.execute(
                "UPDATE jobs SET state=%s,inference=%s,last_error=%s,updated_at=%s,"
                " lease_expires_at=NULL,recovery_deadline=NULL,"
                " verify_failures=0,verify_next_at=NULL,verify_last_error=NULL,"
                " result_applied_at=CASE WHEN result_received_at IS NOT NULL THEN %s ELSE NULL END WHERE id=%s",
                (state, Jsonb(call.model_dump(mode="json")), failure.code if failure else None, now, now, job.id),
            )
            connection.execute(
                "UPDATE workers SET current_inference_job_id=NULL WHERE worker_id=%s"
                " AND repository IS NULL AND workspace=%s AND generation=%s AND current_inference_job_id=%s",
                (job.assigned_worker_id, job.workspace, job.generation, job.id),
            )
            if state in (JobState.DONE, JobState.FAILED):
                connection.execute("SELECT pg_notify('inference_' || md5(current_schema()), %s)", (str(job.id),))
        if call.summary is not None and call.batch_id is not None and job.flow_id is not None:
            InferenceNoticeStore(self._db).append(job.flow_id, call.batch_id, call.summary)
        if job.flow_id is not None:
            current_flow = flow or FlowStore(self._db).get_flow(job.flow_id)
            if current_flow is not None and job.attempt_id == current_flow.current_attempt_id:
                FlowStore(self._db).try_archive(job.flow_id)
        return state

    def recover_inference(self, worker_id: str | None = None) -> None:
        """Classify unknown authorized attempts; a durable inbox always wins over recovery.

        Callers already hold the ordered worker locks (startup, disconnect or replacement).
        No execution is resumed: each later claim gets a new request and retains its budget.
        """
        rows = self._db.all(
            "SELECT id FROM jobs WHERE kind='inference' AND state='running' AND result_received_at IS NULL"
            f" AND {WRITABLE_JOB_SQL}"
            " AND (%s::text IS NULL OR assigned_worker_id=%s) ORDER BY id", (worker_id, worker_id),
        )
        for row in rows:
            job, flow = required(self._lock_inference(row["id"]))
            self.settle_inference(job, InferenceFailure(code="connection_closed"), flow=flow)

    def sweep_inference(self, flows: Mapping[int, Flow]) -> tuple[int, int]:
        """Settle attempts whose session is gone and retire calls that must stop.

        Returns (requeued, failed). The caller holds every worker lock and the related
        Flow locks; a durable unapplied answer is left to result application.
        """
        requeued = failed = 0
        pending = self._db.all(
            f"SELECT id,flow_id FROM jobs WHERE kind='inference' AND state IN ('queued','running') AND {WRITABLE_JOB_SQL} ORDER BY id",
        )
        for item in pending:
            flow_id = item["flow_id"]
            flow = flows.get(flow_id) if flow_id is not None else None
            if flow_id is not None and flow is None:
                flow = self._db.lock_workflow(flow_id)
            job = self._db.lock_job(item["id"])
            if job is None or job.state not in {JobState.QUEUED, JobState.RUNNING}:
                continue
            assert job.inference is not None
            if job.result_received_at is not None and job.result_applied_at is None:
                continue
            if job.state is JobState.RUNNING and not self._db.exists(
                "SELECT 1 FROM workers WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s"
                " AND status IN ('online','busy')",
                (job.assigned_worker_id, job.inference.assignment_epoch),
            ):
                settled_state: JobState | None = self.settle_inference(
                    job, InferenceFailure(code="connection_closed"), flow=flow,
                )
            else:
                settled_state = self.cancel_locked_inference(job, flow=flow)
            failed += settled_state is JobState.FAILED
            requeued += settled_state is JobState.QUEUED and job.state is JobState.RUNNING
        return requeued, failed
