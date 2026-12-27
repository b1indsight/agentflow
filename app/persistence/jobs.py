"""Durable jobs, lifecycle checks, and accepted-result application."""

from __future__ import annotations

import asyncio
import hashlib
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Literal
from uuid import uuid4

import psycopg
from psycopg.rows import kwargs_row
from psycopg.types.json import Jsonb

from app.contracts.protocol.ask import StoredInferenceResult
from app.contracts.protocol.execution import AskTask, CodingTask, Failed, terminal_digest
from app.contracts.receipts import MergeArchiveNotice, ResultInbox, merge_notice_digest
from app.contracts.turn import NotificationMember
from app.domain.flow_policy import FlowEvent
from app.domain.inference_models import (
    InferenceError,
    InferenceFailure,
    InferenceJob,
    InferenceTask,
)
from app.domain.inference_policy import decide_inference_cancellation, decide_inference_settlement
from app.domain.models import (
    WORKSPACE_KINDS,
    Flow,
    FlowDelivery,
    FlowExecution,
    Job,
    JobKind,
    JobState,
)
from app.domain.recovery_policy import (
    RECOVERY_BLOCKED,
    JobRecoveryFacts,
    RecoveryAction,
    decide_job_recovery,
)
from app.persistence.activity import InferenceNoticeStore
from app.persistence.database import Repository, enum_values_sql, required, stored_job_kind
from app.persistence.flows import AWAITING_START_SQL, FlowStore
from app.persistence.results import RESOURCE_JOB_SQL
from app.persistence.review_batches import BatchReader

# Used by dispatch and recovery to match Job.uses_workspace.
WORKSPACE_KINDS_SQL = enum_values_sql(WORKSPACE_KINDS)

# Assigned archive jobs are historical. Only local merge notices may still apply effects.
WRITABLE_JOB_SQL = (
    "NOT EXISTS (SELECT 1 FROM flows WHERE id=jobs.flow_id AND history_only)"
    " AND (jobs.kind<>'archive' OR jobs.assigned_worker_id IS NULL)"
)
CURRENT_WORKSPACE_SQL = (
    f" {WRITABLE_JOB_SQL} AND EXISTS (SELECT 1 FROM workers slot WHERE slot.worker_id=jobs.assigned_worker_id"
    " AND slot.workspace=jobs.workspace AND slot.generation=jobs.generation"
    " AND ((jobs.inference IS NOT NULL AND slot.current_inference_job_id=jobs.id)"
    f" OR (jobs.inference IS NULL AND jobs.kind IN {WORKSPACE_KINDS_SQL} AND slot.current_job_id=jobs.id)))"
)


ACTIVE_ASSIGNMENT_SQL = (
    "jobs.id=%s AND jobs.state='running' AND jobs.assigned_worker_id=%s AND jobs.assignment_token=%s"
    " AND EXISTS (SELECT 1 FROM workers WHERE repository IS NULL"
    " AND worker_id=jobs.assigned_worker_id AND connection_epoch=%s) AND " + CURRENT_WORKSPACE_SQL
)

CLEAR_WORKER_SLOT_SQL = (
    "UPDATE workers w SET current_job_id=NULL FROM jobs j WHERE j.id=%s"
    " AND w.worker_id=j.assigned_worker_id AND w.workspace=j.workspace"
    " AND w.generation=j.generation AND w.current_job_id=j.id"
)
CLEAR_BOUND_WORKER_SLOT_SQL = (
    "UPDATE workers SET current_job_id=NULL WHERE worker_id=%s AND workspace=%s"
    " AND generation=%s AND current_job_id=%s"
)
_AWAITING_TURN_SQL = "state='queued' AND payload ? 'awaiting_turn'"
_UNAPPLIED_RESULT_SQL = (
    f"state=%s AND {WRITABLE_JOB_SQL} AND result_received_at IS NOT NULL AND result_applied_at IS NULL"
)


def _job_for_read(**row: Any) -> Job:
    """Present archived pre-unification jobs without enabling their old dispatch kind."""
    row["kind"] = stored_job_kind(row["kind"])
    return Job(**row)


_JOB_ROW = kwargs_row(_job_for_read)


@dataclass(frozen=True)
class WorkspaceAsk:
    """Prepared input and its source in the caller's locked workflow."""

    flow: Flow
    task: AskTask
    metadata: dict[str, object]
    source_job_id: int | None
    source_key: str | None


class JobStore(Repository):
    """Durable jobs, lifecycle checks, and accepted-result application."""

    def reported_ci_failures(self, attempt_id: int, head: str) -> set[str]:
        """Ignore preparations retired before a worker received their failures."""
        return {row["id"] for row in self._db.all(
            "SELECT jsonb_array_elements_text(payload->'ci_failure_ids') AS id FROM jobs"
            " WHERE attempt_id=%s AND payload->>'ci_head_sha'=%s"
            " AND (started_at IS NOT NULL OR result_received_at IS NOT NULL)",
            (attempt_id, head),
        )}

    def observed_session(self, attempt_id: int, execution: FlowExecution) -> str | None:
        """Only the current coding assignment can expose a provisional read target."""
        return self._db.scalar(
            "SELECT observed_session_id FROM jobs WHERE flow_id=%s AND attempt_id=%s AND kind='coding'"
            " AND state='running' AND assigned_worker_id=%s AND workspace=%s AND generation=%s"
            " AND started_at IS NOT NULL AND assignment_token IS NOT NULL AND result_applied_at IS NULL"
            " AND (result_received_at IS NULL OR result_payload#>>'{terminal,result,session_id}'=observed_session_id)"
            " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.job_id=jobs.id"
            " AND s.assignment_token=jobs.assignment_token) ORDER BY id DESC LIMIT 1",
            (execution.flow_id, attempt_id, execution.worker_id, execution.workspace, execution.generation),
        )

    def lifecycle_job(self, flow_id: int) -> Job | None:
        """Latest coding execution, excluding jobs cancelled before they could run."""
        return self._db.one(
            "SELECT * FROM jobs WHERE flow_id=%s AND kind='coding'"
            " AND attempt_id=(SELECT current_attempt_id FROM flows WHERE id=jobs.flow_id)"
            " AND (state='running' OR started_at IS NOT NULL OR result_received_at IS NOT NULL)"
            " AND NOT (started_at IS NULL AND COALESCE("
            " (jsonb_typeof(result_payload->'version')='number'"
            " AND result_payload->>'version'='1' AND result_payload->>'source'='control')"
            " OR (NOT (result_payload ? 'version')"
            " AND jsonb_typeof(result_payload->'protocol_version')='number'"
            " AND result_payload->>'protocol_version' IN ('14','15')"
            " AND result_payload->>'connection_epoch'='control'),false))"
            " ORDER BY updated_at DESC,id DESC LIMIT 1",
            (flow_id,), model=Job,
        )

    def reopen_blocked(self, flow_id: int) -> bool:
        """A timeout cannot prove that an executor exited or a dispatched effect settled."""
        return self._db.exists(
            "SELECT 1 FROM jobs WHERE flow_id=%s AND inference IS NULL"
            " AND attempt_id=(SELECT current_attempt_id FROM flows WHERE id=jobs.flow_id) AND (state='running'"
            " OR (result_received_at IS NOT NULL AND result_applied_at IS NULL)"
            " OR (started_at IS NOT NULL AND result_received_at IS NULL"
            " AND NOT EXISTS (SELECT 1 FROM execution_stops s WHERE s.job_id=jobs.id"
            " AND s.assignment_token=jobs.assignment_token AND s.state='confirmed'))) LIMIT 1",
            (flow_id,),
        )

    def has_queued_input(self, attempt_id: int) -> bool:
        return self._db.exists(
            f"SELECT FROM jobs WHERE attempt_id=%s AND {_AWAITING_TURN_SQL}", (attempt_id,),
        )

    def has_active_job(self, flow_id: int) -> bool:
        return self._db.exists(
            "SELECT 1 FROM jobs j JOIN flows f ON f.current_attempt_id=j.attempt_id"
            " WHERE f.id=%s AND j.state IN ('queued','running')"
            " AND NOT COALESCE(j.payload ? 'awaiting_turn',FALSE) LIMIT 1",
            (flow_id,),
        )

    def has_pending_result(self, flow_id: int) -> bool:
        return self._db.exists(
            "SELECT 1 FROM jobs j WHERE flow_id=%s AND inference IS NULL AND result_received_at IS NOT NULL"
            " AND attempt_id=(SELECT current_attempt_id FROM flows WHERE id=j.flow_id)"
            f" AND result_applied_at IS NULL AND {RESOURCE_JOB_SQL} LIMIT 1",
            (flow_id,),
        )

    def enqueue_job(
        self,
        flow: Flow | None,
        kind: JobKind,
        payload: dict | None = None,
        *,
        source_job_id: int | None = None,
        source_key: str | None = None,
        inference: InferenceJob | None = None,
    ) -> Job:
        """Queue with fresh Flow facts in the caller's workflow transaction.

        The caller locks the workflow before any job writes, or supplies a Flow
        created in the same transaction. This method never reacquires those locks.
        """
        if kind is JobKind.SESSION_ARCHIVE:
            raise ValueError("use SessionArchiveStore.enqueue for session archive jobs")
        if inference is not None:
            if kind is not JobKind.ASK or payload is not None:
                raise ValueError("inference requires an Ask job without workspace inputs")
        elif flow is None:
            raise ValueError("workspace jobs require a Flow")
        if (source_job_id is None) != (source_key is None):
            raise ValueError("derived jobs require both source job and purpose")
        if self._db._bound_connection is None:
            raise ValueError("enqueue requires the current Flow in its workflow transaction")
        now = self._db.now()
        flow_id = flow.id if flow else None
        attempt_id = flow.required_attempt_id if flow else None
        row = self._db.one(
            "INSERT INTO jobs(flow_id,attempt_id,kind,state,attempt,payload,inference,created_at,"
            " updated_at,source_job_id,source_key) SELECT %s,%s,%s,%s,0,%s,%s,%s,%s,%s,%s"
            " WHERE (%s::bigint IS NULL OR EXISTS (SELECT FROM flows WHERE NOT history_only AND id=%s"
            " AND current_attempt_id=%s)) AND (%s::bigint IS NULL OR EXISTS"
            " (SELECT FROM jobs src WHERE src.id=%s AND src.attempt_id=%s))"
            " ON CONFLICT(source_job_id,source_key) WHERE source_job_id IS NOT NULL"
            " DO UPDATE SET source_key=excluded.source_key"
            " WHERE jobs.attempt_id=excluded.attempt_id AND jobs.kind=excluded.kind"
            " AND jobs.payload IS NOT DISTINCT FROM excluded.payload"
            " AND jobs.inference IS NOT DISTINCT FROM excluded.inference RETURNING *",
            (flow_id, attempt_id, kind, JobState.QUEUED, Jsonb(payload) if payload else None,
             Jsonb(inference.model_dump(mode="json")) if inference else None, now, now,
             source_job_id, source_key, flow_id, flow_id, attempt_id, source_job_id, source_job_id, attempt_id),
            model=Job,
        )
        if row is None:
            raise ValueError("job does not belong to the current Attempt or conflicts with its source")
        if flow is not None and inference is None and kind is not JobKind.ARCHIVE and "awaiting_turn" not in (payload or {}):
            FlowStore(self._db).transition(flow, FlowEvent.JOB_ENQUEUED, now=now)
        return row

    def record_merge_notice(self, flow: Flow, delivery: FlowDelivery) -> Job:
        """Persist local notification intent in the merge transaction, never the dispatch queue."""
        if (delivery.attempt_id != flow.required_attempt_id or delivery.flow_id != flow.id or delivery.pr_number is None
                or delivery.merged_at is None or delivery.merge_commit_sha is None):
            raise ValueError("merge notice requires the current delivery's complete merge facts")
        job = self.enqueue_job(flow, JobKind.ARCHIVE)
        notice = MergeArchiveNotice(
            job_id=job.id, flow_id=flow.id, attempt_id=flow.required_attempt_id, repo=flow.repo,
            pr_number=delivery.pr_number, merged_at=delivery.merged_at,
            merge_commit_sha=delivery.merge_commit_sha,
        )
        inbox = ResultInbox(version=3, source="control", terminal=notice)
        self._db.exec(
            "UPDATE jobs SET state='running',result_payload=%s,result_digest=%s,result_received_at=%s WHERE id=%s",
            (Jsonb(inbox.model_dump(mode="json")), merge_notice_digest(notice), self._db.now(), job.id),
        )
        return required(self.get_job(job.id))

    def get_job(self, job_id: int) -> Job | None:
        return self._db.one("SELECT * FROM jobs WHERE id=%s", (job_id,), row_factory=_JOB_ROW)

    def retire_preparation(self, job: Job) -> None:
        """Retire undispatched work under the caller's workflow/job locks, without an inbox."""
        now = self._db.now()
        with self._db.connection() as connection:
            retired = connection.execute(
                "UPDATE jobs SET state='done',result_applied_at=%s,updated_at=%s"
                " WHERE id=%s AND inference IS NULL AND state='running'"
                " AND started_at IS NULL AND dispatch_authorized_at IS NULL"
                " AND result_received_at IS NULL AND result_payload IS NULL",
                (now, now, job.id),
            )
            if retired.rowcount != 1:
                raise ValueError("cannot retire an executing preparation")
            connection.execute(CLEAR_WORKER_SLOT_SQL, (job.id,))

    def list_jobs(self, flow_id: int) -> list[Job]:
        return self._db.all("SELECT * FROM jobs WHERE flow_id=%s ORDER BY id", (flow_id,), row_factory=_JOB_ROW)

    def coding_issue_content(self, attempt_id: int) -> str | None:
        """Reuse the first coding job's unmodified Issue input when the owner continues."""
        return self._db.scalar(
            "SELECT payload->>'issue_content' FROM jobs WHERE attempt_id=%s AND source_key='coding'"
            " ORDER BY id DESC LIMIT 1", (attempt_id,),
        )

    def enqueue_notification(self, flow: Flow, member: NotificationMember) -> None:
        """Under the target workflow lock, only the unactivated queue tail can grow."""
        tail = self._db.one(
            f"SELECT * FROM jobs WHERE attempt_id=%s AND {_AWAITING_TURN_SQL}"
            " ORDER BY id DESC LIMIT 1 FOR UPDATE", (flow.required_attempt_id,), model=Job,
        )
        instruction = member.instruction()
        data = member.model_dump(mode="json")
        if tail and tail.payload and (members := tail.payload.get("notification_members")):
            combined = tail.payload["instruction"] + "\n\n" + instruction
            compatible = all(
                item["turn"]["source"] != member.turn.source
                or item["turn"]["source_attempt_id"] == member.turn.source_attempt_id for item in members
            )
            if compatible and len(members) < 32 and len(combined) <= 16_000:
                payload = dict(tail.payload, instruction=combined, notification_members=[*members, data])
                self._db.exec("UPDATE jobs SET payload=%s,updated_at=%s WHERE id=%s",
                              (Jsonb(payload), self._db.now(), tail.id))
                return
        self.enqueue_job(flow, JobKind.CODING, {
            "notification": True, "notification_members": [data], "instruction": instruction,
            "awaiting_turn": True, "agent_task_request_id": member.turn.request_id,
            "activate_after": self._db.scalar("SELECT extract(epoch FROM clock_timestamp())::float8 + 1"),
        })

    def pending_turn_flows(self) -> list[int]:
        return [row["flow_id"] for row in self._db.all(
            "SELECT DISTINCT j.flow_id FROM jobs j JOIN flows f ON f.current_attempt_id=j.attempt_id"
            " WHERE j.state='queued' AND j.payload ? 'awaiting_turn' AND f.state IN ('review','blocked')"
            " AND f.archive_reason IS NULL ORDER BY j.flow_id"
        )]

    def next_pending_turn(self, attempt_id: int, *, owner_only: bool = False) -> Job | None:
        job = self._db.one(
            f"SELECT * FROM jobs WHERE attempt_id=%s AND {_AWAITING_TURN_SQL}"
            " AND (NOT %s OR starts_with(payload->'turn'->>'source','user:'))"
            " ORDER BY id LIMIT 1 FOR UPDATE", (attempt_id, owner_only), model=Job,
        )

        if (job and job.payload and (deadline := job.payload.get("activate_after"))
                and len(job.payload["notification_members"]) < 32 and len(job.payload["instruction"]) < 16_000
                and self._db.scalar("SELECT extract(epoch FROM clock_timestamp()) < %s", (deadline,))):
            return None
        return job

    def retire_input(self, job: Job) -> None:
        self._db.exec(
            "UPDATE jobs SET state='done',result_applied_at=now(),updated_at=now()"
            f" WHERE id=%s AND {_AWAITING_TURN_SQL}", (job.id,),
        )

    def activate_turn(self, flow: Flow, job: Job, payload: dict) -> None:
        """Bind the queued browser request once its predecessor has settled, under the Flow lock."""
        self._db.exec("UPDATE jobs SET payload=%s,updated_at=%s WHERE id=%s",
                      (Jsonb(payload), self._db.now(), job.id))
        FlowStore(self._db).transition(flow, FlowEvent.JOB_ENQUEUED)

    def awaiting_start(self, flow: Flow) -> bool:
        """Only the first INITIAL in a Flow's history releases its dependencies."""
        return bool(flow.depends_on) and self._db.exists(
            f"SELECT FROM flows f WHERE f.id=%s AND {AWAITING_START_SQL}", (flow.id,),
        )

    def latest_initial(self, attempt_id: int) -> Job | None:
        return self._db.one(
            "SELECT * FROM jobs WHERE attempt_id=%s AND kind='initial' ORDER BY id DESC LIMIT 1",
            (attempt_id,), model=Job,
        )

    @staticmethod
    def frozen_coding(job: Job) -> CodingTask:
        """Read the coding turn captured for this assignment."""
        return CodingTask.model_validate((job.payload or {}).get("coding"))

    def freeze_coding(self, job: Job, task: CodingTask | None = None, *, review_head_sha: str | None = None) -> CodingTask:
        """Persist the non-secret assignment before dispatch under the workflow lock."""
        if job.payload is not None and job.payload.get("coding") is not None:
            task = self.frozen_coding(job)
            if review_head_sha is None or job.payload.get("review_head_sha") == review_head_sha:
                return task
        if task is None:
            raise ValueError("coding task has not been frozen")
        payload = {**(job.payload or {}), "coding": task.model_dump(mode="json")}
        if review_head_sha is not None:
            payload["review_head_sha"] = review_head_sha
        self._db.exec("UPDATE jobs SET payload=%s WHERE id=%s", (Jsonb(payload), job.id))
        job.payload = payload
        return task

    def latest_failed_job(self, flow_id: int) -> Job | None:
        """Return the current failed job; a later job retires every earlier retry candidate."""
        return self._db.one(
            "SELECT * FROM (SELECT * FROM jobs WHERE flow_id=%s AND inference IS NULL"
            " AND NOT COALESCE(payload ? 'awaiting_turn',FALSE)"
            " AND attempt_id=(SELECT current_attempt_id FROM flows WHERE id=jobs.flow_id)"
            " ORDER BY updated_at DESC,id DESC LIMIT 1) latest WHERE state=%s",
            (flow_id, JobState.FAILED), model=Job,
        )

    def unapplied_result_ceiling(self) -> int:
        """Freeze a finite scan boundary so new results cannot postpone older retries forever."""
        return int(self._db.scalar(
            f"SELECT COALESCE(MAX(id),0) FROM jobs WHERE {_UNAPPLIED_RESULT_SQL}",
            (JobState.RUNNING,),
        ))

    def list_unapplied_results(
        self, *, after_id: int = 0, through_id: int | None = None, limit: int = 64,
    ) -> list[Job]:
        """Page interrupted terminal results by stable job ID; recovery wraps after the last page."""
        return self._db.all(
            f"SELECT * FROM jobs WHERE {_UNAPPLIED_RESULT_SQL} AND id>%s"
            " AND (%s::bigint IS NULL OR id<=%s) ORDER BY id LIMIT %s",
            (JobState.RUNNING, after_id, through_id, through_id, limit), model=Job,
        )

    def settle_locked(
        self, job: Job, failure: InferenceFailure | None = None, *, flow: Flow | None = None,
        state: JobState | None = None,
    ) -> JobState:
        """Apply the outcome policy to a locked job before committing and releasing its exact slot."""
        now = self._db.now()
        inference = job.inference
        if inference is not None:
            if job.state is JobState.RUNNING and not self._db.exists(
                "SELECT 1 FROM jobs WHERE id=%s AND " + CURRENT_WORKSPACE_SQL, (job.id,),
            ):
                raise ValueError("settlement lost its worker generation")
            decision = decide_inference_settlement(
                job, failure, cancellation=self._cancellation(job, now, flow=flow), now=now,
            )
            state, inference = decision.state, decision.call
            last_error: str | None = decision.failure.code if decision.failure else None
        else:
            if state is None or failure is not None:
                raise ValueError("workspace settlement requires a terminal state")
            last_error = job.last_error
            if state is JobState.DONE and last_error == job.verify_last_error:
                last_error = None
        self._db.exec(
            "UPDATE jobs SET state=%s,inference=%s,last_error=%s,updated_at=%s,"
            " lease_expires_at=NULL,recovery_deadline=NULL,"
            " verify_failures=0,verify_next_at=NULL,verify_last_error=NULL,"
            " result_applied_at=CASE WHEN result_received_at IS NOT NULL THEN %s ELSE NULL END WHERE id=%s",
            (state, Jsonb(inference.model_dump(mode="json")) if inference else None, last_error, now, now, job.id),
        )
        if state in (JobState.DONE, JobState.FAILED):
            self._db.exec("SELECT pg_notify('inference_' || md5(current_schema()), %s)", (str(job.id),))
        if inference is not None:
            self._db.exec(
                "UPDATE workers SET current_inference_job_id=NULL WHERE worker_id=%s"
                " AND repository IS NULL AND workspace=%s AND generation=%s AND current_inference_job_id=%s",
                (job.assigned_worker_id, job.workspace, job.generation, job.id),
            )
            if inference.summary is not None and inference.batch_id is not None and job.flow_id is not None:
                InferenceNoticeStore(self._db).append(job.flow_id, inference.batch_id, inference.summary)
            if job.flow_id is not None:
                current_flow = flow or FlowStore(self._db).get_flow(job.flow_id)
                if current_flow is not None and job.attempt_id == current_flow.current_attempt_id:
                    FlowStore(self._db).try_archive(job.flow_id)
        elif job.uses_workspace:
            # A started control failure does not prove writer exit.
            self._db.exec(
                CLEAR_WORKER_SLOT_SQL
                + " AND (j.result_payload->>'source'='worker' OR (j.started_at IS NULL"
                " AND j.result_payload->>'source'='control'))",
                (job.id,),
            )

        return state

    def complete_persisted_result(
        self, job_id: int, state: JobState, *, failure: InferenceFailure | None = None,
    ) -> bool:
        """Fence both types of result by the same locked assignment and unapplied inbox."""
        with self._db.transaction() as tx:
            jobs = JobStore(tx)
            locked = jobs.lock_assignment(job_id)
            if locked is None:
                return False
            job, flow = locked
            return jobs.complete_locked_result(job, flow, state, failure=failure)

    def complete_locked_result(
        self, job: Job, flow: Flow | None, state: JobState, *, failure: InferenceFailure | None = None,
    ) -> bool:
        """Commit the same locked inbox as the caller's local effects."""
        if self._db._bound_connection is None:
            raise ValueError("result completion requires a locked transaction")
        if state not in (JobState.DONE, JobState.FAILED):
            raise ValueError("persisted results can only complete terminal jobs")
        if (job.kind is JobKind.SESSION_ARCHIVE or job.state is not JobState.RUNNING
                or job.result_received_at is None or job.result_applied_at is not None):
            return False
        if not self._db.exists(
            "SELECT 1 FROM jobs WHERE id=%s AND (" + CURRENT_WORKSPACE_SQL
            + f" OR ({WRITABLE_JOB_SQL} AND inference IS NULL AND (assigned_worker_id IS NULL OR EXISTS ("
            " SELECT 1 FROM workers w, execution_stops s WHERE s.job_id=jobs.id"
            " AND s.assignment_token=jobs.assignment_token AND s.state IN ('stopped','confirmed')"
            " AND w.worker_id=jobs.assigned_worker_id AND w.workspace=jobs.workspace"
            " AND w.generation=jobs.generation AND w.current_job_id IS NULL))))",
            (job.id,),
        ):
            return False
        if job.inference is not None:
            if job.result_payload is None:
                return False
            result = StoredInferenceResult.model_validate(job.result_payload)
            current_task = job.inference.current_task
            if (result.job_id != job.id or result.assignment_token != job.assignment_token
                    or current_task is None or result.reply_to != current_task.request_id
                    # Same immutable-result hash as record_assignment_result, independent of JSONB key order.
                    or hashlib.sha256(result.model_dump_json().encode()).hexdigest() != job.result_digest
                    or (result.output is not None and result.output.adapter_version != job.inference.backend)):
                failure = InferenceFailure(code="invalid_response")
            failure = failure or result.failure
        self.settle_locked(job, failure, state=state, flow=flow)
        return True

    def record_control_result(self, job: Job, terminal: Failed, reason: str) -> None:
        """Record a control-generated terminal outcome while holding the workflow/job locks."""
        if (
            job.inference is not None
            or terminal.job_id != job.id
            or terminal.assignment_token != (job.assignment_token if job.assignment_token is not None else "control")
        ):
            raise ValueError("control terminal does not match its assignment")
        inbox = ResultInbox(source="control", terminal=terminal)
        self._db.exec(
            "UPDATE jobs SET result_payload=%s,result_digest=%s,result_received_at=%s,"
            " last_error=%s WHERE id=%s AND state=%s AND result_received_at IS NULL",
            (Jsonb(inbox.model_dump(mode="json")), terminal_digest(terminal),
             self._db.now(), reason, job.id, JobState.RUNNING),
        )

    def set_job_error(self, job_id: int, reason: str) -> None:
        self._db.exec("UPDATE jobs SET last_error=%s WHERE id=%s", (reason, job_id))

    def enqueue_ask(
        self, task: InferenceTask | WorkspaceAsk, *, flow_id: int | None = None,
        batch_id: int | None = None, initial_id: int | None = None, validation: Literal["text", "review"] = "text",
    ) -> Job:
        """Freeze Ask input in the owning transaction, retaining the original source on replay.

        Polling/restarts never replenish the existing job's attempts or deadline. The
        batch link is independent of its revision job, and is serialized with workflow
        currentness and the batch row before any new call is created. Review jobs are
        reusable only for their frozen context. A generic request ID may only replay the
        same frozen input, validation contract and attribution.
        """
        if isinstance(task, WorkspaceAsk):
            if (batch_id is not None or initial_id is not None or validation != "text"
                    or task.flow.id != flow_id or task.task.flow_id != flow_id
                    or task.task.attempt_id != task.flow.required_attempt_id):
                raise ValueError("Ask preparation belongs to another Flow or Attempt")
            details = {**task.metadata, "ask": task.task.model_dump(mode="json")}
            prepared = self.enqueue_job(
                task.flow, JobKind.ASK, details, source_job_id=task.source_job_id, source_key=task.source_key,
            )
            if task.task.input.need_naming:
                FlowStore(self._db).set_title_job(task.flow.id, prepared.id)
            return prepared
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
                        or not flow.accepts(JobKind.ASK)):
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
                batch = BatchReader(tx).get_batch(batch_id)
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
                            or not BatchReader(tx).current(batch)):
                        return previous
                if not BatchReader(tx).current(batch) or batch.decision is not None:
                    raise ValueError("review batch is no longer awaiting inference")
            # Generic idempotency survives consumption too; callers choose a new logical ID.
            if batch is None:
                tx.exec("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (f"inference:{task.request_id}",))
                existing = tx.one(
                    "SELECT * FROM jobs WHERE inference IS NOT NULL AND inference->'task'->>'request_id'=%s",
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
            job = JobStore(tx).enqueue_job(
                flow, JobKind.ASK, inference=inference, source_job_id=initial_id,
                source_key="placement" if initial_id is not None else None,
            )
            if batch is not None:
                tx.exec("UPDATE review_batches SET inference_job_id=%s WHERE id=%s", (job.id, batch.id))
            return job

    async def wait_for_job(self, job: Job) -> Job:
        """Subscribe before reading state so a fast completion cannot be missed."""
        try:
            with self._db.listener.job_finished(job.id) as changed:
                while True:
                    changed.clear()
                    current = required(await asyncio.to_thread(self.get_job, job.id))
                    if current.state in (JobState.DONE, JobState.FAILED):
                        return current
                    await changed.wait()
        except psycopg.Error as exc:
            raise InferenceError(InferenceFailure(code="connection_closed")) from exc

    def consume_failure(self, job_id: int) -> None:
        """Record that a caller observed a failed call, without creating another job."""
        self._db.exec(
            "UPDATE jobs SET inference=jsonb_set(inference,'{consumed}','true'::jsonb)"
            " WHERE id=%s AND inference IS NOT NULL AND state='failed'", (job_id,),
        )

    def lock_assignment(self, job_id: int) -> tuple[Job, Flow | None] | None:
        """Use the same worker -> Flow -> job order, with no fabricated generic Flow."""
        job = self.get_job(job_id)
        if job is None:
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
            reviews = BatchReader(self._db)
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
            return self.settle_locked(job, failure, flow=flow)
        self._db.exec(
            "UPDATE jobs SET inference=%s WHERE id=%s",
            (Jsonb(job.inference.model_dump(mode="json")), job.id),
        )
        return job.state

    def prepare_locked_call(self, job: Job, flow: Flow | None, now: datetime) -> InferenceJob | None:
        """Retire cancelled calls or deduct queue time before the assignment is sent."""
        failure = self._cancellation(job, now, flow=flow)
        if failure is not None:
            self.settle_locked(job, failure, flow=flow)
            return None
        call = required(job.inference)
        task = required(call.current_task).model_copy(update={
            "timeout_seconds": (call.deadline_at - now).total_seconds(),
        })
        return call.model_copy(update={"current_task": task})

    def inference_needs_cancel(self, job_id: int) -> bool:
        """Retire expired queued work, or persist a running cancellation until cleanup.

        True means this call must not dispatch/continue. A running slot is deliberately
        retained until its matching cleanup result or connection-loss recovery arrives.
        """
        with self._db.transaction() as tx:
            inference = JobStore(tx)
            locked = inference.lock_assignment(job_id)
            if locked is None:
                return False
            job, flow = locked
            return job.inference is not None and inference.cancel_locked_inference(job, flow=flow) is not None

    def cancel_flow_inference(self, flow_id: int, *, flow: Flow | None = None) -> None:
        """Mark the Flow's active calls cancelled under the workflow lock.

        Queued calls end at once; a running call keeps its slot until cleanup arrives.
        """
        failure = InferenceFailure(code="cancelled")
        with self._db.transaction() as tx:
            locked_flow = flow if flow is not None else tx.lock_workflow(flow_id)
            inference = JobStore(tx)
            cancelled = tx.all(
                "WITH target AS (SELECT id FROM jobs WHERE flow_id=%s AND inference IS NOT NULL"
                " AND state IN ('queued','running') ORDER BY id FOR UPDATE)"
                " UPDATE jobs SET inference=jsonb_set(inference,'{cancel_failure}',%s)"
                " FROM target WHERE jobs.id=target.id RETURNING jobs.*",
                (flow_id, Jsonb(failure.model_dump(mode="json"))),
                model=Job,
            )
            for job in cancelled:
                if job.state is JobState.QUEUED:
                    inference.settle_locked(job, failure, flow=locked_flow)

    def recover_locked(
        self, job: Job, flow: Flow | None, *, now: datetime, has_pending_stop: bool = False,
        disconnected: bool = False, deadline: datetime | None = None,
    ) -> JobState | None:
        """Recover one locked claim. Never overwrite an inbox or free an unconfirmed writer."""
        if job.result_received_at is not None and job.result_applied_at is None:
            return None
        if job.uses_workspace:
            if disconnected:
                if deadline is not None and (job.started_at or job.dispatch_authorized_at):
                    self._db.exec(
                        "UPDATE jobs SET recovery_deadline=COALESCE(recovery_deadline,%s),updated_at=%s"
                        " WHERE id=%s AND state='running'", (deadline, now, job.id),
                    )
                return None
            action = decide_job_recovery(JobRecoveryFacts(
                id=job.id, flow_id=job.required_flow_id, lease_expires_at=job.lease_expires_at,
                recovery_deadline=job.recovery_deadline, started_at=job.started_at,
                dispatch_authorized_at=job.dispatch_authorized_at, result_received_at=job.result_received_at,
                has_pending_stop=has_pending_stop,
            ), now)
            if action is RecoveryAction.REQUEUE:
                self._db.exec(
                    "UPDATE jobs SET state='queued',assigned_worker_id=NULL,assignment_token=NULL,"
                    " workspace=NULL,generation=NULL,heartbeat_at=NULL,lease_expires_at=NULL,updated_at=%s WHERE id=%s",
                    (now, job.id),
                )
                self._db.exec(
                    CLEAR_BOUND_WORKER_SLOT_SQL, (job.assigned_worker_id, job.workspace, job.generation, job.id),
                )
                return JobState.QUEUED
            if action is RecoveryAction.BLOCKED:
                self._db.exec("UPDATE jobs SET state='failed',last_error=%s,updated_at=%s WHERE id=%s",
                              (RECOVERY_BLOCKED, now, job.id))
                return JobState.FAILED
            return None
        assert job.inference is not None
        if job.state is JobState.RUNNING and (disconnected or not self._db.exists(
            "SELECT 1 FROM workers WHERE repository IS NULL AND worker_id=%s AND connection_epoch=%s"
            " AND status IN ('online','busy')",
            (job.assigned_worker_id, job.inference.assignment_epoch),
        )):
            return self.settle_locked(job, InferenceFailure(code="connection_closed"), flow=flow)
        return self.cancel_locked_inference(job, flow=flow)
