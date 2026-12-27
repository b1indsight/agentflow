"""Durable jobs, lifecycle checks, and accepted-result application."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from psycopg.rows import kwargs_row
from psycopg.types.json import Jsonb

from app.contracts.protocol.execution import CodingTask, Failed, terminal_digest
from app.contracts.receipts import MergeArchiveNotice, ResultInbox, merge_notice_digest
from app.contracts.turn import NotificationMember
from app.domain.flow_policy import FlowEvent
from app.domain.inference_models import InferenceJob
from app.domain.models import (
    WORKSPACE_KINDS,
    Flow,
    FlowDelivery,
    FlowExecution,
    Job,
    JobKind,
    JobState,
)
from app.persistence.database import Repository, enum_values_sql, required, stored_job_kind
from app.persistence.flows import AWAITING_START_SQL, FlowStore
from app.persistence.results import RESOURCE_JOB_SQL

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
        self, job: Job, state: JobState, *, now: datetime, last_error: str | None, inference: InferenceJob | None = None,
    ) -> None:
        """Commit the locked outcome and release only the exact slot whose owner has exited."""
        if (job.inference is None) != (inference is None):
            raise ValueError("settlement changed the assignment type")
        self._db.exec(
            "UPDATE jobs SET state=%s,inference=%s,last_error=%s,updated_at=%s,"
            " lease_expires_at=NULL,recovery_deadline=NULL,"
            " verify_failures=0,verify_next_at=NULL,verify_last_error=NULL,"
            " result_applied_at=CASE WHEN result_received_at IS NOT NULL THEN %s ELSE NULL END WHERE id=%s",
            (state, Jsonb(inference.model_dump(mode="json")) if inference else None, last_error, now, now, job.id),
        )
        if job.assigned_worker_id is None:
            return
        if inference is not None:
            self._db.exec(
                "UPDATE workers SET current_inference_job_id=NULL WHERE worker_id=%s"
                " AND repository IS NULL AND workspace=%s AND generation=%s AND current_inference_job_id=%s",
                (job.assigned_worker_id, job.workspace, job.generation, job.id),
            )
        elif job.uses_workspace:
            # A started control failure does not prove writer exit.
            self._db.exec(
                CLEAR_WORKER_SLOT_SQL
                + " AND (j.result_payload->>'source'='worker' OR (j.started_at IS NULL"
                " AND j.result_payload->>'source'='control'))",
                (job.id,),
            )

    def complete_persisted_result(self, job_id: int, state: JobState) -> bool:
        """Lock a workspace or local result before applying its effects."""
        if state not in (JobState.DONE, JobState.FAILED):
            raise ValueError("persisted results can only complete terminal jobs")
        now = self._db.now()
        candidate = self.get_job(job_id)
        if candidate is None or candidate.inference is not None or candidate.kind is JobKind.SESSION_ARCHIVE:
            return False
        with self._db.transaction() as tx:
            tx.lock_workflow(candidate.required_flow_id)
            locked = tx.one(
                "SELECT * FROM jobs"
                " WHERE id=%s AND state=%s AND result_received_at IS NOT NULL"
                f" AND {WRITABLE_JOB_SQL} AND result_applied_at IS NULL"
                " AND (assigned_worker_id IS NULL OR EXISTS (SELECT 1 FROM workers w"
                " WHERE w.worker_id=jobs.assigned_worker_id AND w.workspace=jobs.workspace"
                " AND w.generation=jobs.generation AND (w.current_job_id=jobs.id"
                " OR (w.current_job_id IS NULL AND EXISTS (SELECT 1 FROM execution_stops s"
                " WHERE s.job_id=jobs.id AND s.assignment_token=jobs.assignment_token"
                " AND s.state IN ('stopped','confirmed')))))) FOR UPDATE",
                (job_id, JobState.RUNNING), model=Job,
            )
            if locked is None:
                return False
            error = locked.last_error
            if state is JobState.DONE and error == locked.verify_last_error:
                error = None
            JobStore(tx).settle_locked(locked, state, now=now, last_error=error)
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
