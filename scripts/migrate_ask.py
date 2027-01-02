"""Offline cutover of v72 standalone Ask jobs, including inherited worker.infer receipts."""

import argparse
import hashlib
import json
from typing import Literal

import psycopg
from psycopg import Connection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from pydantic import Field, ValidationError

from app.contracts.protocol.common import ToolResult
from app.contracts.protocol.execution import (
    AskResult,
    AskTask,
    Failed,
    Succeeded,
    execution_call_id,
    terminal_digest,
)
from app.contracts.receipts import ResultInbox
from app.domain.ask import AskFailure, AskInvocation, StandaloneAskInput, StandaloneAskOutput
from app.domain.models import Job
from app.domain.tracing import new_trace_id
from app.persistence.console_schema import CONSOLE_FACTS_VIEW, CONSOLE_REFRESH
from app.persistence.database import (
    FLOW_TABLES,
    Row,
    require_current_schema,
    require_worker_key,
    schema_columns,
    schema_relations,
)
from app.persistence.jobs import JobStore
from app.persistence.schema import COLUMN_ADDITIONS, JOB_KIND_CONSTRAINT, TRACE_SCHEMA


class StoredInferenceResult(ToolResult):
    """Field order and defaults are part of the old receipt digest."""

    _outcome_spec = ("output", "failure", "inference result requires exactly one outcome")

    method: Literal["worker.infer"]
    job_id: int = Field(strict=True, gt=0)
    assignment_token: str = Field(strict=True, min_length=1)
    output: StandaloneAskOutput | None = None
    failure: AskFailure | None = None

    def convert(self, job: Job) -> ResultInbox:
        if (self.job_id != job.id or self.assignment_token != job.assignment_token
                or hashlib.sha256(self.model_dump_json().encode()).hexdigest() != job.result_digest):
            raise ValueError("receipt identity or digest mismatch")
        if not job.budget or not job.budget.invocation or self.reply_to != job.budget.invocation.request_id:
            raise ValueError("receipt invocation mismatch")
        if self.output is not None:
            return ResultInbox(source="worker", terminal=Succeeded(
                job_id=self.job_id, assignment_token=self.assignment_token, result=AskResult(output=self.output),
            ))
        assert self.failure is not None
        return ResultInbox(source="worker", terminal=Failed(
            job_id=self.job_id, assignment_token=self.assignment_token, error=self.failure,
        ))


def _normalize(row: Row) -> Job:
    if not isinstance(row["budget"], dict):
        raise TypeError("invalid execution budget")
    budget = dict(row["budget"])
    raw = budget.pop("current_task", None)
    if budget.get("validation") == "flow_naming":
        budget["validation"] = "text"
    # A read-only scan can predate the Flow trace backfill. This value is never persisted.
    if "trace_id" not in row:
        row = {**row, "trace_id": new_trace_id()}
    job = Job.model_validate({**row, "budget": budget})
    task = AskTask.from_job(job)
    call = job.budget
    if not call or not isinstance(task.input, StandaloneAskInput) or call.logical_call_id != task.input.request_id:
        raise ValueError("frozen request identity mismatch")
    if raw is not None:
        assigned = StandaloneAskInput.model_validate(raw)
        invocation = AskInvocation(request_id=assigned.request_id, timeout_seconds=assigned.timeout_seconds)
        if task.input.model_copy(update=invocation.model_dump()) != assigned:
            raise ValueError("assigned prompt differs from frozen request")
        job.budget = call.model_copy(update={"invocation": invocation})
    elif job.assignment_token and call.assignment_epoch is not None and call.invocation is None:
        # Earlier unified-slot installations derived the identity at read time.
        invocation = AskInvocation(request_id=execution_call_id(job.id, job.assignment_token),
                                   timeout_seconds=task.input.timeout_seconds)
        job.budget = call.model_copy(update={"invocation": invocation})

    if (job.result_payload is None) != (job.result_digest is None):
        raise ValueError("incomplete receipt")
    if job.result_payload is not None:
        if job.result_payload.get("method") == "worker.infer":
            inbox = StoredInferenceResult.model_validate(job.result_payload).convert(job)
            job.result_payload = inbox.model_dump(mode="json")
            assert isinstance(inbox.terminal, (Succeeded, Failed))
            job.result_digest = terminal_digest(inbox.terminal)
        answer = JobStore.read_answer(job)
        if isinstance(answer, StandaloneAskOutput) and answer.request_digest != task.invocation_input(job).digest:
            raise ValueError("answer request digest mismatch")
    if row["plan_digest"] is not None:
        plan = row["plan"]
        if (not isinstance(plan, dict) or plan.get("job_id") != job.id or plan.get("flow_id") != job.flow_id
                or plan.get("attempt_id") != job.attempt_id or plan.get("digest") != row["result_digest"]
                or row["plan_digest"] != row["result_digest"] or not job.result_digest):
            raise ValueError("result plan identity or digest mismatch")
    return job


def migrate_jobs(c: Connection[Row], *, apply: bool) -> Row:
    """Bound memory to one batch. No receipt or result plan is replayed."""
    jobs = receipts = plans = 0
    with c.cursor(name="ask_migration") as rows:
        rows.itersize = 64
        rows.execute("""
            SELECT j.*, r.digest AS plan_digest, r.plan
            FROM jobs j LEFT JOIN result_applications r ON r.job_id=j.id
            WHERE j.budget IS NOT NULL ORDER BY j.id
        """)
        for row in rows:
            try:
                job = _normalize(row)
            except (ValidationError, TypeError, KeyError):
                # Validation messages can contain prompts or provider output.
                raise ValueError(f"job {row['id']}: invalid stored Ask data") from None
            except ValueError as exc:
                raise ValueError(f"job {row['id']}: {exc}") from None
            jobs += 1
            assert job.budget is not None
            converted = job.result_digest != row["result_digest"]
            if converted:
                receipts += 1
                if row["plan_digest"] is not None:
                    plans += 1
                    if apply:
                        c.execute("""UPDATE result_applications SET digest=%s,
                            plan=jsonb_set(plan,'{digest}',to_jsonb(%s::text)) WHERE job_id=%s""",
                            (job.result_digest, job.result_digest, job.id))
            if not apply:
                continue
            budget = job.budget.model_dump(mode="json")
            if converted:
                c.execute("""UPDATE jobs SET budget=%s,result_payload=%s,result_digest=%s WHERE id=%s""",
                          (Jsonb(budget), Jsonb(job.result_payload), job.result_digest, job.id))
            elif budget != row["budget"]:
                c.execute("UPDATE jobs SET budget=%s WHERE id=%s", (Jsonb(budget), job.id))
    return {"jobs": jobs, "converted_receipts": receipts, "updated_plans": plans}


def migrate_slots(c: Connection[Row], *, apply: bool) -> None:
    columns = schema_columns(c)
    old = {("workers", "current_inference_job_id"), ("workers", "last_inference_assigned_at"),
           ("review_batches", "inference_job_id")}
    # PostgreSQL keeps the original constraint name when renaming the column.
    if apply and c.execute("""SELECT FROM pg_constraint WHERE conrelid='review_batches'::regclass
            AND conname='review_batches_inference_job_id_fkey'""").fetchone() is not None:
        c.execute("""ALTER TABLE review_batches RENAME CONSTRAINT review_batches_inference_job_id_fkey
            TO review_batches_ask_job_id_fkey""")
    if not columns & old and ("review_batches", "ask_job_id") in columns:
        return
    if not old <= columns or ("review_batches", "ask_job_id") in columns:
        raise ValueError("incomplete worker slot or review schema")
    if c.execute("""SELECT 1 FROM workers WHERE
        (repository IS NOT NULL AND current_inference_job_id IS NOT NULL)
        OR (repository IS NULL AND current_job_id IS NOT NULL
            AND current_job_id IS DISTINCT FROM current_inference_job_id) LIMIT 1""").fetchone():
        raise ValueError("conflicting worker slot assignments")
    if c.execute("""SELECT 1 FROM workers w WHERE w.current_job_id IS NOT NULL
        AND NOT EXISTS (SELECT FROM jobs WHERE id=w.current_job_id) LIMIT 1""").fetchone():
        raise ValueError("worker slot references a missing job")
    if apply:
        # The previous last_assigned_at on the default row tracked repository work.
        c.execute("""
            UPDATE workers SET current_job_id=current_inference_job_id,
                last_assigned_at=last_inference_assigned_at WHERE repository IS NULL;
            ALTER TABLE workers DROP COLUMN current_inference_job_id,
                DROP COLUMN last_inference_assigned_at, ADD FOREIGN KEY (current_job_id) REFERENCES jobs(id);
            ALTER TABLE review_batches RENAME COLUMN inference_job_id TO ask_job_id;
        """)


def migrate(database_url: str, *, apply: bool = False) -> Row:
    with psycopg.connect(database_url, row_factory=dict_row) as c:
        if apply:
            c.execute("LOCK jobs,workers,review_batches,result_applications IN ACCESS EXCLUSIVE MODE NOWAIT")
        else:
            c.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        relations = schema_relations(c)
        columns = schema_columns(c)
        if (not FLOW_TABLES <= relations.keys() or "ux_jobs_ask_request" not in relations
                or not {("jobs", "budget"), ("jobs", "failure_consumed"), ("flowtool_schema_version", "version")} <= columns
                or c.execute("SELECT version FROM flowtool_schema_version").fetchall() != [{"version": 3}]):
            raise ValueError("expected v72 database from main (db0bdeca)")
        require_worker_key(c)
        if ("jobs", "inference") not in columns:
            require_current_schema(c, relations)
            return {"status": "current", "applied": False}
        if c.execute("SELECT 1 FROM jobs WHERE inference IS NOT NULL OR kind='inference' LIMIT 1").fetchone():
            raise ValueError("unconverted pre-v72 jobs; upgrade with main first")
        migrate_slots(c, apply=apply)
        counts = migrate_jobs(c, apply=apply)
        if apply:
            # main selected candidate.* in a lateral join, binding the view to jobs.inference.
            c.execute(COLUMN_ADDITIONS["attempts", "finish_job_id"])
            c.execute(CONSOLE_FACTS_VIEW)
            c.execute(CONSOLE_REFRESH)
            c.execute(JOB_KIND_CONSTRAINT)
            c.execute("ALTER TABLE jobs DROP COLUMN inference")
            c.execute(TRACE_SCHEMA)
            require_current_schema(c, schema_relations(c))
        return {"status": "migrated" if apply else "pending", "applied": apply, **counts}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", required=True, help="PostgreSQL conninfo (prefer service=NAME)")
    parser.add_argument("--apply", action="store_true", help="write only after stopping services and backing up the database")
    args = parser.parse_args()
    try:
        print(json.dumps(migrate(args.database_url, apply=args.apply)))
    except ValueError as error:
        parser.exit(1, f"Ask migration failed: {error}\n")
    except psycopg.Error as error:
        parser.exit(1, f"Ask migration failed: {type(error).__name__} (SQLSTATE {error.sqlstate})\n")
