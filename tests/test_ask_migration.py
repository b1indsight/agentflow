"""Exercise the offline cutover on v72 data that still carries pre-v72 receipts."""

import hashlib
import json

import pytest
from psycopg.types.json import Jsonb

from app.contracts.protocol.execution import AskResult, AskTask, Succeeded, execution_call_id
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.ask import (
    AskFailure,
    AskMessage,
    InferenceCapability,
    StandaloneAskInput,
    StandaloneAskOutput,
)
from app.domain.jobs import JobState
from app.persistence.console_schema import CONSOLE_FACTS_VIEW
from app.persistence.database import required
from scripts.migrate_ask import migrate
from tests.flow_fixtures import commit_result, sql_exec
from tests.workspace_fixtures import register_worker

pytestmark = pytest.mark.isolated_schema


def historical_job(store, flow, *, success, wrong_request=False):
    task = StandaloneAskInput(messages=[AskMessage(role="user", content="private input")])
    job = store.jobs.enqueue_ask(AskTask(input=task), flow_id=flow.id)
    assigned = task.model_copy(update={"request_id": "c" * 32, "timeout_seconds": 4.0})
    output = StandaloneAskOutput(
        request_id=assigned.request_id, request_digest=assigned.digest, text="saved answer", adapter_version="test",
    )
    failure = AskFailure(code="rate_limited", retry_after_seconds=3.5)
    raw = {
        "type": "tool_result", "message_id": "b" * 32,
        "reply_to": "d" * 32 if wrong_request else assigned.request_id,
        "method": "worker.infer", "job_id": job.id, "assignment_token": "old",
        "output": output.model_dump(mode="json") if success else None,
        "failure": None if success else failure.model_dump(mode="json"),
    }
    digest = hashlib.sha256(json.dumps(raw, separators=(",", ":")).encode()).hexdigest()
    budget = {
        "logical_call_id": task.request_id, "backend": "test", "current_task": assigned.model_dump(mode="json"),
        "validation": "flow_naming" if success else "review", "source_attempt_id": flow.current_attempt_id,
    }
    if not success:
        budget["summary"] = {
            "logical_call_id": task.request_id, "attempts": 3, "max_attempts": 3, "stop_reason": "max_attempts",
            "last_failure_code": failure.code, "finished_at": store.database.now().isoformat(), "elapsed_ms": 100,
        }
    state = "done" if success else "failed"
    sql_exec(store, """UPDATE jobs SET state=%s, assignment_token='old', budget=%s, result_payload=%s,
             result_digest=%s, result_received_at=now(), result_applied_at=now(), failure_consumed=%s WHERE id=%s""",
             (state, Jsonb(budget), Jsonb(raw), digest, not success, job.id))
    plan = {"job_id": job.id, "flow_id": flow.id, "attempt_id": flow.current_attempt_id, "digest": digest, "state": state}
    sql_exec(store, "INSERT INTO result_applications VALUES (%s,%s,%s,now())", (job.id, digest, Jsonb(plan)))
    return job.id, task, assigned


def snapshot(store):
    return store.database.all("""SELECT j.id, j.budget, j.result_payload, j.result_digest, r.digest, r.plan
        FROM jobs j LEFT JOIN result_applications r ON r.job_id=j.id ORDER BY j.id""")


def test_migrate_inherited_receipts_and_plans_once(store, postgresql_url):
    flow = store.flows.create_flow("owner/repo", 1, 42)
    sql_exec(store, "ALTER TABLE jobs ADD COLUMN inference JSONB")
    # Offline Ask migration rebuilds the view before normal startup can add new columns.
    old_view = CONSOLE_FACTS_VIEW.replace("a.finish_job_id", "NULL::bigint")
    sql_exec(store, old_view.replace("SELECT candidate.id,", "SELECT candidate.inference, candidate.id,"))
    success, task, assigned = historical_job(store, flow, success=True)
    failed, _, _ = historical_job(store, flow, success=False)
    sql_exec(store, "ALTER TABLE attempts DROP COLUMN finish_job_id")
    before = snapshot(store)
    assert migrate(postgresql_url) == {
        "status": "pending", "applied": False, "jobs": 2, "converted_receipts": 2, "updated_plans": 2,
    }
    assert snapshot(store) == before
    assert migrate(postgresql_url, apply=True)["applied"]
    after = snapshot(store)
    for row in after:
        assert row["result_payload"]["version"] == 1
        assert "current_task" not in row["budget"]
        assert store.results.get_plan(row["id"]).digest == row["result_digest"]
    restored = store.jobs.get_job(success)
    assert restored.budget.validation == "text"
    assert store.jobs.read_answer(restored).text == "saved answer"
    assert AskTask.from_job(restored).invocation_input(restored).digest == assigned.digest
    assert store.jobs.enqueue_ask(AskTask(input=task), flow_id=flow.id).id == success
    rejected = store.jobs.get_job(failed)
    assert rejected.failure_consumed and rejected.budget.summary.max_attempts == rejected.budget.summary.attempts == 3
    assert store.jobs.read_answer(rejected).retry_after_seconds == 3.5
    assert migrate(postgresql_url, apply=True) == {"status": "current", "applied": False}
    store.init_db()
    assert snapshot(store) == after


@pytest.mark.parametrize("fault", ["digest", "token", "invocation", "plan", "null_plan", "prompt"])
def test_invalid_second_job_aborts_preflight_and_rolls_back_first(store, postgresql_url, fault):
    flow = store.flows.create_flow("owner/repo", 1, 42)
    sql_exec(store, "ALTER TABLE jobs ADD COLUMN inference JSONB")
    historical_job(store, flow, success=True)
    job_id, _, _ = historical_job(store, flow, success=False, wrong_request=fault == "invocation")
    if fault == "digest":
        sql_exec(store, "UPDATE jobs SET result_digest='broken' WHERE id=%s", (job_id,))
    elif fault == "token":
        sql_exec(store, "UPDATE jobs SET assignment_token='different' WHERE id=%s", (job_id,))
    elif fault == "plan":
        sql_exec(store, "UPDATE result_applications SET digest='broken' WHERE job_id=%s", (job_id,))
    elif fault == "null_plan":
        sql_exec(store, "UPDATE result_applications SET plan='null' WHERE job_id=%s", (job_id,))
    elif fault == "prompt":
        sql_exec(store, "UPDATE jobs SET budget=jsonb_set(budget,'{current_task,messages}','[]') WHERE id=%s", (job_id,))
    before = snapshot(store)
    for apply in (False, True):
        with pytest.raises(ValueError, match=f"job {job_id}:") as error:
            migrate(postgresql_url, apply=apply)
        assert "private input" not in str(error.value)
        assert snapshot(store) == before
        with pytest.raises(ValueError, match="migrate_ask"):
            store.init_db()


def test_upgrade_derived_invocation_and_unassigned_request(store, postgresql_url):
    sql_exec(store, "ALTER TABLE jobs ADD COLUMN inference JSONB")
    tasks = [AskTask(input=StandaloneAskInput(messages=[AskMessage(role="user", content=str(i))])) for i in range(2)]
    first, second = [store.jobs.enqueue_ask(task) for task in tasks]
    sql_exec(store, """UPDATE jobs SET assignment_token='token',budget=(budget-'invocation') ||
             jsonb_build_object('assignment_epoch','ep') WHERE id=%s""", (first.id,))
    assert migrate(postgresql_url, apply=True)["applied"]
    restored = required(store.jobs.get_job(first.id))
    assert tasks[0].invocation_input(restored).request_id == execution_call_id(first.id, "token")
    assert store.jobs.get_job(second.id) == second


def test_main_pending_receipt_keeps_original_digest_and_settles_after_upgrade(store, postgresql_url):
    register_worker(store, "w", epoch="ep")
    assert store.workers.worker_ready("w", "ep", InferenceCapability(adapter_version="codex/v1"))
    task = AskTask(input=StandaloneAskInput(messages=[AskMessage(role="user", content="pending")]))
    store.jobs.enqueue_ask(task)
    job = JobSchedulingService(store.database).assign_job("w", "token", "ep", execute=False, blocked_flows=frozenset())
    assert store.assignments.authorize_dispatch(job.id, "w", "token", "ep")
    assert store.assignments.start_assignment(job.id, None, "w", "token", "ep")
    req = task.invocation_input(job)
    output = StandaloneAskOutput(request_id=req.request_id, request_digest=req.digest, text="ready", adapter_version="codex/v1")
    terminal = Succeeded(job_id=job.id, assignment_token="token", result=AskResult(output=output))
    assert store.assignments.record_assignment_result(job.id, "w", "token", "ep", terminal) == "pending"
    sql_exec(store, "ALTER TABLE jobs ADD COLUMN inference JSONB")
    sql_exec(store, """UPDATE jobs SET budget=(budget-'invocation') || jsonb_build_object('current_task',%s::jsonb)
                       WHERE id=%s""", (req.model_dump_json(), job.id))
    before, = snapshot(store)
    sql_exec(store, "ALTER TABLE jobs DROP COLUMN trace_id")
    assert migrate(postgresql_url, apply=True)["converted_receipts"] == 0
    assert commit_result(store, job.id, JobState.DONE)
    done = store.jobs.get_job(job.id)
    assert done.state is JobState.DONE and done.result_digest == before["result_digest"]
    assert store.jobs.read_answer(done) == output
    assert store.workers.list_workers()[0].current_job_id is None
