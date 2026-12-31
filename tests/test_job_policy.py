"""Job settlement and standalone Ask policy, decided without a database."""

from datetime import UTC, datetime, timedelta

import pytest

from app.domain import ask, job_policy, models
from app.domain.review_models import BatchState, ReviewBatch
from tests.review_memory import judge_decision, review_context

NOW = datetime(2026, 11, 16, 12, tzinfo=UTC)
LEASE_EXPIRY = NOW + timedelta(seconds=60)
TASK = ask.StandaloneAskInput(request_id="a" * 32, messages=[ask.AskMessage(role="user", content="hi")])


def call(**changes) -> ask.ExecutionBudget:
    return ask.ExecutionBudget(logical_call_id=TASK.request_id, **changes)


def job(*, state=models.JobState.RUNNING, attempt=1, worker="w1", flow_id=None, **changes) -> models.Job:
    budget = changes.pop("budget", None) or call()
    return models.Job(
        trace_id="1" * 32,
        id=7, flow_id=flow_id, attempt_id=budget.source_attempt_id, kind=models.JobKind.ASK, state=state, attempt=attempt,
        lease_expires_at=LEASE_EXPIRY if state is models.JobState.RUNNING else None,
        dispatch_authorized_at=NOW if state is models.JobState.RUNNING else None,
        assigned_worker_id=worker if state is models.JobState.RUNNING else None,
        budget=budget, payload={"ask": {"kind": "ask", "input": TASK.model_dump(mode="json")}},
        created_at=NOW - timedelta(seconds=2), **changes,
    )


def worker(worker_id: str, **capability) -> models.WorkerRecord:
    return models.WorkerRecord(
        worker_id=worker_id, workspace="default", protocol_version=1, status=models.WorkerStatus.ONLINE,
        inference=ask.InferenceCapability(adapter_version="test/1", **capability),
        first_connected_at=NOW, last_connected_at=NOW, last_seen_at=NOW,
    )


def settle(current: models.Job, failure: ask.AskFailure | None, *, cancellation=None, now=NOW):
    return job_policy.decide_settlement(current, failure, cancellation=cancellation, now=now)


def test_success_finishes_without_touching_the_call():
    current = job()
    settled = settle(current, None)
    assert (settled.state, settled.failure, settled.budget) == (models.JobState.DONE, None, current.budget)


@pytest.mark.parametrize("code", [
    "rate_limited", "backend_unavailable", "busy", "connection_closed", "rpc_timeout", "invalid_response",
])
def test_model_failure_is_terminal_even_when_provider_suggests_retry(code):
    failure = ask.AskFailure(code=code, retry_after_seconds=30)
    settled = settle(job(), failure)
    assert settled.state is models.JobState.FAILED
    assert settled.budget.failures == [failure]
    assert settled.budget.summary.attempts == settled.budget.summary.max_attempts == 1
    assert settled.budget.summary.stop_reason == "non_retryable"


def test_cancellation_overrides_a_successful_result():
    cancelled = ask.AskFailure(code="cancelled")
    settled = settle(job(), None, cancellation=cancelled)

    assert (settled.state, settled.failure) == (models.JobState.FAILED, cancelled)
    assert settled.budget.cancel_failure == cancelled
    assert settled.budget.summary.stop_reason == "non_retryable"


def test_lease_expiry_overrides_provider_failure():
    timeout = ask.AskFailure(code="execution_timeout")
    settled = settle(job(attempt=1), ask.AskFailure(code="rate_limited"), cancellation=timeout)

    assert settled.state is models.JobState.FAILED
    assert (settled.budget.summary.stop_reason, settled.budget.summary.last_failure_code) == (
        "deadline", "execution_timeout")


def test_queued_call_settles_without_recording_an_attempt_failure():
    # Nothing was dispatched: zero attempts must not look like a failed execution.
    queued = job(state=models.JobState.QUEUED, attempt=0)
    settled = settle(queued, None, cancellation=ask.AskFailure(code="execution_timeout"))

    assert settled.state is models.JobState.FAILED
    assert settled.budget.failures == []
    assert (settled.budget.summary.attempts, settled.budget.summary.last_worker_id) == (0, None)


def flow(**changes) -> models.Flow:
    values = {"trace_id": "1" * 32, "id": 3, "repo": "owner/repo", "issue_number": 8, "state": models.FlowState.REVIEW,
              "current_attempt_id": 5} | changes
    return models.Flow.model_validate(values)


def batch(**changes) -> ReviewBatch:
    values = {"id": 9, "flow_id": 3, "attempt_id": 5, "state": BatchState.READY,
              "trigger": "discussion", "job_id": None, "ask_job_id": 7, "feedback": [],
              "created_at": NOW} | changes
    return ReviewBatch.model_validate(values)


def cancellation(current: models.Job, *, source=None, review=None, batch_current=True, now=NOW):
    return job_policy.decide_ask_cancellation(
        current, flow=source, batch=review, batch_current=batch_current, now=now)


def test_standalone_ask_expires_with_its_lease():
    assert cancellation(job()) is None
    assert cancellation(job(), now=LEASE_EXPIRY) == ask.AskFailure(code="execution_timeout")


def test_recorded_cancellation_is_final():
    recorded = ask.AskFailure(code="cancelled")
    current = job(flow_id=3, budget=call(cancel_failure=recorded, source_attempt_id=5))

    assert cancellation(current, source=flow()) == recorded


@pytest.mark.parametrize("source", [
    None,
    flow(current_attempt_id=6),
    flow(state=models.FlowState.BLOCKED),
    flow(archive_reason=models.ArchiveReason.ABANDONED),
])
def test_call_is_cancelled_when_its_source_flow_moved_on(source):
    current = job(flow_id=3, budget=call(source_attempt_id=5))

    assert cancellation(current, source=flow()) is None
    assert cancellation(current, source=source) == ask.AskFailure(code="cancelled")


def test_call_is_cancelled_when_its_review_batch_no_longer_waits_for_it():
    context = review_context(9)
    current = job(flow_id=3, budget=call(
        source_attempt_id=5, batch_id=9, context_digest=context.digest))
    cancelled = ask.AskFailure(code="cancelled")

    assert cancellation(current, source=flow(), review=batch(context=context)) is None
    for review, current_batch in [
        (batch(context=context, ask_job_id=8), True),
        (batch(context=context), False),
        (batch(context=context, decision=judge_decision(
            models.TriageVerdict(verdict=models.Verdict.WAIT), context)), True),
        (batch(context=None), True),
        (batch(context=context.model_copy(update={"ci": "passed"})), True),
    ]:
        assert cancellation(current, source=flow(), review=review, batch_current=current_batch) == cancelled


def test_answer_received_on_time_survives_application_after_lease_expiry():
    # Restart recovery applies a durable result later than it arrived.
    on_time = job(result_received_at=LEASE_EXPIRY - timedelta(seconds=1))
    late = job(result_received_at=LEASE_EXPIRY)

    assert cancellation(on_time, now=LEASE_EXPIRY + timedelta(hours=1)) is None
    assert cancellation(late, now=LEASE_EXPIRY + timedelta(hours=1)) == ask.AskFailure(code="execution_timeout")


def test_queue_wait_does_not_expire_the_call():
    assert cancellation(job(state=models.JobState.QUEUED), now=LEASE_EXPIRY) is None


def test_worker_choice_prefers_supported_local():
    remote, other, local = worker("w1"), worker("w2"), worker(ask.LOCAL_BUB_WORKER_ID)

    def chosen(available):
        from app.domain.scheduling.policy import select_slot
        winner = select_slot((w, job_policy.capability_rank(TASK, w)) for w in available)
        return getattr(winner, "worker_id", None)

    # Fair base order decides between equals; the local worker jumps that order.
    assert chosen([remote, other]) == "w1"
    assert chosen([remote, other, local]) == ask.LOCAL_BUB_WORKER_ID
    # Unsupported requests never qualify.
    assert chosen([worker("w1", formats={"json"}), other]) == "w2"
