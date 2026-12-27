"""Review decisions gate coding work, including durable inference failure and replay."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from starlette.testclient import TestClient

from app.contracts.protocol.common import result_header
from app.contracts.protocol.execution import ExecutionStopped
from app.contracts.protocol.inference import InferenceReceipt, InferenceResult
from app.controler.http.api import create_app
from app.controler.review.judge import ReviewJudge
from app.controler.workflow.inference import InferencePending, JobInference
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain import models
from app.domain.inference_models import InferenceCapability, InferenceFailure, InferenceOutput
from app.domain.models import JobKind, JobState, TriageVerdict, Verdict
from app.domain.review_models import BatchState, FeedbackUpdate
from app.github.webhooks import normalize_webhook
from app.persistence.activity import InferenceNoticeStore
from app.persistence.reviews import ReviewStore
from tests.github import RecordingGitHub
from tests.review_memory import feedback_threads, judge_decision
from tests.test_console_api import console_runtime as console_runtime  # noqa: PLC0414
from tests.test_coordinator import coordinator
from tests.test_merge import route_merge
from tests.test_review_batches import claim, feedback, ingest
from tests.workspace_fixtures import register_worker


@pytest.fixture
def triage_runtime(store, review_flow, clock, recording_resources, monkeypatch, server_runtime):
    ingest(store, review_flow, feedback(clock))
    batch = claim(store, clock)[0]
    runtime = server_runtime(clock=lambda: clock.now)
    runtime.coordinator.github.threads = feedback_threads(batch.feedback)
    judge = SimpleNamespace(triage=AsyncMock(side_effect=lambda context: judge_decision(
        TriageVerdict(verdict=Verdict.REVISE, confidence=1, instruction="Fix the bound"), context)))
    monkeypatch.setattr("app.controler.runtime.ReviewJudge", lambda *args, **kwargs: judge)
    return runtime, batch, judge


@pytest.mark.parametrize("verdict, purpose", [(Verdict.ANSWER, "answer"), (Verdict.REVISE, "code")])
async def test_feedback_tasks_enter_job_queue_once(store, triage_runtime, review_flow, clock, verdict, purpose):
    runtime, batch, judge = triage_runtime
    judge.triage.side_effect = lambda context: judge_decision(
        TriageVerdict(verdict=verdict, confidence=1,
                      instruction="Explain the bound" if purpose == "answer" else "Fix the bound"),
        context,
    )
    assert store.jobs.list_jobs(batch.flow_id) == []
    await runtime._run_triage()
    await runtime._run_triage()
    jobs = store.jobs.list_jobs(batch.flow_id)
    assert len(jobs) == 1 and jobs[0].kind is JobKind.CODING
    assert jobs[0].payload["purpose"] == purpose
    assert store.reviews.pending(review_flow.id)
    assert store.reviews.get_batch(batch.id).job_id == jobs[0].id
    assert store.reviews.for_job(jobs[0]).id == batch.id
    assert runtime.coordinator.github.comments == []
    assert judge.triage.await_count == 1
    ingest(store, review_flow, feedback(clock, 102), "next")
    assert claim(store, clock) == []
    await runtime._run_triage()
    assert store.jobs.list_jobs(review_flow.id) == jobs
    assert judge.triage.await_count == 1
    assert runtime.coordinator.github.comments == []


@pytest.mark.parametrize("action", ["cancel", "merge"])
async def test_late_decision_cannot_dispatch_retired_batch(store, service, triage_runtime, action):
    runtime, batch, judge = triage_runtime
    decide = judge.triage.side_effect

    async def intervening(context):
        flow = store.flows.get_flow(batch.flow_id)
        if action == "cancel":
            service.cancel(flow)
        else:
            await route_merge(store, flow)
        return decide(context)

    judge.triage.side_effect = intervening
    await runtime._run_triage()
    assert not any(j.kind is JobKind.CODING for j in store.jobs.list_jobs(batch.flow_id))


async def test_interrupted_judge_retries_unfinished_batch(store, triage_runtime):
    runtime, batch, judge = triage_runtime
    decide = judge.triage.side_effect
    judge.triage.side_effect = RuntimeError("interrupted")
    await runtime._run_triage()
    assert store.jobs.list_jobs(batch.flow_id) == []
    judge.triage.side_effect = decide
    await runtime._run_triage()
    assert len(store.jobs.list_jobs(batch.flow_id)) == 1


async def test_slow_judge_keeps_settle_available_without_a_second_execution(triage_runtime):
    runtime, _, judge = triage_runtime
    entered, release = asyncio.Event(), asyncio.Event()
    decide = judge.triage.side_effect

    async def slow(context):
        entered.set()
        await release.wait()
        return decide(context)

    judge.triage.side_effect = slow
    runtime._settle_reviews()
    try:
        await asyncio.wait_for(entered.wait(), 1)
        running = runtime._triage_task
        runtime._settle_reviews()
        assert runtime._triage_task is running and not running.done()
    finally:
        release.set()
        await runtime._triage_task
    assert judge.triage.await_count == 1


async def finish_inference(store, subject, reply: str | InferenceFailure):
    job = JobSchedulingService(store.database).assign_job("plain", "token", "epoch", slot="infer")
    assert job and job.assignment_token and job.inference and job.inference.current_task
    authorized = store.assignments.authorize_dispatch(job.id, "plain", "token", "epoch")
    assert authorized and authorized.inference
    task = authorized.inference.current_task
    assert task is not None
    response = InferenceResult(
        **result_header(task.request_id), method="worker.infer",
        job_id=job.id, assignment_token=job.assignment_token,
        output=InferenceReceipt(output=InferenceOutput(request_id=task.request_id, request_digest=task.digest,
            text=reply, adapter_version="codex/v1")) if isinstance(reply, str) else None,
        failure=reply if isinstance(reply, InferenceFailure) else None,
    )
    assert store.assignments.record_assignment_result(
        job.id, "plain", job.assignment_token, "epoch", response,
    ) == "pending"
    await subject.results.apply(job.id)


async def test_review_recomputes_after_pr_push_without_replaying_old_answer(
    store, review_flow, clock, recording_resources, server_runtime,
):
    # A push between inference completion and task creation invalidates the saved context.
    ingest(store, review_flow, feedback(clock))
    batch = claim(store, clock)[0]
    github = RecordingGitHub()
    github.threads = feedback_threads(batch.feedback)
    runtime = server_runtime(github=github, clock=lambda: clock.now)
    subject = runtime.coordinator
    judge = ReviewJudge(JobInference(
        runtime.database, flow_id=review_flow.id, batch_id=batch.id,
    ))
    register_worker(store, "plain", epoch="epoch")
    store.workers.worker_ready("plain", "epoch", InferenceCapability(adapter_version="codex/v1"))

    with pytest.raises(InferencePending) as first:
        await subject.triage(batch, judge)
    old_context = store.reviews.get_batch(batch.id).context
    await finish_inference(store, subject, '{"verdict":"answer","instruction":"Explain old snapshot"}')
    github.pull_request = old_context.pull_request.model_copy(update={"head_sha": "changed"})
    await subject.triage(store.reviews.get_batch(batch.id), judge)
    assert store.reviews.get_batch(batch.id).context is None
    assert github.comments == []

    with pytest.raises(InferencePending) as replacement:
        await subject.triage(store.reviews.get_batch(batch.id), judge)
    assert replacement.value.job_id != first.value.job_id
    fresh = store.reviews.get_batch(batch.id)
    job = store.jobs.get_job(replacement.value.job_id)
    assert job.inference.context_digest == fresh.context.digest != old_context.digest
    assert job.attempt == 0
    assert github.comments == []

    await finish_inference(store, subject, '{"verdict":"answer","instruction":"Explain new snapshot"}')
    await subject.triage(store.reviews.get_batch(batch.id), judge)
    assert github.comments == []
    coding, = [job for job in store.jobs.list_jobs(review_flow.id) if job.kind is JobKind.CODING]
    assert coding.payload["purpose"] == "answer"
    assert coding.payload["instruction"] == "Explain new snapshot"
    assert store.jobs.get_job(first.value.job_id).state is JobState.DONE


async def test_exhausted_inference_recovers_notice_without_a_fourth_attempt(
    store, review_flow, clock, recording_resources, console_runtime, monkeypatch, server_runtime,
):
    ingest(store, review_flow, feedback(clock))
    batch = claim(store, clock)[0]
    runtime = server_runtime(settings={"judge_timeout_seconds": 5}, clock=lambda: clock.now)
    runtime.coordinator.github.threads = feedback_threads(batch.feedback)
    register_worker(store, "plain", epoch="epoch")
    store.workers.worker_ready("plain", "epoch", InferenceCapability(adapter_version="codex/v1"))
    await runtime._run_triage()
    timeout = InferenceFailure(code="execution_timeout")
    for _ in range(2):
        await finish_inference(store, runtime.coordinator, timeout)

    # A crash after the last receipt must recover that receipt, not call the provider again.
    with monkeypatch.context() as patch:
        patch.setattr(InferenceNoticeStore, "append", Mock(side_effect=RuntimeError("database unavailable")))
        with pytest.raises(RuntimeError, match="database unavailable"):
            await finish_inference(store, runtime.coordinator, timeout)
        await runtime._run_triage()
        job, = store.jobs.list_jobs(review_flow.id)
        assert job.attempt == 3 and job.state is JobState.RUNNING
        assert job.result_received_at is not None and job.result_applied_at is None

    runtime = server_runtime(
        github=runtime.coordinator.github,
        settings={"judge_timeout_seconds": 5}, clock=lambda: clock.now,
    )
    await runtime.results.recover_pending_results()
    await runtime.results.recover_pending_results()
    await runtime._run_triage()
    job, = store.jobs.list_jobs(review_flow.id)
    assert job.kind is JobKind.INFERENCE and job.state is JobState.FAILED and job.attempt == 3
    assert store.reviews.get_batch(batch.id).state is BatchState.READY
    assert not runtime.coordinator.github.comments
    with TestClient(create_app(console_runtime)) as client:
        response = client.get(f"/api/flows/{review_flow.id}/inference-notices",
                              headers=console_runtime.issuer.headers())
        assert response.status_code == 200
        notice, = response.json()["items"]
        assert notice["key"] == f"inference-exhausted:{batch.id}"
        assert notice["attempts"] == 3 and notice["last_failure_code"] == "execution_timeout"


async def test_revision_and_batch_transition_commit_together(
    store, review_flow, clock, monkeypatch, recording_resources,
):
    ingest(store, review_flow, feedback(clock))
    batch = claim(store, clock)[0]
    judge = SimpleNamespace(triage=AsyncMock(side_effect=lambda context: judge_decision(
        TriageVerdict(verdict=Verdict.REVISE, confidence=1, instruction="Fix it"), context)))
    subject = coordinator(store, RecordingGitHub())
    subject.github.threads = feedback_threads(batch.feedback)
    advance = ReviewStore.advance

    def interrupt(self, *args):
        advance(self, *args)
        raise RuntimeError("interrupted transaction")

    with monkeypatch.context() as patch:
        patch.setattr(ReviewStore, "advance", interrupt)
        with pytest.raises(RuntimeError, match="interrupted transaction"):
            await subject.triage(batch, judge)
    assert store.jobs.list_jobs(review_flow.id) == []
    assert store.reviews.get_batch(batch.id).job_id is None
    await subject.triage(store.reviews.get_batch(batch.id), judge)
    await subject.triage(store.reviews.get_batch(batch.id), judge)
    assert len(store.jobs.list_jobs(review_flow.id)) == 1


async def test_judge_failure_then_ignore_keeps_cleanup_owner(store, completed_open_initial):
    # A provider failure must not release the checkout of a completed remote execution.
    flow, subject, _github, initial, _result = completed_open_initial
    store.reviews.ingest(flow.id, normalize_webhook("pull_request_review_comment", "review", {}),
        FeedbackUpdate(kind=models.ReviewItemKind.INLINE, github_id=101, author="alice", body="Check",
                       updated_at=store.now()), settle_seconds=0, submit_grace_seconds=0)
    batch = store.reviews.claim_due()[0]
    _github.threads = feedback_threads(batch.feedback)
    before = store.flows.get_flow_execution(flow.id)
    judge = SimpleNamespace(triage=AsyncMock(side_effect=RuntimeError("provider stopped")))
    with pytest.raises(RuntimeError, match="provider stopped"):
        await subject.triage(batch, judge)
    judge.triage.side_effect = lambda context: judge_decision(TriageVerdict(verdict=Verdict.IGNORE), context)
    await subject.triage(store.reviews.get_batch(batch.id), judge)
    assert store.flows.get_flow_execution(flow.id) == before
    await route_merge(store, flow)
    archived = store.flows.get_flow(flow.id)
    assert (archived.state, archived.archive_reason) == (models.FlowState.ARCHIVED, models.ArchiveReason.SUCCEEDED)
    assert store.flows.get_flow_execution(flow.id) == before
    notice = store.jobs.list_jobs(flow.id)[-1]
    assert notice.kind is JobKind.ARCHIVE and notice.assigned_worker_id is None
    assert notice.assignment_token is None
    assert notice.result_payload["terminal"]["type"] == "merge_archive"
    assert JobSchedulingService(store.database).assign_job("worker-a", "archive", "epoch") is None
    stop, = store.stops.pending_for_worker("worker-a")
    assert stop.job_id == initial.arguments.job_id
    assert store.stops.confirm(
        "worker-a", ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned"), "epoch"
    )
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert store.jobs.get_job(notice.id).result_applied_at is None
