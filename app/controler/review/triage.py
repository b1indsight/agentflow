"""Turn a review batch into a durable decision and any requested revision job."""

from pluggy import PluginManager

from app.controler.review.context import build_review_context
from app.domain.models import JobKind, TriageVerdict, Verdict
from app.domain.ports import Judge
from app.domain.review_models import BatchState, ReviewBatch
from app.github import GitHubApp, PullRequest, Repository
from app.persistence.attempts import AttemptStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.jobs import JobStore
from app.persistence.reviews import ReviewStore
from app.plugins import emit_hook


async def triage_review(
    batch: ReviewBatch, judge: Judge, *, database: Database, github: GitHubApp,
    confidence_threshold: float, plugins: PluginManager,
) -> None:
    """Resolve feedback into an answer/revise worker task or a wait/ignore decision."""
    flows = FlowStore(database)
    with flows.locked(batch.flow_id) as locked:
        tx = locked.database
        reviews_tx = ReviewStore(tx)
        flow = locked.flow
        if not reviews_tx.current(batch):
            return
    assert flow is not None and flow.installation_id is not None
    repo = Repository(github.installation(flow.installation_id), flow.repo)
    context = batch.context
    if context is None:
        delivery = AttemptStore(database).get_delivery(flow.id)
        if delivery is None:
            raise ValueError(f"flow {flow.id} has no delivery")
        context = await build_review_context(repo, flow, batch, delivery.required_pr_number)
    with flows.locked(flow.id) as locked:
        tx = locked.database
        reviews_tx = ReviewStore(tx)
        if not reviews_tx.current(batch):
            return
        context = reviews_tx.freeze_context(batch, context)
        reviews_tx.relayed(batch)
    decision = batch.decision or await judge.triage(context)
    if decision.context_digest != context.digest:
        raise ValueError("Judge decision does not match its frozen context")
    verdict = decision.verdict
    if context.limitations or decision.failure:
        verdict = TriageVerdict(verdict=Verdict.WAIT, reason=decision.failure
            or "incomplete-context")
    elif verdict.verdict is Verdict.REVISE and verdict.confidence < confidence_threshold:
        verdict = TriageVerdict(verdict=Verdict.WAIT, confidence=verdict.confidence,
            reason=f"low-confidence: {verdict.reason}"[:2000])
    # Remote reads can outlive close/merge or a changed PR baseline.
    remote = (await PullRequest(repo, context.pr_number).refetch()
              if verdict.verdict in {Verdict.ANSWER, Verdict.REVISE} else None)
    with flows.locked(flow.id) as locked:
        tx = locked.database
        jobs_tx = JobStore(tx)
        reviews_tx = ReviewStore(tx)
        if not reviews_tx.current(batch):
            return
        assert locked.flow is not None
        if remote is not None and (context.pull_request is None or remote.state != "open" or remote.merged
                or remote.head_sha != context.pull_request.head_sha
                or remote.base_sha != context.pull_request.base_sha):
            reviews_tx.invalidate_context(batch, context)
            return
        reviews_tx.record_decision(batch, decision.model_copy(update={"verdict": verdict}))
        if verdict.verdict in {Verdict.ANSWER, Verdict.REVISE}:
            job = jobs_tx.enqueue_job(locked.flow, JobKind.CODING,
                {"pr_number": context.pr_number, "instruction": verdict.instruction,
                 "purpose": "answer" if verdict.verdict is Verdict.ANSWER else "code"})
            reviews_tx.advance(batch.id, job)
        else:
            reviews_tx.complete(batch.id,
                BatchState.COMPLETED if verdict.verdict is Verdict.IGNORE else BatchState.WAITING,
                list(batch.feedback) if verdict.verdict is Verdict.IGNORE else [])
    emit_hook(plugins, "on_review", flow=flow)
