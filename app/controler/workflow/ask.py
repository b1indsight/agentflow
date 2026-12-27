"""Asynchronous access to the shared Ask queue for callers that need a model answer."""

from app.contracts.protocol.ask import StoredInferenceResult
from app.controler.tasks import database_work
from app.domain.inference_models import (
    InferenceError,
    InferenceFailure,
    InferenceOutput,
    InferenceTask,
)
from app.domain.models import JobState
from app.persistence.database import Database
from app.persistence.jobs import JobStore


class JobPending(Exception):
    """The durable call is queued/running; the caller can resume on its next sweep."""

    def __init__(self, job_id: int) -> None:
        super().__init__(f"Job {job_id} is pending")
        self.job_id = job_id


class AskJobs:
    """One caller's durable inference boundary, optionally attributed to a review batch.

    Repeating ask with the same logical request returns its saved result. Review callers
    resume by batch identity, so rebuilding a prompt cannot reset an active job's budget.
    Batch scans yield on pending work. A tool call can await the committed result.
    """

    def __init__(self, database: Database, *,
                 flow_id: int | None = None, batch_id: int | None = None, initial_id: int | None = None) -> None:
        self.jobs = JobStore(database)
        self.flow_id, self.batch_id = flow_id, batch_id
        self.initial_id = initial_id

    async def ask(self, task: InferenceTask, *, wait: bool = False) -> InferenceOutput:
        job = await database_work(
            self.jobs.enqueue_ask, task, flow_id=self.flow_id, batch_id=self.batch_id, initial_id=self.initial_id,
            validation="review" if self.batch_id is not None else "text",
        )
        if wait and job.state in (JobState.QUEUED, JobState.RUNNING):
            job = await self.jobs.wait_for_job(job)
        state = job.inference
        assert state is not None
        if job.state in {JobState.QUEUED, JobState.RUNNING}:
            raise JobPending(job.id)
        if job.state is JobState.FAILED:
            summary = state.summary
            if summary is None:
                raise InferenceError(InferenceFailure(code="cancelled"))
            await database_work(self.jobs.consume_failure, job.id)
            raise InferenceError(
                InferenceFailure(code=summary.last_failure_code), backend=summary.backend,
            )
        result = StoredInferenceResult.model_validate(job.result_payload)
        assert result.output is not None
        return result.output
