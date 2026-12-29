"""Asynchronous access to the shared Ask queue for callers that need a model answer."""

import psycopg

from app.contracts.protocol.execution import AskTask
from app.controler.tasks import database_work
from app.domain.ask import (
    AskError,
    AskFailure,
    StandaloneAskInput,
    StandaloneAskOutput,
)
from app.domain.models import Job, JobState
from app.persistence.database import Database
from app.persistence.jobs import JobStore


class JobPending(Exception):
    """The durable call is queued/running; the caller can resume on its next sweep."""

    def __init__(self, job_id: int) -> None:
        super().__init__(f"Job {job_id} is pending")
        self.job_id = job_id


class AskJobs:
    """Submit and resolve standalone Ask jobs, optionally attributed to a review batch.

    Repeating ask with the same logical request returns its saved result. Review callers
    resume by batch identity, so rebuilding a prompt cannot reset an active job's budget.
    Batch scans yield on pending work. A tool call can await the committed result.
    """

    def __init__(self, database: Database, *,
                 flow_id: int | None = None, batch_id: int | None = None) -> None:
        self.jobs = JobStore(database)
        self.flow_id, self.batch_id = flow_id, batch_id

    async def ask(
        self, task: StandaloneAskInput, *, wait: bool = False, initial: Job | None = None,
    ) -> StandaloneAskOutput:
        job = await database_work(
            self.jobs.enqueue_ask, AskTask(input=task), flow_id=self.flow_id, batch_id=self.batch_id, initial=initial,
            validation="review" if self.batch_id is not None else "text",
        )
        return await self._answer(job, wait=wait)

    async def retry_placement(self, initial: Job) -> StandaloneAskOutput | None:
        """Resume a frozen placement retry, or defer it until the provider's cooldown expires."""
        job = await database_work(self.jobs.retry_placement, initial)
        return None if job is None else await self._answer(job, wait=False)

    async def _answer(self, job: Job, *, wait: bool) -> StandaloneAskOutput:
        try:
            job = await self.resolve(job, wait=wait)
        except psycopg.Error as exc:
            raise AskError(AskFailure(code="connection_closed")) from exc
        state = job.budget
        assert state is not None
        if job.state is JobState.FAILED:
            summary = state.summary
            if summary is None:
                raise AskError(AskFailure(code="cancelled"))
            raise AskError(
                AskFailure(code=summary.last_failure_code), backend=summary.backend, settled=True,
            )
        result = self.jobs.read_answer(job)
        assert isinstance(result, StandaloneAskOutput)
        return result

    async def resolve(self, job: Job, *, wait: bool) -> Job:
        """Resolve a queued Ask for a polling caller or a waiting tool."""
        if wait and job.state in (JobState.QUEUED, JobState.RUNNING):
            job = await self.jobs.wait_for_job(job)
        if job.state in (JobState.QUEUED, JobState.RUNNING):
            raise JobPending(job.id)
        if job.state is JobState.FAILED and not job.failure_consumed:
            await database_work(self.jobs.consume_failure, job.id)
        return job
