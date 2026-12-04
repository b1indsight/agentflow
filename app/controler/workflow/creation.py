"""Create a Flow and start its first unit of work in one transaction."""

from collections.abc import Callable

from loguru import logger

from app.contracts.input_images import attach_refs
from app.domain.models import CodingBackend, Flow, JobKind
from app.persistence.agent_inputs import AgentInputStore
from app.persistence.attempts import AttemptStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.jobs import JobStore


class FlowService:
    def __init__(self, database: Database, *, jobs_available: Callable[[], None] | None = None) -> None:
        self.database = database
        self.jobs_available = jobs_available

    def create_flow(
        self, repo: str, issue_number: int | None, installation_id: int | None,
        *, task_content: str | None = None, images: list[str] | None = None,
        coding_agent: CodingBackend | None = None,
    ) -> Flow | None:
        """Reserve the Issue, persist the input, and start its first Attempt atomically."""
        with self.database.transaction() as tx:
            flows = FlowStore(tx)
            tx.serialize_issue(repo, issue_number)
            if flows.get_active_flow(repo, issue_number):
                logger.info("flow already active for {}#{}", repo, issue_number)
                return None
            if images:
                assert task_content is not None
                task_content = attach_refs(task_content, images)
            flow = flows.insert_flow(repo, issue_number, installation_id, task_content=task_content)
            if images:
                AgentInputStore(tx).save_images(flow.id, images)
            flow = AttemptService(tx).create_attempt(flow, coding_agent=coding_agent)
        if self.jobs_available is not None:
            self.jobs_available()
        logger.info("flow {} created (queued) for {}", flow.id, repo)
        return flow


class AttemptService:
    def __init__(self, tx: Database) -> None:
        self.tx = tx
        self.attempts = AttemptStore(tx)
        self.flows = FlowStore(tx)
        self.jobs = JobStore(tx)

    def create_attempt(self, flow: Flow, *, coding_agent: CodingBackend | None = None) -> Flow:
        """Select a new Attempt, enqueue its INITIAL job and return the updated Flow."""
        started_at = flow.created_at if flow.current_attempt_id is None else self.tx.now()
        attempt = self.attempts.create(flow.id, coding_agent=coding_agent, created_at=started_at)
        flow = self.flows.select_attempt(flow, attempt)
        payload = {"issue_number": flow.issue_number} if flow.issue_number is not None else None
        self.jobs.enqueue_job(flow, JobKind.INITIAL, payload)
        return flow
