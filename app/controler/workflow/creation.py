"""Create a Flow and start its first unit of work in one transaction."""


from loguru import logger
from pydantic import ValidationError

from app.contracts.input_images import attach_refs
from app.contracts.protocol.tools import CreateFlow
from app.controler.workflow.attempts import AttemptService
from app.domain.models import CodingBackend, Flow, Job
from app.persistence.activity import AgentInputStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.forks import ForkMetadata, ForkStore


class FlowService:
    def __init__(self, database: Database) -> None:
        self.database = database

    def create_flow(
        self, repo: str, issue_number: int | None, installation_id: int | None,
        *, base_branch: str | None = None, base_sha: str | None = None,
        task_content: str | None = None, images: list[str] | None = None,
        coding_agent: CodingBackend | None = None, coding_model: str | None = None,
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
            flow = flows.insert_flow(repo, issue_number, installation_id, task_content=task_content, base_branch=base_branch)
            if images:
                AgentInputStore(tx).save_images(flow.id, images)
            flow = AttemptService(tx).create_attempt(
                flow, coding_agent=coding_agent, coding_model=coding_model, base_sha=base_sha,
            )
        logger.info("flow {} created (queued) for {}", flow.id, repo)
        return flow

    def complete_fork(self, job: Job, requirements: str) -> None:
        """Create the child and record its ID in the inference settlement transaction."""
        metadata = ForkMetadata.model_validate(job.payload)
        source = metadata.source
        store = ForkStore(self.database)
        try:
            command = CreateFlow(task_content=requirements)
        except ValidationError:
            metadata.error = "invalid_fork_requirements"
        else:
            if store.source(source.binding.flow_id) != source:
                metadata.error = "fork_source_changed"
            else:
                created = self.create_flow(
                    source.binding.repository, None, source.installation_id,
                    base_branch=source.base_branch, base_sha=metadata.base_sha, task_content=command.task_content,
                )
                assert created is not None  # Standalone tasks have no Issue reservation.
                metadata.created_flow_id = created.id
        store.save(job.id, metadata)
