"""Create a Flow and start its first unit of work in one transaction."""


from loguru import logger

from app.contracts.input_images import attach_refs
from app.contracts.turn import TurnContext
from app.controler.workflow.attempts import AttemptService
from app.domain.models import CodingBackend, Flow, FlowPriority
from app.persistence.activity import AgentInputStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.webhooks import WebhookStore


class FlowService:
    def __init__(self, database: Database) -> None:
        self.database = database

    def recover_missing_issue(self, repo: str, number: int, installation_id: int) -> Flow | None:
        """Recheck history under the same reservation as webhook and operator creation."""
        with self.database.transaction() as tx:
            tx.serialize_issue(repo, number)
            if FlowStore(tx).tracked_issues(repo, (number,)) or WebhookStore(tx).has_outstanding(repo, number):
                return None
            return FlowService(tx).create_flow(repo, number, installation_id)

    def create_flow(
        self, repo: str, issue_number: int | None, installation_id: int | None,
        *, turn: TurnContext | None = None, base_branch: str | None = None, base_sha: str | None = None,
        depends_on: list[int] | None = None, priority: FlowPriority | None = None,
        task_content: str | None = None, images: list[str] | None = None,
        coding_agent: CodingBackend | None = None, coding_model: str | None = None,
    ) -> Flow | None:
        """Reserve the Issue, persist the input, and start its first Attempt atomically."""
        with self.database.transaction() as tx:
            flows = FlowStore(tx)
            if depends_on:
                tx.lock_start_graph(repo, installation_id, exclusive=False)
            tx.serialize_issue(repo, issue_number)
            if flows.get_active_flow(repo, issue_number):
                logger.info("flow already active for {}#{}", repo, issue_number)
                return None
            if images:
                assert task_content is not None
                task_content = attach_refs(task_content, images)
            flow = flows.insert_flow(
                repo, issue_number, installation_id, task_content=task_content,
                base_branch=base_branch, depends_on=depends_on, priority=priority,
            )
            if images:
                AgentInputStore(tx).save_images(flow.id, images)
            flow = AttemptService(tx).create_attempt(
                flow, turn=turn, coding_agent=coding_agent, coding_model=coding_model, base_sha=base_sha,
            )
        logger.bind(trace_id=flow.trace_id, flow_id=flow.id, attempt_id=flow.required_attempt_id,
                    job_id=None).info("flow {} created (queued) for {}", flow.id, repo)
        return flow
