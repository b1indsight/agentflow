"""Fork metadata lives on the inference job, alongside its frozen prompt and result."""

from psycopg.types.json import Jsonb
from pydantic import BaseModel

from app.domain.models import Job, WorkspaceBinding
from app.persistence.database import Repository
from app.persistence.flows import FlowStore


class ForkSource(BaseModel):
    worker_id: str
    binding: WorkspaceBinding
    installation_id: int | None
    base_branch: str
    attempt_id: int


class ForkMetadata(BaseModel):
    source: ForkSource
    base_sha: str
    selectors: list[str]
    created_flow_id: int | None = None
    error: str | None = None


class ForkStore(Repository):
    """Use the existing source job uniqueness fence for one fork per resolved cutoff."""

    def source(self, flow_id: int) -> ForkSource | None:
        flows = FlowStore(self._db)
        flow = flows.get_flow(flow_id)
        execution = flows.get_flow_execution(flow_id)
        if (not flow or flow.history_only or flow.archive_reason is not None
                or execution is None or execution.released_at is not None):
            return None
        return ForkSource(
            worker_id=execution.worker_id, attempt_id=flow.required_attempt_id,
            binding=WorkspaceBinding(repository=flow.repo, flow_id=flow_id,
                                     workspace=execution.workspace, generation=execution.generation),
            installation_id=flow.installation_id, base_branch=flow.base_branch,
        )

    def find(self, caller: int, selector: str, key: str | None = None) -> Job | None:
        """Resolve retries before reading live history, including after new messages arrive."""
        return self._db.one(
            "SELECT * FROM jobs WHERE source_job_id=%s AND kind='inference'"
            " AND (source_key=%s OR payload->'selectors' ? %s)", (caller, key, selector), model=Job,
        )

    def attach(self, job_id: int, caller: int, key: str, metadata: ForkMetadata) -> None:
        self._db.exec(
            "UPDATE jobs SET source_job_id=%s, source_key=%s, payload=%s WHERE id=%s",
            (caller, key, Jsonb(metadata.model_dump(mode="json")), job_id),
        )

    def save(self, job_id: int, metadata: ForkMetadata) -> None:
        self._db.exec("UPDATE jobs SET payload=%s WHERE id=%s",
                      (Jsonb(metadata.model_dump(mode="json")), job_id))
