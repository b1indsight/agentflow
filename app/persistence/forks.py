"""Fork metadata lives on the inference job, alongside its frozen prompt and result."""

from psycopg.types.json import Jsonb
from pydantic import BaseModel

from app.domain.models import Job, WorkspaceBinding
from app.persistence.database import Repository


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
        """Pin the current Attempt and checkout for this short transaction."""
        return self._db.one(
            "SELECT e.worker_id,f.current_attempt_id AS attempt_id,f.installation_id,f.base_branch,"
            " jsonb_build_object('repository',f.repo,'flow_id',f.id,'workspace',e.workspace,"
            " 'generation',e.generation) AS binding"
            " FROM flows f JOIN flow_executions e ON e.flow_id=f.id"
            " WHERE f.id=%s AND NOT f.history_only AND f.archive_reason IS NULL"
            " AND e.released_at IS NULL FOR SHARE OF f,e", (flow_id,), model=ForkSource,
        )

    def find(self, caller: int, selector: str, key: str | None = None) -> Job | None:
        """Resolve retries before reading live history, including after new messages arrive."""
        return self._db.one(
            "SELECT * FROM jobs WHERE source_job_id=%s AND kind='inference'"
            " AND (source_key=%s OR payload->'selectors' ? %s)"
            " ORDER BY (payload->'selectors' ? %s) DESC LIMIT 1 FOR UPDATE",
            (caller, key, selector, selector), model=Job,
        )

    def attach(self, job_id: int, caller: int, key: str, metadata: ForkMetadata) -> None:
        self._db.exec(
            "UPDATE jobs SET source_job_id=%s, source_key=%s, payload=%s WHERE id=%s",
            (caller, key, Jsonb(metadata.model_dump(mode="json")), job_id),
        )

    def save(self, job_id: int, metadata: ForkMetadata) -> None:
        self._db.exec("UPDATE jobs SET payload=%s WHERE id=%s",
                      (Jsonb(metadata.model_dump(mode="json")), job_id))
