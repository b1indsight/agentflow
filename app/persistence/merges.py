"""PR review snapshots and durable single-writer receipts, independent of Flow delivery."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import uuid4

from psycopg.types.json import Jsonb

from app.contracts.protocol.tools import MergeOutcome
from app.persistence.database import Repository

REVIEW_WINDOW = timedelta(minutes=30)


@dataclass(frozen=True)
class MergeRecord:
    snapshot: str
    flow_id: int
    attempt_id: int
    job_id: int
    assignment: str
    installation_id: int
    repo: str
    repo_id: str
    number: int
    node_id: str
    base_ref: str
    base_sha: str
    head_ref: str
    head_sha: str
    created_at: datetime
    updated_at: datetime
    state: str
    request_id: str | None
    github_request_id: str | None
    response_sha: str | None
    outcome: dict[str, object] | None


class MergeStore(Repository):
    def shared(self, repo: str, branch: str, attempt_id: int) -> bool:
        return self._db.exists(
            "SELECT 1 FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            " WHERE lower(f.repo)=lower(%s) AND a.delivery_branch=%s AND a.id<>%s AND f.state<>'archived'",
            (repo, branch, attempt_id),
        )

    def delivery_merges(self, attempt_id: int) -> list[MergeRecord]:
        return self._db.all(
            "SELECT * FROM pr_merges WHERE attempt_id=%s AND state IN ('sending','unknown','verified')",
            (attempt_id,), model=MergeRecord,
        )

    def prepare(self, *, flow_id: int, attempt_id: int, job_id: int, assignment: str, installation_id: int,
                repo: str, repo_id: str, number: int, node_id: str, base_ref: str, base_sha: str,
                head_ref: str, head_sha: str) -> str:
        snapshot = uuid4().hex
        now = self._db.now()
        self._db.exec("DELETE FROM pr_merges WHERE state='prepared' AND created_at<=%s", (now - REVIEW_WINDOW,))
        self._db.exec(
            "INSERT INTO pr_merges(snapshot,flow_id,attempt_id,job_id,assignment,installation_id,repo,repo_id,"
            "number,node_id,base_ref,base_sha,head_ref,head_sha,created_at,updated_at,state)"
            " VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,'prepared')",
            (snapshot, flow_id, attempt_id, job_id, assignment, installation_id, repo, repo_id, number,
             node_id, base_ref, base_sha, head_ref, head_sha, now, now),
        )
        return snapshot

    def get(self, snapshot: str) -> MergeRecord | None:
        return self._db.one("SELECT * FROM pr_merges WHERE snapshot=%s", (snapshot,), model=MergeRecord)

    def active(self, repo_id: str, number: int) -> MergeRecord | None:
        return self._db.one(
            "SELECT * FROM pr_merges WHERE repo_id=%s AND number=%s AND state IN ('sending','unknown','verified')",
            (repo_id, number), model=MergeRecord,
        )

    def claim(self, record: MergeRecord, request_id: str) -> bool:
        """Serialize competing snapshots before granting the one non-replayable send."""
        self._db.exec("SELECT pg_advisory_xact_lock(hashtext(%s),%s)", (record.repo_id, record.number))
        if self.active(record.repo_id, record.number):
            return False
        return self._db.exec(
            "UPDATE pr_merges SET state='sending',request_id=%s,updated_at=%s"
            " WHERE snapshot=%s AND state='prepared' AND NOT EXISTS"
            " (SELECT 1 FROM pr_merges WHERE request_id=%s)",
            (request_id, self._db.now(), record.snapshot, request_id),
        ) == 1

    def response(self, snapshot: str, request_id: str | None, sha: str | None) -> None:
        self._db.exec(
            "UPDATE pr_merges SET github_request_id=%s,response_sha=%s,updated_at=%s WHERE snapshot=%s",
            (request_id, sha, self._db.now(), snapshot),
        )

    def finish(self, snapshot: str, result: MergeOutcome) -> None:
        state = ("verified" if result.state in {"merged", "already_merged"} else
                 "unknown" if result.state == "unknown" else "rejected")
        self._db.exec(
            "UPDATE pr_merges SET state=%s,outcome=%s,updated_at=%s WHERE snapshot=%s"
            " AND state IN ('sending','unknown')",
            (state, Jsonb(result.model_dump()), self._db.now(), snapshot),
        )
