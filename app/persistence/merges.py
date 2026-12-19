"""One durable send per repository and PR. Never consulted during delivery."""

from dataclasses import astuple, dataclass

from app.persistence.database import Repository


@dataclass(frozen=True)
class MergeWrite:
    repo_id: str
    number: int
    request_id: str
    attempt_id: int
    node_id: str
    base_ref: str
    base_sha: str
    head_sha: str
    response_sha: str | None = None


class MergeStore(Repository):
    def shared(self, repo: str, branch: str, attempt_id: int) -> bool:
        return self._db.exists(
            "SELECT 1 FROM flows f JOIN attempts a ON a.id=f.current_attempt_id"
            " WHERE lower(f.repo)=lower(%s) AND a.delivery_branch=%s AND a.id<>%s AND f.state<>'archived'",
            (repo, branch, attempt_id),
        )

    def get(self, repo_id: str, number: int) -> MergeWrite | None:
        return self._db.one(
            "SELECT * FROM pr_merge_writes WHERE repo_id=%s AND number=%s", (repo_id, number), model=MergeWrite,
        )

    def claim(self, write: MergeWrite) -> bool:
        """Commit before the PUT. A crash or timeout must never enable a second send."""
        return self._db.exec(
            "INSERT INTO pr_merge_writes(repo_id,number,request_id,attempt_id,node_id,base_ref,base_sha,"
            "head_sha,response_sha) VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
            astuple(write),
        ) == 1

    def rejected(self, request_id: str) -> None:
        self._db.exec("DELETE FROM pr_merge_writes WHERE request_id=%s", (request_id,))

    def response(self, request_id: str, sha: str) -> None:
        self._db.exec("UPDATE pr_merge_writes SET response_sha=%s WHERE request_id=%s", (sha, request_id))
