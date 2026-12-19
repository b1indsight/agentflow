"""Read a PR and its destination together and submit a single head-pinned merge."""

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict

from app.github.errors import translate_errors
from app.github.pagination import next_cursor
from app.github.repositories import Repository

_FIELDS = """
  id number title url state isDraft mergeable mergeStateStatus mergedAt mergeCommit{oid}
  baseRefName baseRefOid headRefName headRefOid headRepository{id nameWithOwner}
  headRef{target{oid ... on Commit{statusCheckRollup{state}}}}
"""
_REPO = """
  id nameWithOwner isArchived defaultBranchRef{name}
  mergeCommitAllowed squashMergeAllowed rebaseMergeAllowed
  destination:ref(qualifiedName:$destination){name target{oid}}
"""
_LIST = """
query($owner:String!,$name:String!,$destination:String!,$branch:String!,$cursor:String){
  repository(owner:$owner,name:$name){
""" + _REPO + """
    pullRequests(first:20,after:$cursor,states:[OPEN],baseRefName:$branch){
      pageInfo{hasNextPage endCursor}
      nodes{
""" + _FIELDS + """
      }
    }
  }
}
"""
_DETAIL = """
query($owner:String!,$name:String!,$destination:String!,$number:Int!){
  repository(owner:$owner,name:$name){
""" + _REPO + """
    pullRequest(number:$number){
""" + _FIELDS + """
    }
  }
}
"""


class IncomingPR(BaseModel):
    """GitHub observations only. The caller decides whether this version is authorized."""

    model_config = ConfigDict(strict=True)
    repo_id: str
    node_id: str
    number: int
    title: str
    url: str
    base_ref: str
    base_sha: str
    head_ref: str
    head_sha: str
    state: str
    draft: bool
    checks: str
    mergeability: str
    merged_at: str | None
    merge_sha: str | None


type Method = Literal["merge", "squash", "rebase"]


class Destination(BaseModel):
    method: Method | None
    repo_id: str
    default: str
    target_sha: str | None
    pulls: list[IncomingPR]
    next_cursor: str | None


def _read_pr(node: dict[str, Any], repo: dict[str, Any]) -> IncomingPR | None:
    source = node["headRepository"]
    if not source or source["id"] != repo["id"] or source["nameWithOwner"] != repo["nameWithOwner"]:
        return None
    checks = "UNKNOWN"
    if node["headRef"]:
        target = node["headRef"]["target"]
        if target["oid"] == node["headRefOid"]:
            rollup = target["statusCheckRollup"]
            checks = "NONE" if rollup is None else rollup["state"]
    if node["mergedAt"]:
        datetime.fromisoformat(node["mergedAt"])
    return IncomingPR(
        repo_id=repo["id"], node_id=node["id"], number=node["number"], title=node["title"], url=node["url"],
        state=node["state"], draft=node["isDraft"], checks=checks,
        mergeability=node["mergeStateStatus"] if node["mergeable"] == "MERGEABLE" else node["mergeable"],
        base_ref=node["baseRefName"], base_sha=node["baseRefOid"],
        head_ref=node["headRefName"], head_sha=node["headRefOid"], merged_at=node["mergedAt"],
        merge_sha=node["mergeCommit"]["oid"] if node["mergeCommit"] else None,
    )


async def incoming(repo: Repository, branch: str, *, number: int | None = None,
                   cursor: str | None = None) -> Destination:
    """Bind default branch, exact destination, source and check rollup to the same read."""
    variables: dict[str, Any] = {"owner": repo.owner, "name": repo.name, "destination": f"refs/heads/{branch}"}
    if number is None:
        variables.update(branch=branch, cursor=cursor)
    else:
        variables.update(number=number)
    with translate_errors("incoming_pull_requests"):
        client = repo.installation._client(auto_retry=False)
        data = await client.async_graphql(_LIST if number is None else _DETAIL, variables)
        remote = data["repository"]
        if data.get("errors") or remote["nameWithOwner"] != repo.full_name or remote["isArchived"] is not False:
            raise ValueError("repository unavailable")
        ref = remote["destination"]
        if number is None:
            page = remote["pullRequests"]
            nodes = page["nodes"]
            after = next_cursor(page, cursor)
        else:
            nodes = [remote["pullRequest"]]
            after = None
        method: Method | None = (
            "merge" if remote["mergeCommitAllowed"] is True else
            "squash" if remote["squashMergeAllowed"] is True else
            "rebase" if remote["rebaseMergeAllowed"] is True else None
        )
        return Destination(
            method=method,
            repo_id=remote["id"], default=remote["defaultBranchRef"]["name"],
            target_sha=ref["target"]["oid"] if ref and ref["name"] == branch else None,
            pulls=[pr for node in nodes if node and (pr := _read_pr(node, remote)) is not None],
            next_cursor=after,
        )


async def merge(repo: Repository, number: int, head: str, method: Method) -> tuple[str, str | None]:
    """The REST API conditions on the head only. Always verify the actual destination afterwards."""
    with translate_errors("merge_pull_request"):
        client = repo.installation._client(auto_retry=False)
        response = await client.rest.pulls.async_merge(repo.owner, repo.name, number, sha=head, merge_method=method)
        raw = response.raw_response
        body = raw.json()
        if raw.status_code != 200 or body["merged"] is not True or not isinstance(body["sha"], str):
            raise ValueError("missing merge evidence")
        return body["sha"], raw.headers.get("X-GitHub-Request-Id")
