"""Read failures from the current head of a tracked pull request."""

from dataclasses import dataclass

from app.github.errors import translate_errors
from app.github.models.pull_requests import PullRequest
from app.github.pagination import next_cursor

_CHECKS = """
query($owner:String!,$name:String!,$number:Int!,$cursor:String){
  repository(owner:$owner,name:$name){pullRequest(number:$number){
    state headRefName headRepository{nameWithOwner}
    headRef{target{... on Commit{oid statusCheckRollup{state
      contexts(first:100,after:$cursor){
        nodes{
          ... on CheckRun{id status conclusion}
          ... on StatusContext{id state}
        }
        pageInfo{hasNextPage endCursor}
      }
    }}}}
  }}
}
"""


FAILED_CONCLUSIONS = {"FAILURE", "CANCELLED", "TIMED_OUT", "STARTUP_FAILURE", "ACTION_REQUIRED"}
FAILED_STATUSES = {"FAILURE", "ERROR"}


@dataclass(frozen=True)
class CheckSnapshot:
    head: str
    failures: list[str]


def failed_check(status: str | None, conclusion: str | None) -> bool:
    """A webhook action and a GraphQL run status both identify completion."""
    return (status or "").upper() == "COMPLETED" and (conclusion or "").upper() in FAILED_CONCLUSIONS


def failed_status(state: str | None) -> bool:
    return (state or "").upper() in FAILED_STATUSES


async def failed_check_ids(pr: PullRequest, branch: str) -> tuple[str, list[str]] | None:
    """Read current check runs and legacy statuses, discarding a scan if the PR head moves."""
    repo = pr.repository
    client = repo.installation._client(auto_retry=False)
    cursor: str | None = None
    head: str | None = None
    failures = []
    with translate_errors("pr_checks"):
        while True:
            data = await client.async_graphql(_CHECKS, {
                "owner": repo.owner, "name": repo.name, "number": pr.number, "cursor": cursor,
            })
            if data.get("errors"):
                raise ValueError("partial check response")
            remote = data["repository"]["pullRequest"]
            if (remote["state"] != "OPEN" or remote["headRefName"] != branch
                    or (remote["headRepository"] or {}).get("nameWithOwner") != repo.full_name
                    or not remote["headRef"]):
                return None
            commit = remote["headRef"]["target"]
            if head is not None and head != commit["oid"]:
                return None
            head = commit["oid"]
            rollup = commit["statusCheckRollup"]
            if rollup is None or rollup["state"] == "SUCCESS":
                return None
            contexts = rollup["contexts"]
            for item in contexts["nodes"]:
                if failed_check(item.get("status"), item.get("conclusion")) or failed_status(item.get("state")):
                    failures.append(item["id"])
            cursor = next_cursor(contexts, cursor)
            if cursor is None:
                return head, failures
