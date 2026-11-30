"""Read failures from the current head of a tracked pull request."""

from dataclasses import dataclass

from app.github.errors import translate_errors
from app.github.pagination import next_cursor
from app.github.pull_requests import PullRequest

_CHECKS = """
query($owner:String!,$name:String!,$number:Int!,$cursor:String){
  repository(owner:$owner,name:$name){pullRequest(number:$number){
    state headRefName headRepository{nameWithOwner}
    headRef{target{... on Commit{oid statusCheckRollup{state
      contexts(first:100,after:$cursor){
        nodes{
          ... on CheckRun{id name status conclusion permalink title summary}
          ... on StatusContext{id context state targetUrl description}
        }
        pageInfo{hasNextPage endCursor}
      }
    }}}}
  }}
}
"""


@dataclass(frozen=True)
class FailedCheck:
    id: str
    name: str
    result: str
    url: str | None
    detail: str | None


async def failed_checks(pr: PullRequest, branch: str) -> tuple[str, list[FailedCheck]] | None:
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
                if item.get("status") == "COMPLETED" and item.get("conclusion") in {
                    "FAILURE", "TIMED_OUT", "STARTUP_FAILURE", "ACTION_REQUIRED",
                }:
                    detail = "\n".join(filter(None, (item["title"], item["summary"])))
                    failures.append(FailedCheck(item["id"], item["name"], item["conclusion"],
                                                item["permalink"], detail))
                elif item.get("state") in {"FAILURE", "ERROR"}:
                    failures.append(FailedCheck(item["id"], item["context"], item["state"],
                                                item["targetUrl"], item["description"]))
            cursor = next_cursor(contexts, cursor)
            if cursor is None:
                return head, failures
