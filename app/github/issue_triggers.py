"""Read open Issues and the most recent change to their current trigger label."""

from typing import Any

from app.github.errors import translate_errors
from app.github.pagination import Batch, next_cursor
from app.github.repositories import Repository, label_key
from app.github.webhooks import Actor

_CANDIDATES = """
query($owner:String!, $name:String!, $label:String!, $cursor:String) {
  repository(owner:$owner, name:$name) {
    nameWithOwner isArchived
    issues(first:100, after:$cursor, states:[OPEN], labels:[$label]) {
      nodes { number }
      pageInfo { hasNextPage endCursor }
    }
  }
}
"""

_EVIDENCE = """
query($owner:String!, $name:String!, $number:Int!, $before:String) {
  repository(owner:$owner, name:$name) {
    nameWithOwner isArchived
    issue(number:$number) {
      number state updatedAt
      labels(first:100) { nodes { id name } }
      timelineItems(last:100, before:$before, itemTypes:[LABELED_EVENT, UNLABELED_EVENT]) {
        pageInfo { hasPreviousPage startCursor }
        nodes {
          __typename
          ... on LabeledEvent { label { id } actor { __typename login } }
          ... on UnlabeledEvent { label { id } }
        }
      }
    }
  }
}
"""


async def _read(repo: Repository, query: str, **variables: Any) -> dict[str, Any]:
    client = repo.installation._client(auto_retry=False)
    data = await client.async_graphql(query, {"owner": repo.owner, "name": repo.name, **variables})
    if data.get("errors"):
        raise ValueError("partial issue trigger response")
    result = data["repository"]
    if result["nameWithOwner"] != repo.full_name or result["isArchived"] is not False:
        raise ValueError("repository changed during discovery")
    return result


async def open_labeled_issues(repo: Repository, label: str, cursor: str | None) -> Batch[int]:
    """The Issue connection excludes pull requests, even if they share the label."""
    with translate_errors("open_labeled_issues"):
        issues = (await _read(repo, _CANDIDATES, label=label, cursor=cursor))["issues"]
        return Batch[int](items=tuple(item["number"] for item in issues["nodes"]),
                          next_cursor=next_cursor(issues, cursor))


async def latest_label_actor(repo: Repository, number: int, label: str) -> Actor | None:
    """Never fall back to an older authorized actor after removal, re-addition or deletion."""
    before = None
    revision = None
    with translate_errors("issue_label_history"):
        while True:
            issue = (await _read(repo, _EVIDENCE, number=number, before=before))["issue"]
            if not issue or issue["number"] != number or issue["state"] != "OPEN":
                return None
            current = next((item["id"] for item in issue["labels"]["nodes"]
                            if label_key(item["name"]) == label_key(label)), None)
            if not current or not issue["updatedAt"]:
                return None
            if before and revision != (current, issue["updatedAt"]):
                return None
            revision = current, issue["updatedAt"]
            timeline = issue["timelineItems"]
            for change in reversed(timeline["nodes"]):
                if change["label"]["id"] != current:
                    continue
                if change["__typename"] != "LabeledEvent":
                    return None
                actor = change["actor"]
                if not actor or actor["__typename"] != "User" or not actor["login"]:
                    return None
                return Actor(actor["login"], False)
            info = timeline["pageInfo"]
            if not info["hasPreviousPage"]:
                return None
            cursor = info["startCursor"]
            if not cursor or cursor == before:
                raise ValueError("invalid label history cursor")
            before = cursor
