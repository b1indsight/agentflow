"""GitHub webhook wire boundary. Only the audit store needs the original document."""

from dataclasses import field
from datetime import datetime

from pydantic import ConfigDict
from pydantic.dataclasses import dataclass

from app.github.console import ConsoleObservation, console_observation
from app.github.models.checks import failed_check, failed_status
from app.github.models.comments import Comment, InlineComment
from app.github.text import MarkdownText

_STRICT = ConfigDict(strict=True)


@dataclass(frozen=True, config=_STRICT)
class Audit:
    delivery_id: str
    event_type: str
    payload: dict = field(repr=False)


@dataclass(frozen=True, config=_STRICT)
class Actor:
    login: str
    bot: bool

    def automated(self, app_login: str) -> bool:
        return self.bot or self.login.casefold() == app_login.casefold()


def _actor(user: dict) -> Actor:
    return Actor(user.get("login") or "", user.get("type") == "Bot")


@dataclass(frozen=True, config=_STRICT)
class PullChange:
    number: int | None
    merged: bool | None
    merged_at: str | datetime | None
    merge_commit_sha: str | None


@dataclass(frozen=True, config=_STRICT)
class IssueChange:
    number: int
    label: str | None


@dataclass(frozen=True, config=_STRICT)
class Feedback:
    number: int | None
    on_pr: bool
    comment: Comment
    previous_body: MarkdownText | None
    stop_requested: bool = False


def after_issue_cutoff(created: datetime | None, cutoff: datetime | None) -> bool:
    """A resumed Attempt requires positive evidence that an Issue comment belongs to this round."""
    return cutoff is None or (created is not None and created >= cutoff)


@dataclass(frozen=True, config=_STRICT)
class Check:
    sha: str | None
    failed: bool


@dataclass(frozen=True, config=_STRICT)
class Push:
    default_branch_updated: bool


@dataclass(frozen=True, config=_STRICT)
class Other:
    """No workflow action. Audit and console consumers may still apply."""


type EventFact = PullChange | IssueChange | Feedback | Check | Push | Other


@dataclass(frozen=True, config=_STRICT)
class GitHubEvent:
    audit: Audit
    repo: str | None
    installation_id: int | None
    sender: Actor
    action: str
    fact: EventFact
    console: ConsoleObservation | None

    @property
    def repository(self) -> str:
        if not self.repo:
            raise ValueError("missing repository")
        return self.repo


def normalize_webhook(event_type: str, delivery_id: str, payload: dict) -> GitHubEvent:
    """Decode once after claiming the receipt, without granting authority to snapshots."""
    repository = payload.get("repository") or {}
    repo = repository.get("full_name")
    action = payload.get("action") or ""
    if event_type.startswith("pull_request"):
        issue = payload.get("pull_request") or {}
    elif event_type in {"issues", "issue_comment"}:
        issue = payload.get("issue") or {}
    else:
        issue = payload.get("issue") or payload.get("pull_request") or {}
    number = issue.get("number")
    on_pr = event_type.startswith("pull_request") or "pull_request" in issue
    check = payload.get("check_suite" if event_type == "check_suite" else "check_run") or {}
    sha = check.get("head_sha") or payload.get("sha")
    sender = _actor(payload.get("sender") or {})
    target = issue
    fact: EventFact
    match event_type:
        case "pull_request":
            fact = PullChange(number, issue.get("merged"), issue.get("merged_at"), issue.get("merge_commit_sha"))
        case "issues":
            fact = IssueChange(issue["number"], (payload.get("label") or {}).get("name"))
        case "issue_comment" | "pull_request_review_comment" | "pull_request_review":
            review = event_type == "pull_request_review"
            target = payload.get("review" if review else "comment") or {}
            model = InlineComment if event_type == "pull_request_review_comment" else Comment
            fallback = target.get("submitted_at" if review else "created_at") if action in {"created", "submitted"} else None
            comment = model.from_rest(target, fallback)
            fact = Feedback(
                number, on_pr, comment,
                ((payload.get("changes") or {}).get("body") or {}).get("from"),
                stop_requested=(target.get("body") or "").strip() == "/flow stop",
            )
        case "check_run":
            target = check
            fact = Check(check.get("head_sha"), failed_check(action, check.get("conclusion")))
        case "status":
            target = payload
            fact = Check(payload.get("sha"), failed_status(payload.get("state")))
        case "push":
            fact = Push(not payload.get("deleted") and payload.get("ref") == f"refs/heads/{repository['default_branch']}")
        case _:
            fact = Other()
    console = None
    if isinstance(repo, str):
        console = console_observation(
            repo, event_type, action, target, number, on_pr, sha, check.get("pull_requests", []), sender.login,
            {key: payload.get(key) or {} for key in ("label", "assignee", "requested_reviewer", "requested_team")},
            fact.comment if isinstance(fact, Feedback) else None,
        )
    return GitHubEvent(Audit(delivery_id, event_type, payload), repo, (payload.get("installation") or {}).get("id"),
                       sender, action, fact, console)
