"""Render frozen review data as the text of one coding assignment."""
from app.domain.context_models import ReviewContext
from app.domain.jobs import CodingPurpose
from app.domain.review_models import ReviewFeedback

_PROGRESS_INSTRUCTION = (
    "At milestones during coding, briefly tell the user in the conversation what you found, "
    "how far you got, and what you will do next."
)

# 修订轮要 codex 回的结构化产出（--output-schema 对应 models.CodingOutput）
_OUTPUT_INSTRUCTION = (
    "Return JSON with summary, addressed and deferred lists (empty when no feedback is assigned), "
    "and an optional input_request containing any outstanding question."
)


def _format_item(item: ReviewFeedback) -> str:
    if item.kind.value == "inline" and item.diff_hunk:
        # 按内容定位，避开行号漂移（docs/architecture/review-loop.md §B.4）
        return (
            f"- [item_id={item.item_id}, version={item.version}, comment_id={item.github_id}] "
            f"file `{item.path}` "
            f"(at commit {item.original_commit_id}):\n"
            f"```diff\n{item.diff_hunk}\n```\n"
            f"  {item.author} says: {item.body}"
        )
    return (f"- [item_id={item.item_id}, version={item.version}, comment_id={item.github_id}] "
            f"{item.author} says: {item.body}")


_CONTEXT_START = "<agentflow_context>\n<![CDATA[\n"
_CONTEXT_END = "\n]]>\n</agentflow_context>"


def _context_text(text: str) -> str:
    return text.replace("]]>", "]]]]><![CDATA[>")


def _revision_message(context: str, instruction: str) -> str:
    message = _CONTEXT_START + _context_text(context) + _CONTEXT_END
    return message + (f"\n\n# Current request\n{instruction}" if instruction else "")


def build_revision_retry_prompt(status: str, instruction: str) -> str:
    """Continue the original conversation without replaying Judge or repository snapshots."""
    parts = [
        f"Retry status: {status}",
        ("Continue this revision in the existing checkout and PR. Preserve local and remote work "
         "and reconcile any differences before an ordinary push. Do not force-push."),
    ]
    return _revision_message("\n\n".join(parts), instruction)


def build_revision_prompt(
    *, task_content: str, repo: str, pr_number: int, branch: str, base_branch: str, previous_summary: str,
    feedback: list[ReviewFeedback], purpose: CodingPurpose, context: ReviewContext | None, instruction: str,
) -> str:
    """Supply enough frozen context to resume or rebuild a session in the original repo."""
    feedback_text = "\n".join(_format_item(i) for i in feedback) or "(no inline items)"
    parts = [
        f"# Original task\n{task_content}\n",
        (f"# Delivery\n{repo} PR #{pr_number}; branch {branch}; "
        f"base {base_branch}\n"),
        f"# Previous summary\n{previous_summary}\n",
        f"# Review feedback\n{feedback_text}\n",
        ("Rules: This task is answer-only, overriding earlier coding or delivery instructions. "
        "Do not modify code, commit or push. Read the existing repository to answer every question, "
        "with code references in each addressed.note. If a request requires a code change, report "
        "it as deferred; do not upgrade this task to revise. Do not use GitHub API/CLI, post "
        "comments, request review or open a PR. Report exact item/version/comment identities. "
        "Preserve deferred work and ask concrete clarification questions. "
        "Prior conversation may be unavailable."
        if purpose == "answer" else
        "Rules: Use the existing repo, branch and PR. Modify, test, commit and ordinary push "
        "to origin. Use the repo's Git or jj backend and leave a clean tree; for jj leave an "
        "empty working copy at or directly after the pushed bookmark. Do not force push, "
        "reset, open another PR, use GitHub API/CLI, post comments or request review. "
        "Preserve local and remote work; do not rebase "
        "or amend it. If the existing code already satisfies the feedback, explain why and leave "
        "that baseline unchanged. Report exact item/version/comment identities. Preserve deferred work "
        "and ask concrete clarification questions. Prior conversation may be unavailable."),
    ]
    if purpose == "code":
        parts.append(_PROGRESS_INSTRUCTION)
    parts.append(_OUTPUT_INSTRUCTION)
    if context is not None:
        parts.append(f"# Frozen PR context\n{context.model_dump_json()}")
    return _revision_message("\n".join(parts), instruction)
