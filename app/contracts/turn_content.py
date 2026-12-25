"""Render frozen review data as the text of one coding assignment."""
import re

from app.contracts.protocol.execution import CodingResult
from app.domain.context_models import ReviewContext
from app.domain.jobs import CodingPurpose
from app.domain.review_models import ReviewFeedback

_PUBLIC_STAGES = {
    "baseline", "binding", "bootstrap", "branch", "commit", "delivery", "discovery",
    "execution", "push", "result", "session", "workspace",
}
# Only fixed Worker diagnostics (or the strictly numeric timeout) belong in chat or retry prompts.
_PUBLIC_DETAILS = {
    "completion tool required",
    "finish or open_pr required",
    "finish conflicts with open_pr",
    "unregistered workspace unexpectedly exists", "repository has uncommitted changes",
    "coding workspace changed",
    "original coding session is unavailable", "invalid coding output", "Amp execution output exceeded byte limit",
    "Codex execution output exceeded byte limit", "Agy execution output exceeded byte limit",
}


def _push_failure_hint(detail: str) -> str:
    # Branch names, URLs and command output must stay out of public messages.
    if detail == "local commit does not match the remote branch":
        return "本地提交与远程分支的最新提交不一致。请核对推送目标和两端的提交记录。"
    if re.fullmatch(r"remote branch .+ is missing", detail):
        return "远程仓库中未找到目标分支。请检查分支名，并确认已推送到该仓库。"
    if re.fullmatch(r"remote branch .+ is missing or ambiguous", detail):
        return "无法唯一确定远程分支。请核对远程分支名。"
    if re.fullmatch(r"remote-ref query failed with exit -?[0-9]+", detail):
        return "查询远程分支失败。请检查网络连接、远程仓库地址和读取权限。"
    if re.fullmatch(r"(git|jj) command timed out after [0-9.]+s", detail):
        return "校验命令超时。请检查网络连接和远程仓库的可用性。"
    if detail in {
        "remote URL must not contain embedded credentials", "file remote must be local",
        "remote must use HTTPS or a local path", "configured remote changed during CodingAgent execution",
    } or re.fullmatch(r"jj remote .+ is not configured", detail):
        return "远程仓库配置未通过校验。请核对推送地址，使用不含凭据的 HTTPS 地址或本地路径。"
    return "无法确认本地提交是否已推送到目标分支。请查看任务错误详情并核对远程分支。"


def coding_failure_status(result: CodingResult) -> str:
    """Describe a coding outcome without copying command stderr, URLs or native final messages."""
    status = f"运行退出码 {result.exit_code}。"
    stage, detail = result.failure_stage, result.failure_detail or ""
    if stage == "push":
        return f"推送校验失败（push，退出码 {result.exit_code}）。{_push_failure_hint(detail)}"
    if stage is None or stage not in _PUBLIC_STAGES:
        return status
    if detail in _PUBLIC_DETAILS or re.fullmatch(
        r"(?:Amp|Codex|Agy): no new stdout/stderr for [0-9]{1,6}(?:\.[0-9]{1,6})?s; execution timed out", detail,
    ):
        return f"{status}{stage}: {detail}"
    return status + stage


INITIAL_START = "# VCS guidance\n"
TASK_SEPARATOR = "\n\n# Task\n"
PROGRESS_INSTRUCTION = (
    "At milestones during coding, briefly tell the user in the conversation what you found, "
    "how far you got, and what you will do next."
)

# 修订轮要 codex 回的结构化产出（--output-schema 对应 models.CodingOutput）
OUTPUT_INSTRUCTION = (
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


def render_turn_message(context: str, instruction: str) -> str:
    """Keep frozen context foldable and a new instruction visible in conversation history."""
    message = _CONTEXT_START + _context_text(context) + _CONTEXT_END
    return message + (f"\n\n# Current request\n{instruction}" if instruction else "")


def build_revision_retry_prompt(status: str, previous_task: str) -> str:
    """Resume the previously dispatched task without consuming new browser requests."""
    parts = [
        f"Retry status: {status}",
        ("Inspect the existing checkout and remote PR first. The previous task may already be partly "
         "or fully delivered. Complete only outstanding work; do not repeat completed changes."),
        f"# Previous task (check what has already been completed)\n{previous_task}",
    ]
    return render_turn_message("\n\n".join(parts), "")


def build_revision_prompt(
    *, task_content: str | None, repo: str, pr_number: int, branch: str, base_branch: str, previous_summary: str,
    feedback: list[ReviewFeedback], purpose: CodingPurpose, context: ReviewContext | None, instruction: str,
) -> str:
    """Keep the original task in review prompts and omit it for in-session replies."""
    feedback_text = "\n".join(_format_item(i) for i in feedback) or "(no inline items)"
    parts = [
        *([f"# Original task\n{task_content}\n"] if task_content is not None else []),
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
        parts.append(PROGRESS_INSTRUCTION)
    parts.append(OUTPUT_INSTRUCTION)
    if context is not None:
        parts.append(f"# Frozen PR context\n{context.visible().model_dump_json()}")
    return render_turn_message("\n".join(parts), instruction)


def revision_markdown_parts(prompt: str) -> list[tuple[str, range | list[int]]]:
    """Return each rendered Markdown document and its character positions in the native prompt."""
    if not prompt.startswith(_CONTEXT_START):
        return [(prompt, range(len(prompt)))]
    context, end, request = prompt[len(_CONTEXT_START):].partition(_CONTEXT_END)
    if not end:
        return [(prompt, range(len(prompt)))]
    # A quoted ]]> spans two CDATA nodes. Drop the intervening XML, not its literal characters.
    parts = context.split("]]]]><![CDATA[>")
    positions: list[int] = []
    offset = len(_CONTEXT_START)
    for index, part in enumerate(parts):
        if index:
            positions.extend((offset, offset + 1, offset + len("]]]]><![CDATA[")))
            offset += len("]]]]><![CDATA[>")
        positions.extend(range(offset, offset + len(part)))
        offset += len(part)
    return [("]]>".join(parts), positions), (request, range(len(prompt) - len(request), len(prompt)))]


def add_backend_instructions(prompt: str, extra: str) -> str:
    """Keep backend-specific instructions before the initial task or revision request."""
    if prompt.startswith(INITIAL_START):
        guidance, separator, task = prompt.partition(TASK_SEPARATOR)
        if separator:
            return guidance + extra + separator + task
    if prompt.startswith(_CONTEXT_START):
        context, end, request = prompt.partition(_CONTEXT_END)
        if end:
            return context + _context_text(extra) + end + request
    return prompt + extra


def history_text(value: str, limit: int, *, user_message: bool) -> str:
    """Bound native history fields, reserving room for a revision's current request."""
    if user_message and value.startswith(_CONTEXT_START):
        context, end, request = value.partition(_CONTEXT_END)
        if end:
            keep = max(len(_CONTEXT_START), limit - len(end) - len(request) - 1)
            if keep < len(context):
                value = context[:keep] + "…" + end + request
    return value[:limit]
