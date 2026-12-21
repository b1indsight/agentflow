"""Context Builder：首轮 / 修订 prompt 构建。

见 docs/architecture/components.md §4.9、review-loop.md §B.4。

最高杠杆的组件——工具效果上限压在这里。写实（纯字符串组装）。
TODO(verify) V8：注入的 VCS 指引（尤其 jj）对 codex 的实际效果。
"""

from __future__ import annotations

from app.contracts.turn_content import (
    _CONTEXT_END,
    _CONTEXT_START,
    _OUTPUT_INSTRUCTION,
    _PROGRESS_INSTRUCTION,
    _context_text,
    render_turn_message,
)
from app.domain.delivery_models import DeliveryReceipt
from app.worker.workspace.vcs import VcsExecutionContext

_INITIAL_START = "# VCS guidance\n"
_TASK_SEPARATOR = "\n\n# Task\n"
_COMPLETION_GUIDANCE = (
    "Set finish.wait_for only to direct child Flow IDs whose results you must await, otherwise null. "
    "To wait or answer without delivery, return finish with message and notify in final JSON, "
    "and input_request=null. notify=null inherits task defaults, [] sends nothing, "
    "and [source] with the actual identity replies to the sender. Otherwise set finish=null. "
    "Returning input_request alone "
    "does not pause the turn. For authorized delivery, call flow.open_pr after committing and pushing."
)
_DELIVERY_SCOPE = (
    "Follow the applicable repository instructions and tool descriptions. "
    "Delivery details do not authorize implementation or override approval requirements. "
    "Reassess those requirements if the scope changes. Ask for clarification when needed.\n"
    "Only deliver repository changes when the current phase calls for them. "
    "Otherwise, finish the turn without a commit, push or PR.\n"
    "Before delivering repository changes, ensure all applicable tests and lint checks pass.\n"
    f"{_COMPLETION_GUIDANCE} Do not use GitHub API/CLI to open a PR or post comments.\n"
)


def build_initial_prompt(task_content: str, vcs_guidance: str) -> str:
    """Keep all generated guidance before the verbatim task."""
    guidance = "\n".join([
        f"{_INITIAL_START}{_DELIVERY_SCOPE}\n{vcs_guidance}\n",
        _PROGRESS_INSTRUCTION,
        _OUTPUT_INSTRUCTION,
    ])
    return guidance + _TASK_SEPARATOR + task_content


def build_resume_prompt(instruction: str, branch: str) -> str:
    """Continue a pre-PR session without framing the reply as a new initial task."""
    return render_turn_message(
        "Continue in this session. Preserve existing work. For delivery, reuse the branch "
        f"or bookmark `{branch}` if this attempt already created it. If it does not exist, "
        f"create it from the current checkout. {_COMPLETION_GUIDANCE}",
        instruction,
    )


def build_initial_correction_prompt(
    context: VcsExecutionContext, stage: str, detail: str, delivery: DeliveryReceipt | None,
) -> str:
    """Give the original session a completion failure without rebasing its acceptance criteria."""
    delivery_instruction = (
        f"flow.open_pr already confirmed delivery at {delivery.head_sha}. Keep that head and receipt. "
        "Set finish=null. Do not push or call flow.open_pr again. Correct the output or restore local state to that "
        "delivery. If the remote has changed, report the blocker without overwriting it."
        if delivery is not None else
        "No successful flow.open_pr receipt was received. Inspect earlier tool results and verify "
        "any uncertain side effects before retrying them. Then "
        f"complete the turn as follows. {_COMPLETION_GUIDANCE}"
    )
    return "\n\n".join([
        f"Completion verification failed [{stage}]: {detail}",
        ("Continue this task in the same session and repository. Correct the failure within "
        "the current task phase. Verification errors do not authorize implementation or delivery."),
        (f"Frozen target: branch {context.branch}; remote {context.remote}. "
         f"Captured Git base: {context.git_base_sha or '(unavailable)'}. "
         f"Captured jj working copy: {context.jj_base_sha or '(unavailable)'}. "
         f"Captured jj ancestor: {context.jj_ancestor_sha or '(unavailable)'}. "
         "The worker will recheck against these original anchors. Keep the captured Git base "
         "(Git) or jj ancestor (jj) as an ancestor of the delivered commit. Do not substitute "
         "its parent or an amended sibling for that anchor. "
         "Preserve existing work and the original remote. Do not force-push or bypass a gate."),
        delivery_instruction,
        ("Do not use GitHub API/CLI to create or change a PR or post comments. "
        "If blocked, describe the remaining blocker in summary; it will still be independently verified."),
        _OUTPUT_INSTRUCTION,
    ])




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
    if prompt.startswith(_INITIAL_START):
        guidance, separator, task = prompt.partition(_TASK_SEPARATOR)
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
