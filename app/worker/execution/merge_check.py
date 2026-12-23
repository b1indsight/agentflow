"""Local conflict feedback scoped to one coding job."""

from app.domain.models import VcsKind
from app.worker.workspace import vcs


class JobMergeCheck:
    """Share one probe budget across delivery retries and resumed agent calls."""

    def __init__(self, base_branch: str) -> None:
        self.base_branch = base_branch
        self.checked = False

    async def prompt(self, context: vcs.VcsExecutionContext, head: str, backend: VcsKind) -> str | None:
        if self.checked or (not context.require_new_commit and head == context.git_base_sha):
            return None
        self.checked = True
        conflict = await vcs.merge_conflict(context, head, self.base_branch, backend)
        if conflict:
            return (
                "Local merge conflict. Resolve on the work branch preserving both sides, verify, "
                "push normally and summarize the fix. Never force push or change the target. "
                f"If unsafe, pause with finish. {conflict}"
            )
        return None
