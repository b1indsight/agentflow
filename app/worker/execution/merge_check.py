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
                "Local merge conflict. The worker checks only once per job.\n"
                "Before editing, fetch the latest source and target refs, compare their SHAs with the "
                "snapshot below and reproduce the merge locally without changing the checkout. "
                "Confirm the full list of conflicting files and conflict types. The snapshot may be truncated. "
                "If the conflict is gone, report that and continue delivery without unnecessary edits.\n"
                "For each conflict, inspect both diffs from the merge base and relevant commit history "
                "to establish each side's intent. If the intent is unclear or the changes cannot be "
                "reconciled safely, pause with finish and ask for clarification.\n"
                "Resolve on the source branch preserving both sides' intended behavior. Run relevant tests "
                "and verify the merge is clean against the latest target before pushing normally. "
                "Never force push or change the target. Summarize the confirmed conflicts, intent, "
                f"fix and verification.\n\n{conflict}"
            )
        return None
