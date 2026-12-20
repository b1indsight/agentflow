"""Compose console and MCP Flow reads with scheduling facts from the same snapshot."""

from collections.abc import Sequence

from app.contracts.console import FlowDetail, FlowPage, FlowSummary, Phase, StartWait
from app.controler.workflow.scheduler import FlowSchedulingService
from app.persistence.console import ConsoleStore
from app.persistence.database import Database


def _wait_reason(wait: StartWait) -> str:
    labels = {
        "execution_blocked": "执行受阻", "pr_closed": "PR 未合并已关闭", "abandoned": "已放弃",
        "unavailable": "不可用", "missing_evidence": "缺少成功证据", "checking": "正在核验",
        "branch_missing": "找不到目标分支", "missing_merge": "目标分支缺少合并提交",
        "verification_unavailable": "暂时无法核验目标分支",
    }
    reasons = [f"#{key} 未完成" for key in wait.pending]
    reasons.extend(f"#{item.flow_id} {labels[item.reason]}" for item in wait.blocked)
    if baseline := wait.baseline:
        reasons.append(labels[baseline.reason] + "".join(f" #{i}" for i in baseline.missing_flow_ids))
    return "等待启动依赖 · " + "，".join(reasons)


class FlowQueries:
    def __init__(self, scheduler: FlowSchedulingService) -> None:
        self.scheduler = scheduler

    def flows(
        self, *, q: str = "", phase: Phase | None = None, cursor: str | None = None, limit: int = 50,
        repo_scope: str | None = None, tx: Database | None = None,
    ) -> FlowPage:
        """MCP supplies its existing authorization snapshot."""
        with (tx or self.scheduler.database).read_snapshot() as snapshot:
            page = ConsoleStore(snapshot).flows(q=q, phase=phase, cursor=cursor, limit=limit, repo_scope=repo_scope)
            self._add_waits(snapshot, page.items)
            return page

    def detail(self, flow_id: int) -> FlowDetail:
        with self.scheduler.database.read_snapshot() as tx:
            detail = ConsoleStore(tx).detail(flow_id)
            self._add_waits(tx, [detail])
            if detail.start_wait:
                detail.reason = _wait_reason(detail.start_wait)
                detail.next_condition = "前置任务成功且目标分支包含全部合并提交后自动启动"
            return detail

    def _add_waits(self, tx: Database, items: Sequence[FlowSummary]) -> None:
        ids = [item.id for item in items if item.depends_on and item.phase == "queued"]
        waits = self.scheduler.start_waits(tx, ids)
        for item in items:
            if wait := waits.get(item.id):
                item.action = "waiting_dependencies"
                item.start_wait = wait
