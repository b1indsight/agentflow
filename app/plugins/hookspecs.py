"""生命周期 hook 定义（pluggy hookspecs）。见 docs/architecture/roadmap.md §9-7。"""

from __future__ import annotations

import pluggy

from app.contracts.protocol.execution import AgentUsage
from app.domain.models import Flow, Job, JobState

hookspec = pluggy.HookspecMarker("agentflow")
hookimpl = pluggy.HookimplMarker("agentflow")


class FlowHooks:
    @hookspec
    def on_flow_state(self, flow: Flow) -> None:
        """A business operation committed the Flow's final lifecycle state."""

    @hookspec
    def on_job_finished(self, job: Job, state: JobState, flow: Flow | None) -> None:
        """A known Job finished; include the resulting Flow when the caller has it."""

    @hookspec
    def on_codex_usage(self, worker_id: str, attempt_id: int, usage: AgentUsage) -> None:
        """A worker submitted a coding result with session totals or account quota."""

    @hookspec
    def on_flow_start(self, flow: Flow) -> None:
        """flow 进入 CODING 时。"""

    @hookspec
    def on_pr_opened(self, flow: Flow, pr_number: int) -> None:
        """PR 开出后。"""

    @hookspec
    def on_review(self, flow: Flow) -> None:
        """收到一轮 review 反馈后。"""

    @hookspec
    def on_merged(self, flow: Flow) -> None:
        """PR 被人工合并后。"""

    @hookspec
    def on_archived(self, flow: Flow) -> None:
        """flow 归档后。"""
