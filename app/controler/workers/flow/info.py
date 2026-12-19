"""Read a same-repository Flow, with an advisory check of the caller's merge eligibility."""

import asyncio

from app.contracts.protocol.tools import FlowInfo, FlowInfoCall, FlowToolErrorKind
from app.controler.workers.flow.merges import (
    delivery_open,
    merge_blocker,
    merge_destination,
    read_pr,
)
from app.controler.workers.flow.service import FlowToolRejected, FlowToolService
from app.domain.models import FlowDelivery
from app.github import GitHubError, Repository
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.merges import MergeStore


async def get_flow_info(tools: FlowToolService, call: FlowInfoCall, worker: str, epoch: str) -> FlowInfo:
    """Authorize the lookup independently and recheck both Attempts after remote I/O."""
    def resolve() -> tuple[int, str, FlowDelivery | None, FlowDelivery | None]:
        with tools.database.read_snapshot() as tx:
            caller, job = tools._require_source(tx, call, worker, epoch)
            flow = FlowStore(tx).get_flow(call.query.flow_id)
            if (not flow or flow.history_only or not caller.installation_id
                    or flow.repo != caller.repo or flow.installation_id != caller.installation_id):
                raise FlowToolRejected(FlowToolErrorKind.CONFLICT, "Flow unavailable")
            source = AttemptStore(tx).get_delivery(flow.id)
            return caller.installation_id, flow.repo, source, merge_destination(tx, caller, job)

    snapshot = await asyncio.to_thread(resolve)
    installation, name, source, destination = snapshot
    result = FlowInfo(
        flow_id=call.query.flow_id, repo=name, branch=source.branch if source else None,
        base_branch=source.base_branch if source else None, pr_number=source.pr_number if source else None,
    )
    if not source or not source.pr_number:
        result.reason = "no_pull_request"
        return result

    repo = Repository(tools.github.installation(installation), name)
    branch = destination.branch if destination else source.base_branch or source.branch
    try:
        remote = await read_pr(repo, branch, source.pr_number)
        pr = remote.pr
        if not pr or pr.head_ref != source.branch:
            result.reason = "source_changed_or_unavailable"
        else:
            result.base_branch, result.head_sha, result.base_sha = pr.base_ref, pr.head_sha, pr.base_sha
            result.checks = pr.checks
            result.reason = merge_blocker(destination, remote) if destination else "merge_unavailable"
            if destination and not result.reason:
                if not await delivery_open(repo, destination):
                    result.reason = "merge_unavailable"
                elif await asyncio.to_thread(MergeStore(tools.database).get, remote.repo_id, pr.number) is not None:
                    result.reason = "merge_pending"
    except GitHubError:
        result.reason = "github_unavailable"
    if snapshot != await asyncio.to_thread(resolve):
        raise FlowToolRejected(FlowToolErrorKind.CONFLICT, "Flow delivery changed")
    result.can_merge = result.reason is None
    return result
