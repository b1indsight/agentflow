"""Resolve one console selection independently of its later confirmation."""

from dataclasses import dataclass
from hashlib import sha256
from json import dumps

from app.contracts.console import ArchivePreview, ArchiveSkip, ArchiveTarget, ExternalDependency
from app.domain.models import DeliveryState, Flow, FlowDelivery, FlowState
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore


@dataclass
class ArchivePlan:
    preview: ArchivePreview
    deliveries: dict[int, FlowDelivery]
    lock_ids: set[int]


def plan_archive_tree(tx: Database, root: Flow) -> ArchivePlan:
    """Build the same impact statement before and after locking, including skipped ancestors."""
    flows = FlowStore(tx)
    tree = flows.creation_tree(root)
    current = tree[root.id]
    if (current.current_attempt_id != root.current_attempt_id or current.archive_reason is not None
            or current.state is FlowState.ARCHIVED):
        raise ValueError("Root is no longer active")
    skipped = [
        ArchiveSkip(flow_id=f.id, attempt_id=f.required_attempt_id,
                    reason="archived" if f.state is FlowState.ARCHIVED else "finalizing")
        for f in tree.values() if f.archive_reason is not None or f.state is FlowState.ARCHIVED
    ]
    selected = tree.keys() - {item.flow_id for item in skipped}
    deliveries = AttemptStore(tx).selected_deliveries(list(selected))
    merged = {key for key, d in deliveries.items() if d.state is DeliveryState.MERGED}
    waiters = flows.cancellation_waiters(root, selected - merged)
    rows = tree | flows.cancellation_rows(waiters.keys() - tree.keys())
    targets = []
    for key in sorted(selected | waiters.keys()):
        flow = rows.get(key)
        if flow is None or flow.archive_reason is not None:
            raise ValueError("Waiter changed during discovery")
        delivery = deliveries.get(key)
        target = ArchiveTarget(
            flow_id=key, attempt_id=flow.required_attempt_id, state=flow.state,
            title=flow.title or (flow.task_content or "").strip()[:100] or f"Issue #{flow.issue_number}",
            pr_number=delivery.pr_number if delivery else None, reasons=[], sources=waiters.get(key, []),
        )
        if key in selected:
            target.reasons.append("root" if key == root.id else "descendant")
        if key in waiters:
            target.reasons.append("dependency")
        if key in merged:
            target.reasons.append("merged")
        targets.append(target)

    lock_ids = set(rows)
    warnings = []
    for upstream, downstream in flows.external_dependencies(root, set(tree)):
        lock_ids.update((upstream, downstream))
        external = upstream if upstream not in tree else downstream
        warnings.append(ExternalDependency(
            upstream_id=upstream, downstream_id=downstream,
            effect="cancelled" if external in waiters else "unchanged",
        ))
    preview = ArchivePreview(scope="", targets=targets, skipped=skipped, external_dependencies=warnings)
    links = [(key, sorted(set(f.child_flow_ids) - {key})) for key, f in tree.items()]
    prs = sorted((key, d.state, d.version, d.head_sha) for key, d in deliveries.items())
    preview.scope = sha256(dumps([root.id, links, prs, preview.model_dump(mode="json")]).encode()).hexdigest()
    return ArchivePlan(preview, deliveries, lock_ids)


@dataclass
class FinishTarget:
    flow: Flow
    delivery: FlowDelivery | None
    sources: list[int]


def lock_cancellation_scope(tx: Database, root: Flow, descendant_scope: str | None) -> list[FinishTarget]:
    """Lock all owners in one order, then resolve the affected attempts from fresh facts."""
    tx.lock_start_graph(root.repo, root.installation_id, exclusive=True)
    flows = FlowStore(tx)
    sources = {root.id}
    if descendant_scope is None:
        ids = sources | flows.cancellation_waiters(root, sources).keys()
    else:
        candidate = plan_archive_tree(tx, root)
        if descendant_scope != candidate.preview.scope:
            raise ValueError("Archive scope changed")
        ids = candidate.lock_ids
    locked = tx.lock_workflows(list(ids))
    if descendant_scope is not None:
        # A creator without dependencies can append a child while we wait for its row lock.
        plan = plan_archive_tree(tx, root)
        if descendant_scope != plan.preview.scope or not plan.lock_ids <= locked.keys():
            raise ValueError("Archive scope changed")
        if not any("descendant" in item.reasons for item in plan.preview.targets):
            raise ValueError("No active descendants")
        return [FinishTarget(locked[item.flow_id], plan.deliveries.get(item.flow_id), item.sources)
                for item in plan.preview.targets]

    current = locked.get(root.id)
    if current is None:
        raise ValueError("Flow execution is no longer current")
    delivery = AttemptStore(tx).get_delivery(root.id)
    targets = [FinishTarget(current, delivery, [])]
    if len(locked) > 1 and not (delivery and delivery.state is DeliveryState.MERGED):
        waiters = flows.cancellation_waiters(root, sources, list(locked))
        targets.extend(FinishTarget(locked[key], None, waiters[key]) for key in sorted(waiters) if key != root.id)
    return targets
