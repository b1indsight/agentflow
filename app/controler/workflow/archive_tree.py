"""Resolve cancellation targets from creation links and first-start dependencies."""

from dataclasses import dataclass
from hashlib import sha256
from json import dumps

from app.domain.models import DeliveryState, Flow, FlowDelivery, FlowState
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore


@dataclass
class ArchiveScope:
    """The root is explicit. A selected Flow can also be a dependency waiter."""

    root: Flow
    selected: set[int]
    targets: dict[int, Flow]
    skipped: dict[int, Flow]
    deliveries: dict[int, FlowDelivery]
    waiters: dict[int, list[int]]
    external: list[tuple[int, int]]

    @property
    def lock_ids(self) -> set[int]:
        return self.targets.keys() | self.skipped.keys() | {key for edge in self.external for key in edge}

    def fingerprint(self) -> str:
        """Bind confirmation to affected attempts and edges, independent of console labels."""
        rows = self.targets | self.skipped
        members = sorted(
            (key, f.required_attempt_id, f.state, f.archive_reason, key in self.selected,
             sorted(set(f.child_flow_ids) - {key}) if key in self.selected or key in self.skipped else [])
            for key, f in rows.items()
        )
        prs = sorted((key, d.state, d.pr_number, d.head_sha) for key, d in self.deliveries.items())
        facts = [self.root.id, members, prs, sorted(self.waiters.items()), self.external]
        return sha256(dumps(facts).encode()).hexdigest()


def resolve_scope(tx: Database, root: Flow, *, descendants: bool,
                  locked: dict[int, Flow] | None = None) -> ArchiveScope:
    """Resolve one or many sources with the same admission and merge rules."""
    flows = FlowStore(tx)
    tree = flows.creation_tree(root) if descendants else {root.id: root}
    current = tree[root.id]
    skipped = {
        key: f for key, f in tree.items()
        if descendants and (f.archive_reason is not None or f.state is FlowState.ARCHIVED)
    }
    if descendants and (current.current_attempt_id != root.current_attempt_id or root.id in skipped):
        raise ValueError("Root is no longer active")
    selected = tree.keys() - skipped.keys()
    deliveries = AttemptStore(tx).selected_deliveries(list(selected))
    merged = {key for key, d in deliveries.items() if d.state is DeliveryState.MERGED}
    # Single-Flow replay still needs merge reconciliation, but cannot sweep in later waiters.
    sources = selected - merged if current.archive_reason is None else set()
    # Ordinary cancellation prunes paths released while locking. Confirmed trees must
    # rediscover the entire scope so new targets invalidate the old confirmation.
    limit = list(locked) if locked is not None and not descendants else None
    waiters: dict[int, list[int]] = {}
    if sources and (limit is None or len(limit) > 1):
        waiters = flows.cancellation_waiters(current, sources, limit)
    external = flows.external_dependencies(current, set(tree)) if descendants else []
    ids = selected | waiters.keys()
    rows = locked if locked is not None else tree
    missing = ids - rows.keys()
    if missing and locked is None:
        rows = rows | flows.cancellation_rows(missing)
    if not ids <= rows.keys():
        raise ValueError("Archive scope changed")
    targets = {key: rows[key] for key in sorted(ids)}
    return ArchiveScope(current, selected, targets, skipped, deliveries, waiters, external)


def lock_cancellation_scope(tx: Database, root: Flow, descendant_scope: str | None) -> ArchiveScope:
    """Lock owners in one order, then repeat discovery against the locked root."""
    tx.lock_start_graph(root.repo, root.installation_id, exclusive=True)
    descendants = descendant_scope is not None
    candidate = resolve_scope(tx, root, descendants=descendants)
    if descendants and candidate.fingerprint() != descendant_scope:
        raise ValueError("Archive scope changed")
    locked = tx.lock_workflows(list(candidate.lock_ids))
    current = locked.get(root.id)
    if current is None or current.current_attempt_id != root.current_attempt_id:
        raise ValueError("Flow execution is no longer current")
    scope = resolve_scope(tx, current, descendants=descendants, locked=locked)
    if descendants:
        if not scope.lock_ids <= locked.keys() or scope.fingerprint() != descendant_scope:
            raise ValueError("Archive scope changed")
        if scope.selected == {root.id}:
            raise ValueError("No active descendants")
    return scope
