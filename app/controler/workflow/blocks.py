"""Detect closed waits without changing dispatch, bindings or Flow state."""

import asyncio
from collections import defaultdict

from loguru import logger

from app.controler.tasks import periodic
from app.domain.scheduling.policy import SchedulingStatus, evaluate
from app.persistence.assignments import AssignmentStore
from app.persistence.database import Database, Row
from app.persistence.scheduling import WaitStore, WaitTransition


def closed_waits(statuses: dict[int, SchedulingStatus], jobs: dict[int, Row], bindings: list[Row]) -> dict[int, list[Row]]:
    """Remove tasks with an escape path until every remaining holder needs a remaining task."""
    remaining = set(jobs)
    while remaining:
        closed: dict[int, list[Row]] = {}
        by_repo: dict[tuple[str, str], dict[str, Row]] = defaultdict(dict)
        for binding in bindings:
            if binding["target"] in remaining:
                by_repo[binding["worker_id"], binding["repository"]][binding["workspace"]] = binding
        for flow_id in remaining:
            paths = [w for w in statuses[flow_id].candidates if w.eligible]
            evidence: list[Row] = []
            for worker in paths:
                if worker.reason != "repo_full" or not worker.quota_bound:
                    break
                slots = by_repo[worker.worker_id, jobs[flow_id]["repo"]]
                if len(slots) != worker.bindings:
                    break
                evidence.extend(dict(b, occupied=worker.bindings, limit=worker.repo_limit) for b in slots.values())
            else:
                if evidence:
                    closed[flow_id] = evidence
        if remaining == closed.keys():
            return closed
        remaining = set(closed)
    return {}


def _changes(tx: Database, ids: list[int], *, lock: bool) -> list[WaitTransition]:
    waits = WaitStore(tx)
    assignments = AssignmentStore(tx)
    jobs = waits.pending(ids, lock=lock)
    statuses = evaluate(assignments.scheduling_snapshot(ids))
    blocked = {i: job for i, job in jobs.items() if i in statuses and statuses[i].job_id == job["id"]
               and not statuses[i].job_wait and statuses[i].summary.state != "ready"}
    evidence = closed_waits(statuses, blocked, assignments.idle_bindings(list(blocked)))
    uncertain = {i for i in blocked if any(
        w.reason in ("worker_offline", "inventory_pending") for w in statuses[i].candidates
    )}
    return waits.plan(ids, blocked, evidence, uncertain)


def scan_blocks(database: Database) -> None:
    """Only fence dispatch if an unlocked probe indicates a possible transition."""
    with database.transaction() as tx:
        ids = WaitStore(tx).candidates()
        if not ids or not _changes(tx, ids, lock=False):
            return
        tx.lock_workers()
        holders = [row["holder"] for row in AssignmentStore(tx).idle_bindings(ids)]
        tx.lock_workflows(sorted(set(ids + holders)))
        waits = WaitStore(tx)
        for change in _changes(tx, ids, lock=True):
            waits.apply(change)


async def monitor_blocks(database: Database, interval: float) -> None:
    async for _ in periodic(interval, subscribe=database.listener.next_scheduling_change):
        try:
            await asyncio.to_thread(scan_blocks, database)
        except Exception:  # noqa: BLE001 -- keep recovery alive after a failed transaction
            logger.exception("scheduling block scan failed")
