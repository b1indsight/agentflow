"""Detect closed waits without changing dispatch, bindings or Flow state."""

import asyncio

from loguru import logger

from app.controler.tasks import periodic
from app.persistence.assignments import AssignmentStore, SchedulingStatus
from app.persistence.database import Database, Row
from app.persistence.scheduling import WaitStore


def closed_waits(statuses: dict[int, SchedulingStatus], jobs: dict[int, Row], bindings: list[Row]) -> dict[int, list[Row]]:
    """Remove tasks with an escape path until every remaining holder needs a remaining task."""
    remaining = set(jobs)
    while remaining:
        closed: dict[int, list[Row]] = {}
        for flow_id in remaining:
            paths = [w for w in statuses[flow_id].candidates if w.eligible]
            evidence: list[Row] = []
            for worker in paths:
                if worker.bound or worker.reason != "repo_full" or worker.bindings != worker.repo_limit:
                    break
                slots = {
                    b["workspace"]: b for b in bindings
                    if b["worker_id"] == worker.worker_id and b["repository"] == jobs[flow_id]["repo"]
                    and b["target"] in remaining
                }
                if len(slots) != worker.bindings:
                    break
                evidence.extend(dict(b, limit=worker.repo_limit) for b in slots.values())
            else:
                if evidence:
                    closed[flow_id] = evidence
        if remaining == closed.keys():
            return closed
        remaining = set(closed)
    return {}


def scan_blocks(database: Database) -> None:
    ids = WaitStore(database).candidates()
    if not ids:
        return
    with database.transaction() as tx:
        tx.lock_workers()
        waits = WaitStore(tx)
        assignments = AssignmentStore(tx)
        holders = [row["holder"] for row in assignments.idle_bindings(ids)]
        tx.lock_workflows(sorted(set(ids + holders)))
        jobs = waits.pending(ids)
        statuses = assignments.scheduling_status(ids)
        blocked = {i: job for i, job in jobs.items() if i in statuses and statuses[i].job_id == job["id"]
                   and not statuses[i].job_wait and statuses[i].summary.state != "ready"}
        evidence = closed_waits(statuses, blocked, assignments.idle_bindings(list(blocked)))
        old = waits.current(ids)
        for flow_id in sorted(ids):
            waits.update(flow_id, old.get(flow_id), blocked.get(flow_id), evidence.get(flow_id))


async def monitor_blocks(database: Database, interval: float) -> None:
    async for _ in periodic(interval, subscribe=database.listener.next_scheduling_change):
        try:
            await asyncio.to_thread(scan_blocks, database)
        except Exception:  # noqa: BLE001 -- keep recovery alive after a failed transaction
            logger.exception("scheduling block scan failed")
