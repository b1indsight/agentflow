"""Read business and workspace settlement together, never granting permission to release."""

from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256

from app.contracts.console import CancellationProgress
from app.contracts.protocol.common import StopProgress
from app.persistence.database import Database
from app.persistence.results import (
    RESOURCE_JOB_SQL,
    UNCONFIRMED_EFFECT_SQL,
    UNSETTLED_EXECUTION_SQL,
)


@dataclass(frozen=True)
class CancellationStatus:
    """Only progress crosses the console boundary. CLI diagnostics use opaque identifiers."""

    progress: CancellationProgress
    requested_at: datetime | None
    worker_id: str | None
    slot: str | None
    generation: int | None
    bound_at: datetime | None
    job_id: int | None
    request: str | None
    epoch: str | None
    last_reason: str | None


def _fingerprint(value: str | None) -> str | None:
    return sha256(value.encode()).hexdigest()[:12] if value else None


def cancellation_status(db: Database, flow_id: int, attempt_id: int) -> CancellationStatus | None:
    """Observe one selected Attempt in one statement, including after business archival.

    A Flow's execution row can outlive its Attempt. A legacy row without an Attempt
    identity needs matching job evidence before it can prove release.
    """
    row = db.one(
        f"""SELECT a.cancellation_requested_at,a.delivery_state,
        x.worker_id,x.workspace,x.generation,x.bound_at,x.released_at,x.attempt_id AS binding_attempt,
        owner.connection_epoch,owner.status IN ('online','busy') AS online,
        s.job_id,s.request_id,s.state,s.not_received,s.requested_at,s.progress,s.progress_epoch,s.observed_at,
        EXISTS(SELECT FROM jobs j WHERE j.attempt_id=a.id AND j.assigned_worker_id=x.worker_id
               AND j.workspace=x.workspace AND j.generation=x.generation) AS has_job,
        EXISTS(SELECT FROM jobs j WHERE j.attempt_id=a.id AND j.budget IS NULL AND {RESOURCE_JOB_SQL}
               AND {UNSETTLED_EXECUTION_SQL}) AS unsettled,
        EXISTS(SELECT FROM jobs j WHERE j.attempt_id=a.id AND j.budget IS NULL AND {RESOURCE_JOB_SQL}
               AND j.result_received_at IS NOT NULL AND j.result_applied_at IS NULL) AS pending_result,
        EXISTS(SELECT FROM result_effects e JOIN jobs j ON j.id=e.job_id WHERE j.attempt_id=a.id
               AND {RESOURCE_JOB_SQL} AND {UNCONFIRMED_EFFECT_SQL}) AS remote_effect
        FROM flows f JOIN attempts a ON a.id=f.current_attempt_id
        LEFT JOIN flow_executions x ON x.flow_id=f.id AND (x.attempt_id=a.id OR x.attempt_id IS NULL)
        LEFT JOIN workers owner ON owner.worker_id=x.worker_id AND owner.repository IS NULL
        LEFT JOIN LATERAL (
            SELECT s.* FROM execution_stops s JOIN jobs j ON j.id=s.job_id
            WHERE s.flow_id=f.id AND j.attempt_id=a.id AND s.worker_id=x.worker_id
              AND s.workspace=x.workspace AND s.generation=x.generation AND s.binding_at=x.bound_at
            ORDER BY (s.state!='confirmed') DESC,s.requested_at DESC LIMIT 1
        ) s ON TRUE
        WHERE f.id=%s AND a.id=%s AND NOT f.history_only AND f.archive_reason IS NOT NULL""",
        (flow_id, attempt_id),
    )
    if not row:
        return None
    outcome = ("merged" if row["delivery_state"] == "merged" else
               "cancelled" if row["cancellation_requested_at"] else
               "closed" if row["delivery_state"] == "closed" else "finished")
    known = row["binding_attempt"] is not None or row["has_job"]
    stop = "not_received" if row["not_received"] else row["state"] or "not_required"
    blockers = [key for key in ("pending_result", "remote_effect") if row[key]]
    if not row["worker_id"]:
        workspace = "unassigned"
    elif not known:
        workspace = stop = "unknown"
        blockers.append("binding_unknown")
    elif row["released_at"]:
        workspace = "released"
    else:
        if row["unsettled"] and not row["state"]:
            stop = "unknown"
            blockers.append("execution_unsettled")
        workspace = "held" if blockers or stop in ("pending", "stopped") else "reclaiming"

    evidence = StopProgress(request_id=row["request_id"], **row["progress"]) if row["progress"] else None
    retry = None
    if stop == "pending":
        if not row["online"]:
            blockers.append("worker_offline")
        elif evidence and row["progress_epoch"] == row["connection_epoch"]:
            if evidence.reason != "stopping":
                blockers.append(evidence.reason)
            retry = evidence.retry_after_seconds
    return CancellationStatus(
        progress=CancellationProgress.model_validate({
            "attempt_id": attempt_id, "outcome": outcome, "stop": stop, "workspace": workspace,
            "blockers": blockers, "observed_at": row["observed_at"], "retry_after_seconds": retry,
            "last_cleanup_failed": bool(stop == "pending" and evidence and evidence.reason == "cleanup_failed"),
        }),
        requested_at=row["requested_at"] or row["cancellation_requested_at"],
        worker_id=row["worker_id"], slot=_fingerprint(row["workspace"]), generation=row["generation"],
        bound_at=row["bound_at"], job_id=row["job_id"], request=_fingerprint(row["request_id"]),
        epoch=_fingerprint(row["connection_epoch"]) if row["online"] else None,
        last_reason=evidence.reason if evidence else None,
    )
