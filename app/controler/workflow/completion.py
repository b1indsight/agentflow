"""Accept activated child results under both workflow locks."""

from app.contracts.protocol.tools import CompletionReceipt
from app.controler.workflow.lifecycle import finalize_flow, validate_conclusion
from app.domain.models import ArchiveReason, DeliveryState, Flow, FlowState
from app.persistence.completion import CompletionStore
from app.persistence.database import Database
from app.persistence.flows import AttemptStore
from app.persistence.job_activity import confirmation_key, job_key
from app.persistence.jobs import JobStore
from app.persistence.stops import StopStore


class CompletionConflict(ValueError):
    """The target cannot accept a creator confirmation in its current state."""


def confirm_locked(
    tx: Database, caller: Flow, child: Flow | None, job_id: int, request_id: str,
) -> tuple[CompletionReceipt, Flow | None]:
    """Return a receipt and only the newly archived Flow for post-commit notification."""
    store = CompletionStore(tx)
    if (not child or caller.history_only or child.history_only or child.id == caller.id
            or child.id not in caller.child_flow_ids or child.repo != caller.repo
            or child.installation_id != caller.installation_id or not store.created_by(child, caller)):
        raise PermissionError

    key = confirmation_key(job_id, request_id)
    receipts = store.receipts(child, key)
    if len(receipts) > 1:
        raise CompletionConflict("conflicting_receipts")
    previous = receipts[0] if receipts else None
    if previous:
        if previous["attempt_id"] != child.required_attempt_id:
            raise CompletionConflict("attempt_changed")
        data = previous["metadata"]
        return CompletionReceipt(flow_id=child.id, status=data["status"], remaining=data["remaining"]), None

    archive_key = f"confirmed:{child.required_attempt_id}"
    if child.state is FlowState.ARCHIVED and store.receipts(child, archive_key):
        return CompletionReceipt(flow_id=child.id, status="archived", remaining=0), None

    jobs = JobStore(tx)
    attempt = AttemptStore(tx).get_current_attempt(child)
    delivery = attempt.delivery
    if (child.state not in (FlowState.REVIEW, FlowState.RUNNING, FlowState.QUEUED)
            or child.archive_reason or StopStore(tx).has_pending(child.id) or store.pending_pr(child)
            or not delivery or delivery.state is not DeliveryState.NONE):
        raise CompletionConflict("completion_unavailable")

    finishes = store.finishes(child, caller)
    if not finishes:
        raise CompletionConflict("no_finish")
    latest = finishes[-1]
    try:
        validate_conclusion(tx, child, delivery, latest.summary)
    except ValueError as exc:
        raise CompletionConflict(str(exc)) from exc

    remaining = 0
    for result in finishes:
        if result.settled:
            continue
        if not result.delivered:
            remaining += 1
            continue
        store.record(child, caller, job_key(result.job_id, "settled"), "结果已验收",
                     job_id=result.job_id, delivery_version=result.delivery_version,
                     request_id=request_id)

    archived = None
    if (not remaining and child.state is FlowState.REVIEW and attempt.awaiting_input
            and latest.delivery_version == delivery.version
            and not latest.queued_input and not store.has_work(child, latest.activity_version)
            and not jobs.has_pending_result(child.id)):
        archived = finalize_flow(tx, child, ArchiveReason.SUCCEEDED, summary=latest.summary.strip())
        if archived.state is not FlowState.ARCHIVED:
            raise CompletionConflict("archive_pending")
        store.record(child, caller, archive_key, "发起方已确认完成", request_id=request_id,
                     delivery_version=delivery.version)

    receipt = CompletionReceipt(flow_id=child.id, status="archived" if archived else "waiting", remaining=remaining)
    store.record(child, caller, key, "验收回执", status=receipt.status, remaining=remaining)
    return receipt, archived
