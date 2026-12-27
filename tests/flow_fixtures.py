"""Build lifecycle fixtures through the same locked events as runtime callers."""

from datetime import timedelta
from typing import Any

from app.contracts.conversation import HistoryItem
from app.controler.workflow.attempts import AttemptService
from app.domain.flow_policy import FlowEvent
from app.domain.models import DeliveryState, Flow, Job, JobKind
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.database import required
from app.persistence.history_archive import HistoryWriter
from app.persistence.store import Store

PNG_IMAGE = ("data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjd"
             "AAAAD0lEQVR4nGP4X+Uupe8AAAprAkohTMgDAAAAAElFTkSuQmCC")


def apply_flow_event(store: Store, flow: Flow, event: FlowEvent) -> Flow:
    """Re-read after claims or enqueue, which can leave a fixture's snapshot stale."""
    with store.flows.locked(flow.id) as context:
        return store.flows.using(context.database).transition(required(context.flow), event)


def open_flow(store, issue_number=7, pr_number=17):
    flow = store.flows.create_flow("owner/repo", issue_number, 42)
    flow = apply_flow_event(store, flow, FlowEvent.DELIVERY_APPLIED)
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, f"flow/{flow.id}")
    delivery.pr_number, delivery.state = pr_number, DeliveryState.OPEN
    store.attempts.update_delivery(delivery)
    return flow


def enqueue_job(store: Store, flow_id: int, kind: JobKind, payload: dict | None = None) -> Job:
    """Queue fixture work using fresh facts and the same lock context as runtime callers."""
    with store.flows.locked(flow_id) as context:
        flow = required(context.flow)
        if kind is JobKind.INITIAL:
            return AttemptService(context.database).enqueue_initial(flow, payload)
        return store.jobs.using(context.database).enqueue_job(flow, kind, payload)


def sql_exec(store: Store, query: Any, params: Any = None) -> None:
    with store.connection() as connection:
        connection.execute(query, params)


def sql_one(store: Store, query: Any, params: Any = None) -> Any:
    with store.connection() as connection:
        return connection.execute(query, params).fetchone()


def sql_all(store: Store, query: Any, params: Any = None) -> list[Any]:
    with store.connection() as connection:
        return connection.execute(query, params).fetchall()

def activity_record(flow: Flow, key: str, source: str, kind: str, author: str, **fields: Any) -> Observation:
    """Start the record on the same clock as its flow."""
    return Observation(key=key, source=source, kind=kind, author=author,
                       occurred_at=flow.created_at, updated_at=flow.created_at, **fields)


def later(item: Observation, seconds: int, **changes: Any) -> Observation:
    return item.model_copy(update={"updated_at": item.updated_at + timedelta(seconds=seconds), **changes})


def publish_activity(activity: ActivityStore, flow: Flow, item: Observation) -> bool:
    """Use the same file-backed Worker path in display, pagination and comparison tests."""
    if item.source != "worker":
        return activity.append(flow.id, item)
    assert activity.history_root is not None
    attempt_id = flow.required_attempt_id
    path = activity.history_root / str(flow.id) / f"{attempt_id}.jsonl"
    writer = HistoryWriter(activity.history_root, flow.id, attempt_id, str(path.stat().st_size) if path.exists() else None)
    record = HistoryItem.model_validate({
        "id": item.key, "role": item.author, "kind": item.kind, "content": {"text": item.body},
    })
    added = activity.append_worker(flow.id, item.model_copy(update={"attempt_id": attempt_id}), writer, record)
    writer.flush()
    return added


async def publish_history_page(store, runtime, flow_id):
    """Run a background page separately from any MCP or Fork request."""
    sql_exec(store, "UPDATE console_sync SET pending=TRUE,dirty=FALSE,next_at='-infinity'"
             " WHERE flow_id=%s AND source='worker'", (flow_id,))
    claim = runtime.console.store.claim()
    assert claim and claim.flow_id == flow_id and claim.source == "worker"
    await runtime.console.handle(claim)
