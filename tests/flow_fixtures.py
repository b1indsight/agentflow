"""Build lifecycle fixtures through the same locked events as runtime callers."""

from app.domain.flow_policy import FlowEvent
from app.domain.models import Flow, Job, JobKind
from app.persistence.records import required
from app.persistence.store import Store

PNG_IMAGE = ("data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAIAAAABCAIAAAB7QOjd"
             "AAAAD0lEQVR4nGP4X+Uupe8AAAprAkohTMgDAAAAAElFTkSuQmCC")


def apply_flow_event(store: Store, flow: Flow, event: FlowEvent) -> Flow:
    """Re-read after claims or enqueue, which can leave a fixture's snapshot stale."""
    with store.flows.locked(flow.id) as context:
        return store.flows.using(context.database).transition(required(context.flow), event)


def enqueue_job(store: Store, flow_id: int, kind: JobKind, payload: dict | None = None) -> Job:
    """Queue fixture work using fresh facts and the same lock context as runtime callers."""
    with store.flows.locked(flow_id) as context:
        return store.jobs.using(context.database).enqueue_job(required(context.flow), kind, payload)


def enqueue_legacy_initial(store: Store, flow_id: int) -> Job:
    """Seed the unversioned combined INITIAL shape persisted before workspace-only jobs."""
    with store.flows.locked(flow_id) as context:
        jobs = store.jobs.using(context.database)
        job = jobs.enqueue_job(required(context.flow), JobKind.INITIAL)
        with context.database.connection() as conn:
            conn.execute("UPDATE jobs SET payload=NULL WHERE id=%s", (job.id,))
        return required(jobs.get_job(job.id))
