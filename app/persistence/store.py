"""Group repositories for administrative commands and database test setup."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from copy import copy
from datetime import datetime, timedelta

from psycopg import Connection

from app.domain.models import Flow, Job, utcnow
from app.persistence.assignments import AssignmentStore
from app.persistence.attempts import AttemptStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.inference import InferenceStore
from app.persistence.jobs import JobStore
from app.persistence.projects import ProjectStore
from app.persistence.reconciliation import ReconcileStore
from app.persistence.records import Row
from app.persistence.results import ResultStore
from app.persistence.reviews import ReviewStore
from app.persistence.stops import StopStore
from app.persistence.tool_calls import ToolCallStore
from app.persistence.webhooks import WebhookStore
from app.persistence.workers import WorkerStore


class Store:
    """Provide a complete repository set for administrative commands and test setup.

    Services receive a Database and construct only the repositories they need.
    ``transaction()`` supplies a bound repository set for setup and administrative use.
    """

    def __init__(
        self,
        database_url: str,
        *,
        clock: Callable[[], datetime] = utcnow,
        lease_duration: timedelta = timedelta(seconds=60),
        recovery_grace: timedelta = timedelta(seconds=300),
    ) -> None:
        self._bind_repositories(Database(
            database_url, clock=clock, lease_duration=lease_duration, recovery_grace=recovery_grace,
        ))

    def _bind_repositories(self, db: Database) -> None:
        self._db = db
        self.attempts = AttemptStore(db)
        self.tool_calls = ToolCallStore(db)
        self.flows = FlowStore(db)
        self.jobs = JobStore(db)
        self.workers = WorkerStore(db)
        self.assignments = AssignmentStore(db)
        self.inference = InferenceStore(db)
        self.stops = StopStore(db)
        self.results = ResultStore(db)
        self.reviews = ReviewStore(db)
        self.webhooks = WebhookStore(db)
        self.reconcile = ReconcileStore(db)
        self.projects = ProjectStore(db)

    @property
    def database_url(self) -> str:
        return self._db.database_url

    @property
    def database(self) -> Database:
        return self._db

    def connection(self) -> AbstractContextManager[Connection[Row]]:
        return self._db.connection()

    @contextmanager
    def transaction(self) -> Iterator[Store]:
        """Bind every owned repository to a fresh context with one atomic commit boundary."""
        with self._db.transaction() as db:
            bound = copy(self)
            bound._bind_repositories(db)
            yield bound

    def lock_workflow(self, flow_id: int) -> Flow | None:
        return self._db.lock_workflow(flow_id)

    def lock_job(self, job_id: int) -> Job | None:
        return self._db.lock_job(job_id)

    def init_db(self) -> None:
        """Initialize the complete schema in its foreign-key dependency order."""
        self._db.init_db()

    def now(self) -> datetime:
        return self._db.now()

    def close(self) -> None:
        self._db.close()
