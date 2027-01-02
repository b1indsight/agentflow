"""Control-plane composition root."""

from __future__ import annotations

import asyncio
from datetime import timedelta
from functools import partial

from loguru import logger
from psycopg import Error as DatabaseError
from psycopg_pool import PoolTimeout

from app.communication.gateway import Gateway
from app.communication.session import Session
from app.contracts.protocol.messages import Register, ServerMessageUnion, WorkerMessageUnion
from app.controler.access import OwnerAccess
from app.controler.config import ServerSettings
from app.controler.console.events import FlowEventStream
from app.controler.console.sync import ConsoleSynchronizer
from app.controler.events.notifications import NotificationConsumer
from app.controler.events.webhooks import WebhookConsumer
from app.controler.github_sync.ci import CIService
from app.controler.github_sync.dispatcher import GitHubSync
from app.controler.github_sync.feedback import FeedbackService
from app.controler.github_sync.issues import IssueRecovery
from app.controler.github_sync.labels import LabelSynchronizer
from app.controler.github_sync.projects import ProjectSync
from app.controler.github_sync.pull_requests import PullRequestService
from app.controler.review.judge import ReviewJudge
from app.controler.scheduler import TaskScheduler
from app.controler.tasks import database_work, periodic
from app.controler.workers.callbacks import ServerCallbacks
from app.controler.workers.catalog import matching_backends
from app.controler.workers.conversation import ConversationBroker, ConversationService
from app.controler.workers.credentials import PushCredentialRenewals
from app.controler.workers.files import FileService, ServerFileCallbacks
from app.controler.workers.flow import FlowToolService, ServerFlowCallbacks
from app.controler.workers.skills import WorkerSkillSync
from app.controler.workflow.ask import AskJobs, JobPending
from app.controler.workflow.blocks import monitor_blocks
from app.controler.workflow.coordinator import JobCoordinator
from app.controler.workflow.effects import ResultEffects
from app.controler.workflow.placement import PlacementService
from app.controler.workflow.results import ResultApplication
from app.controler.workflow.scheduler import FlowSchedulingService
from app.controler.workflow.service import ControlService
from app.domain.ask import AskError
from app.github import GitHubApp
from app.persistence.assignments import AssignmentStore
from app.persistence.console import ConsoleStore
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.database import Database, database_ready
from app.persistence.github_sync import CI, DISCUSSIONS, PR_SOURCE
from app.persistence.history_archive import HistoryWriteError
from app.persistence.history_migration import HistoryMigration
from app.persistence.metrics import read_snapshot
from app.persistence.results import ResultStore
from app.persistence.reviews import ReviewStore
from app.persistence.schedules import ScheduleStore
from app.persistence.webhooks import WebhookStore
from app.persistence.workers import WorkerStore
from app.plugins import get_plugin_manager
from app.telemetry.logging import configure_logging
from app.telemetry.metrics import Metrics
from app.worker.local_inference import start_local_bub


async def poll_metrics(metrics: Metrics, database_url: str, interval: float) -> None:
    """Read one bounded snapshot at a time and join in-flight work on shutdown."""
    async for _ in periodic(interval):
        try:
            metrics.accept(await database_work(read_snapshot, database_url))
        except (OSError, DatabaseError):
            metrics.failed()


class ServerRuntime:
    """Own control adapters, local review decisions and background recovery."""

    def __init__(self, settings: ServerSettings) -> None:
        self.settings = settings
        self.access = OwnerAccess(settings)
        configure_logging("serve", self.settings.log_format)
        self.metrics = Metrics()
        self._ready = False
        self._readiness_lock = asyncio.Lock()
        database = Database(
            self.settings.database_url,
            lease_duration=timedelta(seconds=self.settings.worker_lease_duration),
            recovery_grace=timedelta(seconds=self.settings.worker_recovery_grace),
        )
        plugins = get_plugin_manager()
        self.github = github = GitHubApp(self.settings)
        effects = ResultEffects(github, database=database, plugins=plugins)
        self.notifications = NotificationConsumer(database, lambda: self.access.owner_ref, github)
        self.results = ResultApplication(
            github,
            self.settings,
            plugins,
            wakeup=self.notifications.wakeup,
            effects=effects,
            database=database,
        )
        self.flow_scheduler = FlowSchedulingService(database, github)
        self.console_store = ConsoleStore(database, baseline_failures=self.flow_scheduler.baseline_failures)
        self.gateway = Gateway[WorkerMessageUnion, ServerMessageUnion]()
        self.worker_sessions: dict[ServerCallbacks, WorkerSkillSync] = {}
        conversations = ConversationBroker(self.gateway)
        self.coordinator = JobCoordinator(
            github,
            self.settings,
            plugins,
            database=database,
            results=self.results,
        )
        self._triage_task: asyncio.Task[None] | None = None
        self.service = ControlService(
            plugins,
            database=database,
        )
        self.tools = FlowToolService(
            github, database=database, console=self.console_store, control=self.service,
            read_rules=settings.flow_read_rules,
        )
        self.conversations = ConversationService(conversations, database=database, history_root=settings.history_root)
        self.files = FileService(self.gateway, database=database, rules=settings.file_share_rules)
        self.console = ConsoleSynchronizer(
            github, self.conversations, database=database, history_root=settings.history_root,
        )
        pulls = PullRequestService(
            github, self.service, batch_size=settings.reconcile_batch_size, database=database,
        )
        feedback = FeedbackService(github, settle_seconds=settings.settle_seconds, database=database)
        ci = CIService(github, database=database)
        self.reconciler = GitHubSync(
            database, capacity=settings.reconcile_concurrency, batch_size=settings.reconcile_batch_size,
        )
        self.reconciler.register(PR_SOURCE, pulls.handle)
        self.reconciler.register(CI, ci.handle)
        self.reconciler.register(DISCUSSIONS, feedback.handle)
        self.reconciler.discovery.extend((
            lambda: database_work(ConsoleSyncStore(database).refresh_issues),
            pulls.recover_merges,
        ))
        self.webhooks = WebhookConsumer(
            self.settings,
            github,
            database=database,
            plugins=plugins,
            notify_sync=self.reconciler.notify,
            request_skill_sync=self.request_skill_sync,
        )
        self.project_sync = ProjectSync(
            self.settings.projects,
            github,
            interval=self.settings.reconcile_interval_seconds,
            batch_size=self.settings.reconcile_batch_size,
            concurrency=self.settings.reconcile_concurrency,
            database=database,
        )
        self.label_sync = LabelSynchronizer(
            github, settings, recovery=IssueRecovery(settings, database, self.metrics),
        )
        self.database = database
        self.workers = WorkerStore(database)
        self.assignments = AssignmentStore(database)
        self.scheduler = TaskScheduler(ScheduleStore(database))
        self.scheduler.register(
            "assignment-expiry", interval=settings.worker_sweep_interval, handler=self._recover_assignments,
        )
        self.scheduler.register(
            "github-reconciliation", interval=settings.reconcile_interval_seconds, handler=self.reconciler.register_due,
        )
        self.reviews = ReviewStore(database)
        self.result_store = ResultStore(database)
        self.webhook_store = WebhookStore(database)
        self._tasks: list[asyncio.Task[None]] = []

    def blocked_ask_flows(self) -> set[tuple[str, str, int]]:
        """Collect occupied Flow heads to exclude from default-slot Ask placement."""
        return {key for connection in self.worker_sessions for key in connection.occupied_flows()}

    def request_skill_sync(self) -> None:
        """Wake connected sessions to refresh skills; new sessions sync on registration."""
        for skills in self.worker_sessions.values():
            skills.request()

    def create_flow_callbacks(self, worker: ServerCallbacks) -> ServerFlowCallbacks:
        session = worker.session
        renewals = PushCredentialRenewals(
            worker_id=worker.worker_id, epoch=worker.epoch, execute=worker.register.execute,
            assignments=worker.assignments, sign=self.coordinator.issue_push_secret,
            validate_active=worker.validate_active, matches_current=worker.matches_current,
            is_stopping=worker.is_stopping, session=session,
        )
        return ServerFlowCallbacks(
            worker_id=worker.worker_id, session=session, jobs=worker.jobs, tools=self.tools, renewals=renewals,
            conversations=self.conversations,
            matching_backends=partial(matching_backends, self.gateway, self.worker_sessions),
            validate_active=worker.validate_active, matches_current=worker.matches_current,
            is_stopping=worker.is_stopping,
        )

    async def serve_worker_session(
        self,
        worker_id: str,
        register: Register,
        session: Session[WorkerMessageUnion, ServerMessageUnion],
    ) -> None:
        """Mount server business callbacks, transferring connection cleanup to Gateway."""
        try:
            callbacks = ServerCallbacks(
                self.coordinator,
                worker_id=worker_id,
                register=register,
                session=session,
                database=self.database,
                results=self.results,
                heartbeat_interval=self.settings.worker_heartbeat_interval,
                heartbeat_timeout=self.settings.worker_heartbeat_timeout,
                poll_interval=self.settings.worker_poll_interval,
                metrics=self.metrics,
                blocked_ask_flows=self.blocked_ask_flows,
            )
            flow = self.create_flow_callbacks(callbacks)
            skills = WorkerSkillSync(callbacks, self.github)
            files = ServerFileCallbacks(
                worker_id=worker_id, session=session, files=self.files,
                matches_current=callbacks.matches_current, is_stopping=callbacks.is_stopping,
            )
        except BaseException:
            await session.close()
            raise
        self.worker_sessions[callbacks] = skills
        try:
            await self.gateway.serve(worker_id, session, flow, callbacks, files, skills, replace=True)
        finally:
            del self.worker_sessions[callbacks]
            try:
                await asyncio.gather(callbacks.aclose(), flow.aclose())
            finally:
                await files.aclose()

    def startup(self) -> None:
        self.database.init_db()
        listener = self.database.listener
        self.flow_events = FlowEventStream(listener.first_listen)
        self.service.plugins.register(self.flow_events)
        self.result_store.recover_claims()
        self.workers.recover_abandoned_assignments()
        self._tasks = [
            asyncio.create_task(listener.run(
                self.flow_events.notify_detail, self.flow_events.notify_resync, self.gateway.wake_all,
            )),
            asyncio.create_task(self.webhooks.run()),
            asyncio.create_task(self.notifications.run()),
            asyncio.create_task(self._migrate_history()),
            asyncio.create_task(self.console.run()),
            asyncio.create_task(self.project_sync.run()),
            asyncio.create_task(self.reconciler.run()),
            asyncio.create_task(self.label_sync.run()),
            asyncio.create_task(monitor_blocks(self.database, self.settings.worker_sweep_interval)),
            asyncio.create_task(PlacementService(self.database, self.github, self.settings).run()),
            asyncio.create_task(self.flow_scheduler.run(self.settings.worker_sweep_interval)),
            asyncio.create_task(self.scheduler.run()),
            asyncio.create_task(self._sweep_results()),
            asyncio.create_task(self._sweep_reviews()),
        ]
        local_bub = start_local_bub(
            self.serve_worker_session, model=self.settings.judge_model, api_key=self.settings.judge_api_key,
            api_base=self.settings.judge_api_base, reconnect_interval=self.settings.worker_poll_interval,
        )
        if local_bub is not None:
            self._tasks.append(local_bub)
        if self.settings.metrics_token and self.settings.metrics_token.get_secret_value():
            self._tasks.append(asyncio.create_task(poll_metrics(
                self.metrics, self.settings.database_url, self.settings.metrics_interval_seconds,
            )))
        self._settle_reviews()
        self._ready = True

    async def ready(self) -> bool:
        if not self._ready or self._readiness_lock.locked():
            return False
        async with self._readiness_lock:
            healthy = await database_ready(self.settings.database_url)
            return self._ready and healthy

    async def _migrate_history(self) -> None:
        """Run once at startup. Failed Attempts keep their inline bodies until the next startup."""
        migration = HistoryMigration(self.database)
        try:
            attempts = await database_work(migration.legacy_attempts)
        except (DatabaseError, PoolTimeout):
            logger.warning("Could not list inline Worker history for migration")
            return
        for flow_id, attempt_id in attempts:
            try:
                await database_work(migration.migrate_attempt, self.settings.history_root, flow_id, attempt_id)
            except (HistoryWriteError, ValueError, DatabaseError, PoolTimeout):
                logger.warning("Retaining inline history for Flow {} Attempt {}", flow_id, attempt_id)

    async def _recover_assignments(self) -> None:
        requeued, failed = await database_work(self.assignments.sweep_expired_assignments)
        self.metrics.expired.labels("requeued").inc(requeued)
        self.metrics.expired.labels("failed").inc(failed)
        if requeued or failed:
            logger.warning("expired worker assignments: {} requeued, {} failed", requeued, failed)

    async def _sweep_results(self) -> None:
        """Recover immediately at startup; network waits never hold the local scheduling loops."""
        async for _ in periodic(self.settings.worker_sweep_interval):
            try:
                await self.results.recover_pending_results(
                    concurrency=self.settings.result_recovery_concurrency,
                    batch_size=self.settings.result_recovery_batch_size,
                )
            except Exception:  # noqa: BLE001 -- a failed inbox query is retried next sweep
                logger.exception("result recovery sweep failed; retrying next sweep")

    def _settle_reviews(self) -> None:
        self.service.dispatch_pending_inputs()
        self.reviews.claim_due()

        if self._triage_task is None or self._triage_task.done():
            self._triage_task = asyncio.create_task(self._run_triage())

    async def _run_triage(self) -> None:
        try:
            batches = self.reviews.pending_triage()
        except Exception:  # noqa: BLE001 -- retry a temporarily unavailable database next sweep
            logger.exception("could not read pending review batches")
            return
        for batch in batches:
            judge = ReviewJudge(AskJobs(
                self.database, flow_id=batch.flow_id, batch_id=batch.id,
            ), timeout=self.settings.judge_timeout_seconds)
            try:
                await self.coordinator.triage(batch, judge)
            except JobPending:
                continue  # Other batches can enqueue while this job waits for a worker or result.
            except AskError as error:
                logger.warning("review Ask interrupted for batch {}: {}",
                               batch.id, error.failure.code)
            except Exception:  # noqa: BLE001 -- isolate unavailable providers/feedback batches
                logger.exception("review prerequisite interrupted; unfinished batch will be retried")

    async def _sweep_reviews(self) -> None:
        """Keep settle independent of both lease errors and slow remote receipt checks."""
        async for _ in periodic(self.settings.worker_sweep_interval, immediate=False):
            try:
                self._settle_reviews()
            except Exception:  # noqa: BLE001 -- a failed claim leaves durable deadlines to retry
                logger.exception("review settle sweep failed; retrying next sweep")

    async def receive_webhook(self, event_type: str, delivery_id: str, payload: dict, digest: str) -> None:
        await asyncio.to_thread(self.webhook_store.receive, delivery_id, event_type, payload, digest)
        self.webhooks.wakeup.set()

    async def shutdown(self) -> None:
        self._ready = False
        self.gateway.seal()
        try:
            self.reconciler.stop()
            tasks = list(self._tasks)
            if self._triage_task is not None:
                tasks.append(self._triage_task)
            for task in tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            try:
                await self.gateway.close(1012)
            finally:
                try:
                    await self.access.close()
                finally:
                    self.database.close()
