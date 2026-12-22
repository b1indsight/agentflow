"""GitHub event routing, deduplication, authorization, and feedback settling."""

from __future__ import annotations

from functools import singledispatchmethod

from loguru import logger

from app.controler.config import ServerSettings
from app.controler.review.feedback import discussion_update, ignored_feedback
from app.controler.workflow.service import ControlService
from app.domain.models import ReviewItemKind
from app.github.events import (
    Check,
    Feedback,
    GitHubEvent,
    IssueChange,
    PullChange,
    after_issue_cutoff,
)
from app.github.repositories import label_key
from app.persistence.database import Database
from app.persistence.flows import AttemptStore, FlowStore
from app.persistence.reconciliation import ReconcileStore
from app.persistence.reviews import ReviewStore
from app.persistence.webhooks import WebhookStore


class EventRouter:
    def __init__(
        self,
        service: ControlService,
        settings: ServerSettings,
        *,
        bot_login: str,
        database: Database,
    ) -> None:
        self.database = database
        self.flows = FlowStore(database)
        self.reconcile_store = ReconcileStore(database)
        self.reviews = ReviewStore(database)
        self.webhook_store = WebhookStore(database)
        self.service = service
        self.settings = settings
        self.bot_login = bot_login.casefold()

    def dispatch(self, event: GitHubEvent) -> None:
        """Apply one business handler under the caller's receipt transaction."""
        self._handle(event.fact, event)

    @singledispatchmethod
    def _handle(self, fact: object, event: GitHubEvent) -> None:
        if not event.sender.automated(self.bot_login):
            self.webhook_store.reserve(event.audit, None)

    @_handle.register
    def _ci(self, fact: Check, event: GitHubEvent) -> None:
        # Providers are usually bots. Only the scanner may schedule a revision.
        if self.webhook_store.reserve(event.audit, None) and fact.failed and fact.sha:
            self.reconcile_store.hint_ci(event.repository, fact.sha)

    @_handle.register
    def _issue(self, fact: IssueChange, event: GitHubEvent) -> None:
        if event.sender.automated(self.bot_login) or not self.webhook_store.reserve(event.audit, None):
            return
        repo = event.repository
        if fact.label is None or label_key(fact.label) != label_key(self.settings.trigger_label):
            return
        if event.action == "labeled":
            if event.sender.login not in self.settings.allowlist:
                logger.warning("trigger by non-allowlisted user {} ignored", event.sender.login)
                return
            self.service.create_flow(repo, fact.number, event.installation_id)
        elif event.action == "unlabeled":
            flow = self.flows.get_active_flow(repo, fact.number)
            if flow:
                self.service.cancel(flow)

    @_handle.register
    def _feedback(self, fact: Feedback, event: GitHubEvent) -> None:
        if event.sender.automated(self.bot_login):
            return
        if fact.number is None:
            raise ValueError("missing discussion number")
        conversation = event.audit.event_type == "issue_comment"
        review = event.audit.event_type == "pull_request_review"
        flow = self.flows.get_flow_by_pr(event.repository, fact.number)
        if conversation and flow is None and not fact.on_pr:
            flow = self.flows.get_active_flow(event.repository, fact.number)
        allowed = {"submitted", "edited", "dismissed"} if review else {"created", "edited", "deleted"}
        action = event.action
        if flow is None or action not in allowed or ignored_feedback(fact.author, fact.state, self.bot_login):
            self.webhook_store.reserve(event.audit, flow.id if flow else None)
            return
        authorized = event.sender.login in self.settings.allowlist and event.sender.login == fact.author.login
        if conversation and action == "created" and fact.body.strip() == "/flow stop":
            if not self.webhook_store.reserve(event.audit, flow.id) or not authorized:
                return
            cutoff = self.reviews.issue_comment_cutoff(flow) if fact.number == flow.issue_number else None
            if after_issue_cutoff(fact.created_at, cutoff):
                self.service.cancel(flow)
            return
        if fact.github_id is None:
            raise ValueError("missing feedback id")
        kind = (ReviewItemKind.CONVERSATION if conversation else
                ReviewItemKind.REVIEW_BODY if review else ReviewItemKind.INLINE)
        update = discussion_update(
            kind, fact.github_id, fact.author.login or "unknown", fact.body, fact.updated_at or self.database.now(),
            fact.state, action=action, authorized=authorized, inline=fact if kind is ReviewItemKind.INLINE else None,
        )
        self.reviews.ingest(
            flow.id, event, update, settle_seconds=self.settings.settle_seconds,
            submit_grace_seconds=self.settings.submit_grace_seconds,
        )

    @_handle.register
    def _pull_request(self, fact: PullChange, event: GitHubEvent) -> None:
        if event.action not in {"closed", "reopened", "synchronize"}:
            return
        if fact.number is None:
            raise ValueError("missing PR number")
        delivery = AttemptStore(self.database).get_delivery_by_pr(event.repository, fact.number)
        if delivery is None:
            return
        flow_id = delivery.flow_id
        if event.action == "closed":
            flow = self.flows.get_flow(flow_id)
            if flow is None:
                return
            if fact.merged is True:
                self.service.on_merged(flow, event)
            elif flow.current_attempt_id == delivery.attempt_id:
                self.service.on_closed(flow, event)
            else:
                self.webhook_store.reserve(event.audit, flow_id)
            return
        with self.flows.locked(flow_id) as context:
            if (self.webhook_store.using(context.database).reserve(event.audit, flow_id)
                    and context.matches(attempt_id=delivery.attempt_id)):
                self.reconcile_store.using(context.database).hint(flow_id)
