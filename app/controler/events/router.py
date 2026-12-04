"""GitHub event routing, deduplication, authorization, and feedback settling."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from loguru import logger

from app.controler.config import ServerSettings
from app.controler.workflow.service import ControlService
from app.domain.models import ReviewItemKind
from app.domain.review_models import FeedbackUpdate
from app.github.checks import FAILED_CONCLUSIONS, FAILED_STATUSES
from app.persistence.attempts import AttemptStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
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

    def dispatch(self, event_type: str, delivery_id: str, payload: dict) -> None:
        """Apply DB-only event transitions; callers may bind one outer transaction."""
        # Merge is a PR fact, including bot-authored events, and owns its atomic reservation.
        if event_type == "pull_request":
            self._on_pull_request(delivery_id, payload)
            return
        if event_type in {"check_run", "status"}:
            # CI providers are normally bots. Their events wake a read of the current PR.
            if not self.webhook_store.record_event(delivery_id, event_type, None, payload):
                return
            if event_type == "check_run":
                check = payload.get("check_run") or {}
                if (payload.get("action") != "completed"
                        or (check.get("conclusion") or "").upper() not in FAILED_CONCLUSIONS):
                    return
                sha = check.get("head_sha")
            else:
                if (payload.get("state") or "").upper() not in FAILED_STATUSES:
                    return
                sha = payload.get("sha")
            if sha:
                self.reconcile_store.hint_ci(payload["repository"]["full_name"], sha)
            return
        sender = (payload.get("sender") or {}).get("login", "")
        if sender.casefold() == self.bot_login or (payload.get("sender") or {}).get("type") == "Bot":
            return
        if event_type in {"issue_comment", "pull_request_review", "pull_request_review_comment"}:
            self._on_feedback(event_type, delivery_id, payload)
            return
        if not self.webhook_store.record_event(delivery_id, event_type, None, payload):
            return
        handler = {
            "issues": self._on_issues,
        }.get(event_type)
        if handler:
            handler(payload)

    def _on_issues(self, payload: dict) -> None:
        action = payload.get("action")
        label = (payload.get("label") or {}).get("name")
        repo = payload["repository"]["full_name"]
        issue_number = payload["issue"]["number"]
        actor = (payload.get("sender") or {}).get("login", "")
        installation_id = (payload.get("installation") or {}).get("id")
        trigger = isinstance(label, str) and label.casefold() == self.settings.trigger_label.casefold()
        if action == "labeled" and trigger:
            if actor not in self.settings.allowlist:
                logger.warning("trigger by non-allowlisted user {} ignored", actor)
                return
            self.service.create_flow(
                repo, issue_number, installation_id, base_branch=payload["repository"].get("default_branch"),
                issue_title=payload["issue"].get("title"),
            )
        elif action == "unlabeled" and trigger:
            flow = self.flows.get_active_flow(repo, issue_number)
            if flow:
                self.service.cancel(flow)

    def _on_feedback(self, event_type: str, delivery_id: str, payload: dict) -> None:
        """Parse one event, then atomically hand its identity and content to the review store."""
        repo = payload["repository"]["full_name"]
        conversation = event_type == "issue_comment"
        review = event_type == "pull_request_review"
        number = payload["issue" if conversation else "pull_request"]["number"]
        flow = self.flows.get_flow_by_pr(repo, number)
        if conversation and flow is None and "pull_request" not in payload["issue"]:
            flow = self.flows.get_active_flow(repo, number)
        action = payload.get("action")
        allowed = (
            {"submitted", "edited", "dismissed"} if review else {"created", "edited", "deleted"}
        )
        item = payload.get("review" if review else "comment") or {}
        author = item.get("user") or {}
        if (
            flow is None
            or action not in allowed
            or author.get("type") == "Bot"
            or (author.get("login") or "").casefold() == self.bot_login
        ):
            self.webhook_store.record_event(delivery_id, event_type, flow.id if flow else None, payload)
            return
        body = item.get("body") or ""
        if conversation and action == "created" and body.strip() == "/flow stop":
            if not self.webhook_store.record_event(delivery_id, event_type, flow.id, payload):
                return
            # A shared Issue command needs the same creation boundary as ordinary feedback.
            cutoff = self.reviews.issue_comment_cutoff(flow) if number == flow.issue_number else None
            if cutoff is not None:
                timestamp = item.get("created_at")
                if not isinstance(timestamp, str):
                    return
                created = datetime.fromisoformat(timestamp)
                if created.tzinfo is None or created < cutoff:
                    return
            self.service.cancel(flow)
            return
        sender = (payload.get("sender") or {}).get("login", "")
        authorized = sender in self.settings.allowlist and sender == author.get("login")
        signal: Literal["discussion", "request_changes"] = "discussion"
        deleted = action in {"deleted", "dismissed"} or (review and item.get("state") == "approved")
        if authorized and review and action == "submitted" and item.get("state") == "changes_requested":
            signal = "request_changes"
        timestamp = item.get("updated_at")
        if timestamp is None and action in {"created", "submitted"}:
            timestamp = item.get("submitted_at") if review else item.get("created_at")
        update = FeedbackUpdate(
            kind=(
                ReviewItemKind.CONVERSATION
                if conversation
                else ReviewItemKind.REVIEW_BODY
                if review
                else ReviewItemKind.INLINE
            ),
            github_id=item["id"],
            author=author.get("login", "unknown"),
            body="" if deleted else body,
            deleted=deleted,
            updated_at=datetime.fromisoformat(timestamp) if timestamp else self.database.now(),
            signal=signal,
            submitted=review and action == "submitted",
            path=item.get("path"),
            original_commit_id=item.get("original_commit_id"),
            diff_hunk=item.get("diff_hunk"),
        )
        if self.reviews.ingest(
            flow.id,
            delivery_id,
            event_type,
            payload,
            update,
            settle_seconds=self.settings.settle_seconds,
            submit_grace_seconds=self.settings.submit_grace_seconds,
        ):
            self.service.notify_jobs()

    def _on_pull_request(self, delivery_id: str, payload: dict) -> None:
        pull_request = payload.get("pull_request") or {}
        action = payload.get("action")
        if action not in {"closed", "reopened", "synchronize"}:
            return
        repo = payload["repository"]["full_name"]
        delivery = AttemptStore(self.database).get_delivery_by_pr(repo, pull_request["number"])
        if delivery is None:
            return
        flow_id = delivery.flow_id
        if action == "closed":
            flow = self.flows.get_flow(flow_id)
            if flow is None:
                return
            if pull_request.get("merged") is True:
                self.service.on_merged(flow, delivery_id, payload)
            elif flow.current_attempt_id == delivery.attempt_id:
                self.service.on_closed(flow, delivery_id, payload)
            else:
                self.webhook_store.record_event(delivery_id, "pull_request", flow_id, payload)
            return
        with self.flows.locked(flow_id) as context:
            if (self.webhook_store.using(context.database).record_event(delivery_id, "pull_request", flow_id, payload)
                    and context.matches(attempt_id=delivery.attempt_id)):
                self.reconcile_store.using(context.database).hint(flow_id)
