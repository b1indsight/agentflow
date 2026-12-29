"""Construct deliveries at the HTTP, inbox or transactional dispatch boundary."""

import hashlib
import hmac
import json
from types import SimpleNamespace

import httpx

from app.controler.events.webhooks import WebhookConsumer
from app.controler.github_sync.issues import IssueService
from app.controler.github_sync.triggers import ReceiptContext
from app.controler.http.api import create_app
from app.plugins import get_plugin_manager
from tests.github import RecordingGitHub


def webhook_client(runtime):
    app = create_app(runtime)
    app.state.runtime, app.state.metrics = runtime, runtime.metrics
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


def signed_headers(body: bytes) -> dict[str, str]:
    return {"X-GitHub-Event": "issues", "X-GitHub-Delivery": "receipt-1",
            "X-Hub-Signature-256": "sha256=" + hmac.new(
                b"webhook-secret", body, hashlib.sha256).hexdigest()}


class DeliveryFixture(ReceiptContext):
    def dispatch(self, event):
        self.label_present = event.action == "labeled" if IssueService.eligible(event, self.settings, self.bot_login) else None
        return WebhookConsumer.dispatch(self, event)


def issue_event(*, action: str, sender: str = "alice", number: int = 7) -> dict:
    return {
        "action": action,
        "label": {"name": "flow"},
        "repository": {"full_name": "owner/repo"},
        "issue": {"number": number},
        "sender": {"login": sender},
        "installation": {"id": 42},
    }


def settings():
    return SimpleNamespace(
        allowlist=["alice"], trigger_label="flow",
        settle_seconds=75, submit_grace_seconds=15,
    )


def payload(number=7):
    return issue_event(action="labeled", number=number)


def receive(inbox, delivery="one", body=None):
    body = payload() if body is None else body
    return inbox.receive(delivery, "issues", body, hashlib.sha256(json.dumps(body).encode()).hexdigest())


def consumer(store, request_skill_sync=lambda: None, *, plugins=None):
    return WebhookConsumer(
        settings(),
        RecordingGitHub(),
        database=store.database,
        plugins=get_plugin_manager() if plugins is None else plugins,
        request_skill_sync=request_skill_sync,
    )
