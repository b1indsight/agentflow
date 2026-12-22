
import pytest

from app.controler.config import ServerSettings
from app.controler.events.webhooks import WebhookConsumer
from app.controler.github_sync.issues import IssueService
from app.controler.github_sync.triggers import ReceiptContext
from app.controler.workflow.creation import FlowService
from app.domain.models import ArchiveReason, DeliveryState, FlowState
from app.github.webhooks import normalize_webhook
from app.persistence.activity import ActivityStore
from app.persistence.console_sync import ConsoleSyncStore
from app.persistence.store import Store
from tests.flow_fixtures import sql_exec
from tests.workspace_fixtures import register_worker


class DeliveryFixture(ReceiptContext):
    def dispatch(self, event):
        self.label_present = event.action == "labeled" if IssueService.eligible(event, self.settings, self.bot_login) else None
        return WebhookConsumer.dispatch(self, event)


@pytest.fixture
def router(store: Store, service) -> DeliveryFixture:
    settings = ServerSettings.model_construct(
        database_url="postgresql://localhost/test",
        allowlist=["alice"], github_webhook_secret="webhook-secret", host="test", port=0,
        trigger_label="flow",
        settle_seconds=75.0,
        submit_grace_seconds=15.0,
    )
    return DeliveryFixture(
        service,
        settings,
        bot_login="agentflow-bot[bot]",
        database=store.database,
    )


def issue_event(*, action: str, sender: str = "alice") -> dict:
    return {
        "action": action,
        "label": {"name": "flow"},
        "repository": {"full_name": "owner/repo"},
        "issue": {"number": 7},
        "sender": {"login": sender},
        "installation": {"id": 42},
    }


@pytest.mark.parametrize("label", ["flow", "Flow"])
async def test_allowed_label_creates_one_flow_and_job(
    router: DeliveryFixture, store: Store, label: str,
) -> None:
    payload = issue_event(action="labeled")
    payload["label"]["name"] = label

    router.dispatch(normalize_webhook("issues", "delivery-1", payload))
    router.dispatch(normalize_webhook("issues", "delivery-1", payload))

    flow = store.flows.get_active_flow("owner/repo", 7)
    assert flow is not None
    assert flow.state is FlowState.QUEUED
    register_worker(store, "worker-1", repo=flow.repo)
    assert store.assignments.assign_job("worker-1", "assignment-1") is not None
    assert store.assignments.assign_job("worker-1", "assignment-2") is None


async def test_bot_and_non_allowlisted_users_do_not_trigger(
    router: DeliveryFixture, store: Store,
) -> None:
    router.dispatch(normalize_webhook("issues", "bot-delivery", issue_event(action="labeled", sender="AgentFlow-bot[bot]")))
    router.dispatch(normalize_webhook("issues", "outsider-delivery", issue_event(action="labeled", sender="mallory")))

    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert store.webhooks.event_seen("bot-delivery") is False
    assert store.webhooks.event_seen("outsider-delivery") is True


@pytest.mark.parametrize("label", ["flow", "Flow"])
async def test_unlabel_and_stop_comment_cancel_active_flow(
    router: DeliveryFixture, store: Store, label: str,
) -> None:
    router.dispatch(normalize_webhook("issues", "create-1", issue_event(action="labeled")))
    source = store.flows.list_flows()[0]
    creator = FlowService(store.database)
    first = creator.create_flow(source.repo, None, 42, task_content="first", depends_on=[source.id])
    assert first is not None
    unlabel = issue_event(action="unlabeled")
    unlabel["label"]["name"] = label
    router.dispatch(normalize_webhook("issues", "cancel-1", unlabel))
    waiter = store.flows.get_flow(first.id)
    assert waiter is not None and waiter.archive_reason is ArchiveReason.ABANDONED
    cancelled = store.flows.get_flow(source.id)
    assert cancelled is not None
    assert cancelled.state is FlowState.ARCHIVED
    assert cancelled.archive_reason is ArchiveReason.ABANDONED

    replacement = store.flows.create_flow("owner/repo", 7, installation_id=42)
    second = creator.create_flow(source.repo, None, 42, task_content="second", depends_on=[replacement.id])
    assert second is not None
    stop_payload = {
        "action": "created",
        "repository": {"full_name": "owner/repo"},
        "issue": {"number": 7},
        "comment": {"id": 77, "body": "/flow stop", "user": {"login": "alice"}},
        "sender": {"login": "alice"},
    }
    router.dispatch(normalize_webhook("issue_comment", "cancel-2", stop_payload))

    waiter = store.flows.get_flow(second.id)
    assert waiter is not None and waiter.archive_reason is ArchiveReason.ABANDONED
    stopped = store.flows.get_flow(replacement.id)
    assert stopped is not None
    assert stopped.state is FlowState.ARCHIVED
    assert stopped.archive_reason is ArchiveReason.ABANDONED


@pytest.mark.parametrize(("sender", "author"), [("mallory", "mallory"), ("alice", "mallory"), ("mallory", "alice")])
def test_unauthorized_stop_cannot_cancel_dependency_chain(router, store, sender, author):
    # A public Issue comment can otherwise retire even tasks without an Issue.
    root = store.flows.create_flow("owner/repo", 7, 42)
    child = FlowService(store.database).create_flow(
        root.repo, None, 42, task_content="wait", depends_on=[root.id],
    )
    payload = issue_event(action="created", sender=sender)
    payload["comment"] = {"id": 77, "body": "/flow stop", "user": {"login": author}}
    router.dispatch(normalize_webhook("issue_comment", "unauthorized-stop", payload))
    assert store.webhooks.event_seen("unauthorized-stop")
    assert store.flows.get_flow(root.id) == root
    assert store.flows.get_flow(child.id) == child


def test_late_pr_events_cannot_reach_history_or_replacement(router, store, service):
    # PR conversation commands arrive as issue_comment. A missed PR lookup must
    # not be retried against an active Issue, even if its number would match.
    old = store.flows.create_flow("owner/repo", 7, 42)
    delivery = store.attempts.bind_delivery(old.required_attempt_id, old.initial_branch)
    delivery.pr_number, delivery.state = 17, DeliveryState.OPEN
    store.attempts.update_delivery(delivery)
    service.cancel(old)
    sql_exec(store, "UPDATE flows SET history_only=true,is_issue_owner=false WHERE id=%s", (old.id,))
    current = store.flows.create_flow(old.repo, 7, 42)
    unrelated = store.flows.create_flow(old.repo, 17, 42)
    sql_exec(store, "UPDATE console_sync SET pending=false,dirty=false")
    sync = ConsoleSyncStore(store.database)
    archived = ActivityStore(store.database)
    before = archived.page(old.id)
    pr = {"number": 17, "merged": True, "merged_at": old.created_at.isoformat(), "merge_commit_sha": "a" * 40}
    merge = {"repository": {"full_name": old.repo}, "action": "closed", "pull_request": pr}
    comment = {"repository": merge["repository"], "action": "created", "sender": {"login": "alice"},
               "issue": {"number": 17, "pull_request": {}},
               "comment": {"id": 99, "body": "/flow stop", "user": {"login": "alice"},
                           "created_at": current.created_at.isoformat()}}
    for kind, payload in (("pull_request", merge), ("issue_comment", comment)):
        event = normalize_webhook(kind, f"late-{kind}", payload)
        router.dispatch(event)
        sync.observe_webhook(event.console)
    assert store.flows.get_flow(current.id) == current
    assert store.flows.get_flow(unrelated.id) == unrelated
    assert archived.page(old.id) == before
    assert sync.claim() is None
    router.dispatch(normalize_webhook("issue_comment", "current-stop", {**comment, "issue": {"number": 7}}))
    assert store.flows.get_flow(current.id).state is FlowState.ARCHIVED


@pytest.mark.parametrize("author", ["reviewer", "AgentFlow-bot[bot]"])
async def test_review_comment_targets_current_attempt(
    router: DeliveryFixture, store: Store, monkeypatch, author: str,
) -> None:
    flow = store.flows.create_flow("owner/repo", 7, installation_id=42)
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, f"flow/{flow.id}")
    delivery.pr_number = 17
    delivery.state = DeliveryState.OPEN
    store.attempts.update_delivery(delivery)

    payload = {
        "action": "created",
        "repository": {"full_name": "owner/repo"},
        "pull_request": {"number": 17},
        "comment": {
            "id": 101,
            "body": "Please add a bound.",
            "user": {"login": author},
            "path": "app/worker/runtime.py",
            "line": 40,
            "original_commit_id": "abc123",
            "diff_hunk": "@@ -40 +40 @@",
        },
        "sender": {"login": "reviewer"},
    }

    router.dispatch(normalize_webhook("pull_request_review_comment", "review-1", payload))

    items = store.reviews.pending(flow.id)
    assert store.webhooks.event_seen("review-1")
    assert items == []
    assert (store.reconcile.feedback_get(flow.id, "threads") is not None) == (author == "reviewer")
    assert not store.reviews.claim_due()
