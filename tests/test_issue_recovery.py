"""Periodic discovery of first-time Issue triggers, including races with real receipts."""

import asyncio
from types import SimpleNamespace

import pytest

from app.controler.workflow.creation import FlowService
from app.github import GitHubApp, GitHubError, GitHubErrorKind, Repository
from tests.github import github_settings, install_client, patch_bot_app
from tests.test_repository_labels import remote_inventory
from tests.webhook_fixtures import consumer, receive


def change(login="alice", *, action="LabeledEvent", kind="User", label="trigger"):
    return {"__typename": action, "label": {"id": label}, "actor": {"__typename": kind, "login": login}}


def issue(number, *events, before=None, **overrides):
    return {
        "number": number, "state": "OPEN", "updatedAt": "2027-01-02T00:00:00Z",
        "labels": {"nodes": [{"name": "Flow", "id": "trigger"}]},
        "timelineItems": {"nodes": list(events),
                          "pageInfo": {"hasPreviousPage": bool(before), "startCursor": before}},
        **overrides,
    }


@pytest.fixture
def inventory(server_runtime, tmp_path, monkeypatch):
    github = GitHubApp(github_settings(tmp_path))
    runtime = server_runtime(github=github, settings={"allowlist": ["alice", "agentflow-bot[bot]"]})
    remote_inventory(monkeypatch, github, ["owner/repo"])
    patch_bot_app(monkeypatch)
    state = SimpleNamespace(runtime=runtime, pages={None: ([7], None)}, evidence={(7, None): issue(7, change())},
                            requests=[], definitions=[])

    async def query(document, variables):
        assert (variables["owner"], variables["name"]) == ("owner", "repo")
        repo = {"nameWithOwner": "owner/repo", "isArchived": False}
        if "number" in variables:
            key = variables["number"], variables["before"]
            state.requests.append(key)
            if isinstance(state.evidence[key], Exception):
                raise state.evidence[key]
            repo["issue"] = state.evidence[key]
        else:
            assert "states:[OPEN]" in document and variables["label"] == "flow"
            numbers, after = state.pages[variables["cursor"]]
            repo["issues"] = {"nodes": [{"number": n} for n in numbers],
                              "pageInfo": {"hasNextPage": bool(after), "endCursor": after}}
        return {"repository": repo}

    async def ensure(repo, definitions):
        state.definitions.append(repo.full_name)
        return ()

    monkeypatch.setattr(Repository, "ensure_labels", ensure)
    install_client(monkeypatch, lambda _, **kwargs: SimpleNamespace(async_graphql=query))
    return state


async def test_recovers_once_across_pages_and_daily_definition_cache(inventory, store, service):
    sync = inventory.runtime.label_sync
    inventory.pages = {None: ([1, 2], "next"), "next": ([7], None)}
    service.cancel(store.flows.create_flow("owner/repo", 1, 42))
    store.flows.create_flow("owner/repo", 2, 42)
    inventory.evidence[7, None] = issue(7, change(label="other"), before="earlier")
    inventory.evidence[7, "earlier"] = issue(7, change())
    await sync.sweep()
    flow = store.flows.get_active_flow("owner/repo", 7)
    assert flow.installation_id == 42 and len(store.jobs.list_jobs(flow.id)) == 1
    assert store.flows.get_active_flow("owner/repo", 1) is None
    inventory.pages["next"] = ([7, 8], None)
    inventory.evidence[8, None] = issue(8, change())
    await sync.sweep()
    assert inventory.requests == [(7, None), (7, "earlier"), (8, None)]
    assert inventory.definitions == ["owner/repo"]
    assert store.database.scalar("SELECT count(*) FROM flows") == 4
    assert b'agentflow_issue_repair_last_timestamp_seconds{outcome="recovered"}' in inventory.runtime.metrics.render()


@pytest.mark.parametrize("snapshot", [
    issue(7), issue(7, change(), change("mallory")), issue(7, change(), change(kind="Bot")),
    issue(7, change("agentflow-bot[bot]")), issue(7, change(), change(action="UnlabeledEvent")),
    issue(7, change(), change() | {"actor": None}), issue(7, change(), state="CLOSED"),
    issue(7, change(), labels={"nodes": []}), issue(7, change(label="deleted")),
    issue(7, change(label="other"), before="earlier"), issue(8, change()),
])
async def test_requires_live_label_and_latest_authorized_actor(inventory, store, snapshot):
    inventory.evidence[7, None] = snapshot
    inventory.evidence[7, "earlier"] = issue(7, change(), updatedAt="2027-01-02T00:10:00Z")
    await inventory.runtime.label_sync.sweep()
    assert inventory.requests and not store.database.exists("SELECT 1 FROM flows")
    assert b'outcome="failed"' not in inventory.runtime.metrics.render()


async def test_failed_evidence_does_not_hide_siblings_and_quota_is_rechecked(inventory, store, service):
    store.flows.set_quota(1)
    inventory.pages[None] = ([7, 8], None)
    inventory.evidence[7, None] = GitHubError(GitHubErrorKind.TRANSIENT, "test")
    inventory.evidence[8, None] = issue(8, change())
    sync = inventory.runtime.label_sync
    await sync.sweep()
    assert b'agentflow_issue_repair_last_timestamp_seconds{outcome="failed"}' in inventory.runtime.metrics.render()
    existing = store.flows.get_active_flow("owner/repo", 8)
    inventory.evidence[7, None] = issue(7, change())
    await sync.sweep()
    assert store.database.scalar("SELECT count(*) FROM flows") == 1
    service.cancel(existing)
    await sync.sweep()
    assert store.flows.get_active_flow("owner/repo", 7)
    assert store.database.scalar("SELECT count(*) FROM flows") == 2


async def test_rate_limit_defers_scan(inventory, store):
    inventory.evidence[7, None] = GitHubError(GitHubErrorKind.RATE_LIMITED, "test", retry_after="600")
    assert await inventory.runtime.label_sync.sweep() >= 600
    assert not store.database.exists("SELECT 1 FROM flows")


async def test_pending_receipt_takes_precedence(inventory, store, current_issue_labels):
    receive(store.webhooks)
    await inventory.runtime.label_sync.sweep()
    assert not store.database.exists("SELECT 1 FROM flows")
    assert await asyncio.to_thread(consumer(store).sweep) == 1
    await inventory.runtime.label_sync.sweep()
    assert store.database.scalar("SELECT count(*) FROM flows") == 1


async def test_blocked_issue_only_defers_its_own_recovery(inventory, store):
    receive(store.webhooks)
    store.webhooks.fail(store.webhooks.claim(), "GitHubError", permanent=True)
    inventory.pages = {None: ([7, 8], None)}
    inventory.evidence[8, None] = issue(8, change())
    await inventory.runtime.label_sync.sweep()
    assert store.flows.get_active_flow("owner/repo", 7) is None
    assert store.flows.get_active_flow("owner/repo", 8) is not None
    assert store.webhooks.list()[0].state == "blocked"


async def test_late_webhook_after_repair_does_not_start_another_job(inventory, store, current_issue_labels):
    await inventory.runtime.label_sync.sweep()
    flow = store.flows.get_active_flow("owner/repo", 7)
    receive(store.webhooks)
    assert await asyncio.to_thread(consumer(store).sweep) == 1
    assert store.flows.get_active_flow("owner/repo", 7).id == flow.id
    assert len(store.jobs.list_jobs(flow.id)) == 1


async def test_concurrent_webhook_and_repair_share_reservation(store, service):
    repair = FlowService(store.database).recover_missing_issue
    results = await asyncio.gather(*(asyncio.to_thread(create, "owner/repo", 7, 42)
                                     for create in (repair, service.create_flow, repair)))
    assert sum(flow is not None for flow in results) == 1
    flow = store.flows.get_active_flow("owner/repo", 7)
    assert len(store.jobs.list_jobs(flow.id)) == 1
