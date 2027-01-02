"""Exercise the admin list against real Flow and Attempt rows."""

from contextlib import nullcontext

import pytest
from typer.testing import CliRunner

from app import cli
from app.controler.workflow.service import ControlService
from app.domain.flow_policy import FlowEvent
from app.persistence.database import Database
from tests.flow_fixtures import apply_flow_event, bind_open_pr, open_flow, sql_exec


def test_flows_page_uses_selected_attempt(store, monkeypatch):
    # An archived row between live IDs must not consume an active slot. Resuming the
    # newest Flow leaves an old PR that a join on flow_id alone would still show.
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    service = ControlService(database=store.database)
    oldest = open_flow(store, 6, 16)
    direct = store.flows.create_flow("acme/lib", None, 42, task_content="private")
    history = open_flow(store, 8, 18)
    sql_exec(store, "UPDATE attempts SET revision_cycles=1 WHERE flow_id=%s", (history.id,))
    service.cancel(history)
    sql_exec(store, "UPDATE flows SET history_only=TRUE WHERE id=%s", (history.id,))
    latest = store.flows.create_flow("owner/repo", 9, 42)
    bind_open_pr(store, latest, latest.initial_branch, 7)
    service.cancel(latest)
    resumed = service.resume(store.flows.get_flow(latest.id), expected_attempt_id=latest.required_attempt_id)
    apply_flow_event(store, resumed, FlowEvent.JOB_CLAIMED)
    sql_exec(store, "UPDATE attempts SET revision_cycles=2 WHERE id=%s", (resumed.required_attempt_id,))

    def listing(*args):
        result = CliRunner().invoke(cli.app, ["flows", *args], catch_exceptions=False)
        assert result.exit_code == 0, result.output
        return result

    active = ["--active", "--limit", "2"]
    first = listing(*active)
    assert first.stdout.splitlines() == [
        f"[{latest.id}] owner/repo#9 running    - cycles=2",
        f"[{direct.id}] acme/lib queued     - cycles=0",
    ]
    assert first.stderr.strip() == f"agentflow flows --active --limit 2 --before-id {direct.id}"
    unfiltered = listing("--limit", "2")
    assert unfiltered.stdout.splitlines()[1] == f"[{history.id}] owner/repo#8 archived   PR#18 cycles=1 [历史只读]"
    assert unfiltered.stderr.strip() == f"agentflow flows --limit 2 --before-id {history.id}"
    assert not listing("--limit", "4").stderr
    assert not listing("--before-id", str(oldest.id)).output
    store.flows.create_flow("owner/repo", 10, 42)
    last = listing(*active, "--before-id", str(direct.id))
    assert last.stdout == f"[{oldest.id}] owner/repo#6 review     PR#16 cycles=0\n"
    assert not last.stderr


@pytest.mark.parametrize("size", [1, 52])
def test_flows_one_query_per_page(store, monkeypatch, size):
    # Count reads after startup so per-row Attempt and delivery lookups cannot hide
    # behind a bounded stdout or a constant amount of schema initialization.
    monkeypatch.setattr(cli, "_store", lambda: nullcontext(store))
    queries = []
    original = Database._query

    def traced(self, *args, **kwargs):
        result = original(self, *args, **kwargs)
        queries.append(len(result) if isinstance(result, list) else 1)
        return result

    store.flows.set_quota(size)
    for _ in range(size):
        store.flows.create_flow("owner/repo", None, 42, task_content="task")
    monkeypatch.setattr(Database, "_query", traced)
    result = CliRunner().invoke(cli.app, ["flows"], catch_exceptions=False)
    assert result.exit_code == 0
    assert queries == [min(size, 51)]
    assert len(result.stdout.splitlines()) == min(size, 50)


@pytest.mark.parametrize("option,value", [
    ("--limit", 0), ("--limit", 201), ("--before-id", 0), ("--before-id", 2**63),
])
def test_flows_invalid_bounds_before_database(monkeypatch, option, value):
    monkeypatch.setattr(cli, "_store", lambda: pytest.fail("unexpected database access"))
    assert CliRunner().invoke(cli.app, ["flows", option, str(value)]).exit_code == 2
