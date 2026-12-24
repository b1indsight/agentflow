import asyncio
import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager, nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from app.controler.config import ServerSettings
from app.controler.runtime import ServerRuntime
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain import models
from app.domain.models import CodingOutput
from app.github import Installation, Issue, PullRequest, Repository, ReviewThread
from app.github import repositories as repo_api
from app.github.models import pull_requests as pr_api
from app.github.models import threads as thread_api
from app.persistence.activity import ActivityStore
from app.persistence.database import Database
from app.persistence.flows import FlowStore
from app.persistence.store import Store
from app.worker import resources
from tests import github as github_fakes
from tests.flow_fixtures import enqueue_job, open_flow
from tests.github import RecordingGitHub
from tests.worker_cpu import fixed_cpu
from tests.workspace_fixtures import register_worker, report_settled


@pytest.fixture(autouse=True)
def worker_cpu(monkeypatch):
    """Sampler tests can restore the real calculation with synthetic inputs."""
    original = resources._cpu
    monkeypatch.setattr(resources, "_cpu", fixed_cpu)
    return original


def pytest_exception_interact(node, call, report):
    """Annotate CI failures without publishing parameter values, captured logs or locals."""
    if os.getenv("GITHUB_ACTIONS") != "true" or not report.failed or call.excinfo is None:
        return
    name = node.name.partition("[")[0]
    if not name.isidentifier() or not node.path.stem.isidentifier():
        return
    line = next((entry.lineno + 1 for entry in reversed(call.excinfo.traceback)
                 if entry.path == node.path), None)
    location = f"{node.path.name}:{line}" if line else node.path.name
    print(f"\n::error::{location} {name} ({call.when}) failed with {call.excinfo.typename}", flush=True)


@pytest.fixture(scope="session", autouse=True)
def system_git():
    # On macOS /usr/bin/git launches the selected developer tool on every call.
    if sys.platform != "darwin" or shutil.which("git") != "/usr/bin/git":
        yield
        return
    git = subprocess.check_output(["xcrun", "--find", "git"], text=True).strip()
    with pytest.MonkeyPatch.context() as patch:
        paths = os.get_exec_path()
        index = next(i for i, path in enumerate(paths) if os.path.normpath(path) == "/usr/bin")
        paths.insert(index, os.path.dirname(git))
        patch.setenv("PATH", os.pathsep.join(paths))
        yield


@pytest.fixture
def offline_gh(tmp_path_factory, monkeypatch):
    """Satisfy Worker preflight for scripted agents without invoking a host GitHub CLI."""
    directory = tmp_path_factory.mktemp("offline-gh")
    gh = directory / "gh"
    gh.write_text("#!/bin/sh\necho 'unexpected gh call in offline test' >&2\nexit 1\n")
    gh.chmod(0o700)
    monkeypatch.setenv("PATH", f"{directory}{os.pathsep}{os.environ['PATH']}")


@pytest.fixture
def fast_server_poll(monkeypatch):
    # Keep the real MCP socket, HTTP exchanges and shutdown. Only accelerate Uvicorn's
    # polling and drain intervals, leaving application sleeps and deadlines unchanged.
    import uvicorn.server

    class ServerLoop:
        def __getattr__(self, name):
            return getattr(asyncio, name)

        async def sleep(self, delay):
            await asyncio.sleep(min(delay, 0.001))

    monkeypatch.setattr(uvicorn.server, "asyncio", ServerLoop())


@pytest.fixture(scope="session")
async def coding_seed(tmp_path_factory):
    """Snapshot an initialized bot checkout. Only the immutable hook runs from the template."""
    from app.worker.workspace.git_identity import configure_git_identity
    from tests.test_vcs import _git, _git_fixture, copy_git

    templates = {}
    for scenario, base in (("initial", "main"), ("revision", "main"), ("remote", "trunk")):
        template = templates[scenario] = tmp_path_factory.mktemp(scenario)
        seed, _ = _git_fixture(template, base)
        if scenario == "revision":
            _git("checkout", "-b", "flow/1", cwd=seed)
            (seed / "initial.txt").write_text("published by the first agent\n")
            _git("add", "initial.txt", cwd=seed)
            _git("commit", "-m", "Initial delivery", cwd=seed)
            _git("push", "origin", "flow/1", cwd=seed)
            _git("checkout", base, cwd=seed)
            # Answer-only turns must start without a configured bot identity.
            templates["answer"] = tmp_path_factory.mktemp("answer")
            copy_git(template, templates["answer"])
        if scenario == "initial":
            (seed / "AGENTS.md").write_text("Run tests.")
            _git("add", "AGENTS.md", cwd=seed)
            _git("commit", "-m", "conventions", cwd=seed)
            _git("push", "origin", base, cwd=seed)
        await configure_git_identity(seed, "agentflow[bot]", 7654321)

    def install(tmp_path, root, scenario):
        seed, remote = copy_git(templates[scenario], tmp_path)
        target = root / "repos/owner/repo"
        target.parent.mkdir(parents=True)
        shutil.move(seed, target)
        return remote

    return install


@pytest.fixture
def recording_resources(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(repo_api, "fetch_repository", github_fakes.record_fetch_repository)
    monkeypatch.setattr(repo_api, "fetch_ref", github_fakes.record_fetch_ref)
    monkeypatch.setattr(Installation, "create_push_capability", github_fakes.record_create_push_capability)
    monkeypatch.setattr(Repository, "compare_commits", github_fakes.RecordingRepository.compare_commits)
    monkeypatch.setattr(pr_api, "find_pull_request_by_head", github_fakes.record_find_pull_request_by_head)
    monkeypatch.setattr(pr_api, "open_pull_request", github_fakes.record_open_pull_request)
    monkeypatch.setattr(thread_api, "list_review_threads", github_fakes.record_list_review_threads)
    monkeypatch.setattr(thread_api, "fetch_threads", github_fakes.record_fetch_threads)
    for resource in (Issue, PullRequest):
        for method in ("comment", "find_comment", "fetch_labels", "add_label", "remove_label"):
            monkeypatch.setattr(resource, method, getattr(github_fakes.RecordingIssue, method))
    for method in ("refetch", "fetch_comments"):
        monkeypatch.setattr(Issue, method, getattr(github_fakes.RecordingIssue, method))
    for method in ("refetch", "fetch_reviewers", "request_reviewers", "fetch_comments",
                   "fetch_reviews", "list_files", "list_review_comments"):
        monkeypatch.setattr(PullRequest, method, getattr(github_fakes.RecordingPullRequest, method))
    for method in ("fetch_comments", "refetch", "find_reply", "reply", "fetch_resolution", "resolve"):
        monkeypatch.setattr(ReviewThread, method, getattr(github_fakes.RecordingReviewThread, method))


@pytest.fixture(scope="session")
def schema_admin() -> Iterator[Database]:
    url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if not url:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is required for PostgreSQL integration tests")
    with closing(Database(url)) as admin:
        yield admin


def _assert_flow_ledgers(database: Database) -> None:
    """Verify committed rows through a separate connection after application teardown."""
    with database.connection() as connection:
        row = connection.execute("SELECT to_regclass('console_activity') AS name").fetchone()
        if not row or not row["name"]:
            return
        ids = [item["id"] for item in connection.execute("SELECT id FROM flows ORDER BY id")]
    flows = FlowStore(database)
    mismatches: dict[int, object] = {}
    for flow_id in ids:
        try:
            differences = flows.verify(flow_id)
        except ValueError as error:
            mismatches[flow_id] = str(error)
            continue
        if differences:
            mismatches[flow_id] = differences
    assert not mismatches, f"Flow rows diverge from their ledger: {mismatches}"


@contextmanager
def _schema(admin: Database) -> Iterator[Database]:
    schema = f"test_{uuid4().hex}"
    name = sql.Identifier(schema)
    with admin.connection() as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(name))
    try:
        # Prepared ledger queries must never cross schemas with different row types.
        url = make_conninfo(admin.database_url, options=f"-c search_path={schema}")
        with closing(Database(url)) as db:
            yield db
    finally:
        with admin.connection() as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(name))


def _reset_sql(db: Database) -> sql.Composed:
    """Build cleanup for this disposable schema only, before any test can change it."""
    tables = db.all(
        "SELECT schemaname, tablename FROM pg_tables WHERE schemaname = current_schema() "
        "AND tablename <> 'flowtool_schema_version' ORDER BY tablename"
    )
    names = [sql.Identifier(row["schemaname"], row["tablename"]) for row in tables]
    targets = sql.SQL(", ").join(names)
    if not db.exists("SELECT 1 WHERE current_setting('is_superuser') = 'on'"):
        return sql.SQL("TRUNCATE {} RESTART IDENTITY").format(targets)

    # Rewriting every index on TRUNCATE dominates small tests. Delete under the same
    # exclusive lock, suppressing cyclic FKs and evidence triggers only during cleanup.
    sequences = db.all("SELECT schemaname, sequencename FROM pg_sequences WHERE schemaname = current_schema()")
    return sql.SQL("; ").join([
        sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(targets),
        sql.SQL("SET LOCAL session_replication_role = replica"),
        *(sql.SQL("DELETE FROM {}").format(name) for name in names),
        sql.SQL("SET LOCAL session_replication_role = origin"),
        *(sql.SQL("ALTER SEQUENCE {} RESTART").format(sql.Identifier(row["schemaname"], row["sequencename"]))
          for row in sequences),
    ])


@pytest.fixture(scope="session")
def shared_schema(schema_admin: Database) -> Iterator[tuple[Database, sql.Composed]]:
    """Bootstrap once per pytest process and capture only its own application tables."""
    with _schema(schema_admin) as db:
        db.init_db()
        yield db, _reset_sql(db)


@pytest.fixture
def postgresql_url(
    request: pytest.FixtureRequest, schema_admin: Database, shared_schema: tuple[Database, sql.Composed],
) -> Iterator[str]:
    """Reset before handing out a schema so even failed tests cannot leak committed rows."""
    shared, reset = shared_schema
    isolated = request.node.get_closest_marker("isolated_schema")
    with _schema(schema_admin) if isolated else nullcontext(shared) as db:
        if not isolated:
            with db.connection() as connection:
                connection.execute("SET LOCAL lock_timeout = '5s'")
                connection.execute(reset)
                connection.execute("INSERT INTO runtime_settings(id) VALUES (1)")
        yield db.database_url
        if request.node.get_closest_marker("ledger_unverified") is None:
            with db.transaction() as tx:
                _assert_flow_ledgers(tx)


@pytest.fixture
def store(postgresql_url: str, request: pytest.FixtureRequest) -> Iterator[Store]:
    with closing(Store(postgresql_url)) as instance:
        if request.node.get_closest_marker("isolated_schema"):
            instance.init_db()
        yield instance


@pytest.fixture
async def server_runtime(store: Store, monkeypatch: pytest.MonkeyPatch):
    """Construct owned control planes on the test schema, replacing only GitHub I/O."""
    runtimes: list[ServerRuntime] = []

    def create(
        *,
        github: RecordingGitHub | None = None,
        settings: dict[str, Any] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> ServerRuntime:
        values = {
            "_env_file": None,
            "database_url": store.database.database_url,
            "worker_poll_interval": 0.01,
            **(settings or {}),
        }
        remote = github if github is not None else RecordingGitHub()
        with monkeypatch.context() as patch:
            patch.setattr("app.controler.runtime.GitHubApp", lambda _: remote)
            runtime = ServerRuntime(ServerSettings(**values))
        runtimes.append(runtime)
        if clock is not None:
            monkeypatch.setattr(runtime.database, "_clock", clock)
        return runtime

    yield create
    for runtime in reversed(runtimes):
        await runtime.shutdown()


@pytest.fixture
def issue_flow(store):
    return store.flows.create_flow("owner/repo", 7, 42)


@pytest.fixture
def activity(store):
    return ActivityStore(store.database)


@pytest.fixture
def clock(store, monkeypatch):
    clock = SimpleNamespace(now=datetime(2026, 9, 7, tzinfo=UTC))
    monkeypatch.setattr(store._db, "_clock", lambda: clock.now)
    return clock


@pytest.fixture
def review_flow(store, clock):
    return open_flow(store)


@pytest.fixture
def service(store: Store):
    from app.controler.workflow.service import ControlService

    return ControlService(database=store.database)


@pytest.fixture
def delivered_revision_flow(store):
    flow = store.flows.create_flow("owner/repo", 8, 42)
    attempt = store.attempts.get_current_attempt(flow)
    assert attempt is not None
    attempt.codex_session_id = "old-session"
    store.attempts.update_attempt(attempt)
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    initial = enqueue_job(store, flow.id, models.JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-a", "initial", "epoch") is not None
    assert store.assignments.finish_assignment(initial.id, "worker-a", "initial", models.JobState.DONE, "epoch")
    report_settled(store, initial.id, epoch="epoch")
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/1")
    delivery.pr_number, delivery.state = 17, models.DeliveryState.OPEN
    delivery.head_sha, delivery.base_branch = "baseline", "main"
    store.attempts.update_delivery(delivery)
    return flow


@pytest.fixture
def initial_body():
    return "Body"


@pytest.fixture
async def prepared_initial(store: Store, recording_resources: None, request, initial_body):
    """Reuse the INITIAL workflow up to its prepared tool receipt, before terminal acceptance."""
    from app.contracts.protocol.common import call_header
    from app.contracts.protocol.execution import CodingResult, CodingTask
    from app.contracts.protocol.tools import FlowToolArguments, FlowToolRequest
    from app.controler.workflow.service import ControlService
    from tests.test_coordinator import claim_coding, coordinator

    content = getattr(request, "param", None)
    flow = ControlService(database=store.database).create_flow(
        "owner/repo", None if content is not None else 8, 42, task_content=content, base_branch="trunk",
    )
    assert flow is not None
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    job = await claim_coding(store, subject)
    task = subject.load_coding_task(job)
    assert isinstance(task, CodingTask)
    github.refs[task.branch] = "abc123"
    assert store.assignments.start_assignment(job.id, task.attempt_id, "worker-a", "token", "epoch")
    subject.mark_started(job, "worker-a")
    request = FlowToolRequest(
        **call_header(), method="flow.open_pr",
        arguments=FlowToolArguments(
            job_id=job.id, flow_id=flow.id, attempt_id=task.attempt_id, assignment_token="token",
            call_id="initial-open", arguments={"title": "Title", "body": initial_body},
            vcs_backend=models.VcsKind.GIT, branch=task.branch, commit_sha="abc123", remote_sha="abc123",
        ),
    )
    tool = await subject.tools.execute(request, worker_id="worker-a", connection_epoch="epoch")
    assert tool.result is not None
    result = CodingResult(
        session_id="initial-session", last_message="done", exit_code=0,
        output=CodingOutput(summary="done", addressed=[], deferred=[]), branch=task.branch, commit_sha="abc123", remote_sha="abc123",
        delivery_receipt=tool.result,
    )
    current = store.flows.get_flow(flow.id)
    assert current is not None
    return current, subject, github, request, result


@pytest.fixture
async def completed_open_initial(store: Store, prepared_initial):
    """Continue the same assignment through its persisted terminal and inventory report."""
    from tests.test_coordinator import apply_result

    flow, subject, github, request, result = prepared_initial
    job = store.jobs.get_job(request.arguments.job_id)
    assert job is not None
    assert await apply_result(subject, job, result) is models.JobState.DONE
    report_settled(store, job.id, epoch="epoch")
    completed = store.flows.get_flow(flow.id)
    assert completed is not None
    return completed, subject, github, request, result


@pytest.fixture
def current_issue_labels(monkeypatch):
    from app.controler.github_sync import issues
    from app.github.console import SourcePage

    labels = ["flow"]

    async def current(*args):
        return SourcePage(issue_labels=tuple(labels))

    monkeypatch.setattr(issues, "read_source", current)
    return labels
