import asyncio
import os
import shutil
import subprocess
import sys
from collections.abc import Callable, Iterator
from contextlib import closing, nullcontext
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from loguru import logger
from psycopg import sql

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
from tests.database_fixtures import reset_schema, reset_sql, temporary_schema
from tests.flow_fixtures import bind_open_pr, enqueue_job, open_flow
from tests.github import RecordingGitHub
from tests.worker_cpu import fixed_cpu
from tests.workspace_fixtures import register_worker, report_settled


@pytest.fixture
def isolated_otel_environment(monkeypatch):
    """Keep SDK switches, compression and collector credentials out of tracing tests."""
    for key in tuple(os.environ):
        if key.startswith("OTEL_") or key == "AGENTFLOW_OTEL_SAMPLE_RATIO":
            monkeypatch.delenv(key)


@pytest.fixture
def spans(monkeypatch, isolated_otel_environment):
    """Collect completed spans synchronously across both in-process protocol endpoints."""
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    from app.telemetry import tracing

    provider = TracerProvider(id_generator=tracing.ExecutionIds(), shutdown_on_exit=False)
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(tracing, "_tracer", provider.get_tracer("agentflow"))
    try:
        yield exporter.get_finished_spans
    finally:
        provider.shutdown()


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
    monkeypatch.setattr(Repository, "compare_commits", github_fakes.record_compare_commits)
    monkeypatch.setattr(pr_api, "find_pull_request_by_head", github_fakes.record_find_pull_request_by_head)
    monkeypatch.setattr(pr_api, "open_pull_request", github_fakes.record_open_pull_request)
    monkeypatch.setattr(thread_api, "list_review_threads", github_fakes.record_list_review_threads)
    monkeypatch.setattr(thread_api, "fetch_threads", github_fakes.record_fetch_threads)

    for resource in (Issue, PullRequest):
        monkeypatch.setattr(resource, "comment", github_fakes.record_issue_comment)
        monkeypatch.setattr(resource, "find_comment", github_fakes.record_issue_find_comment)
        monkeypatch.setattr(resource, "fetch_labels", github_fakes.record_issue_fetch_labels)
        monkeypatch.setattr(resource, "add_label", github_fakes.record_issue_add_label)
    monkeypatch.setattr(Issue, "refetch", github_fakes.record_issue_refetch)
    monkeypatch.setattr(Issue, "fetch_comments", github_fakes.record_issue_fetch_comments)
    monkeypatch.setattr(PullRequest, "refetch", github_fakes.record_pr_refetch)
    monkeypatch.setattr(PullRequest, "fetch_reviewers", github_fakes.record_pr_fetch_reviewers)
    monkeypatch.setattr(PullRequest, "request_reviewers", github_fakes.record_pr_request_reviewers)
    monkeypatch.setattr(PullRequest, "fetch_comments", github_fakes.record_pr_fetch_comments)
    monkeypatch.setattr(PullRequest, "fetch_reviews", github_fakes.record_pr_fetch_reviews)
    monkeypatch.setattr(ReviewThread, "refetch", github_fakes.record_thread_refetch)
    monkeypatch.setattr(ReviewThread, "find_reply", github_fakes.record_thread_find_reply)
    monkeypatch.setattr(ReviewThread, "reply", github_fakes.record_thread_reply)
    monkeypatch.setattr(ReviewThread, "resolve", github_fakes.record_thread_resolve)

    for target, method in (
        (Issue, "remove_label"), (PullRequest, "remove_label"),
        (PullRequest, "list_files"), (PullRequest, "list_review_comments"),
        (ReviewThread, "fetch_comments"), (ReviewThread, "fetch_resolution"),
    ):
        monkeypatch.setattr(target, method, Mock(side_effect=AssertionError(f"unexpected {target.__name__}.{method}")))


@pytest.fixture
def job_events():
    """Collect structured events from both ends of an in-process worker connection."""
    events = []
    sink = logger.add(lambda message: events.append(message.record["extra"]),
                      filter=lambda record: "event" in record["extra"] and "job_id" in record["extra"])
    try:
        yield events
    finally:
        logger.remove(sink)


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


@pytest.fixture(scope="session")
def shared_schema(schema_admin: Database) -> Iterator[tuple[Database, sql.Composed]]:
    """Bootstrap once per pytest process and capture only its own application tables."""
    with temporary_schema(schema_admin) as db:
        db.init_db()
        yield db, reset_sql(db)


@pytest.fixture
def postgresql_url(
    request: pytest.FixtureRequest, schema_admin: Database, shared_schema: tuple[Database, sql.Composed],
) -> Iterator[str]:
    """Reset before handing out a schema so even failed tests cannot leak committed rows."""
    shared, reset = shared_schema
    isolated = request.node.get_closest_marker("isolated_schema")
    with temporary_schema(schema_admin) if isolated else nullcontext(shared) as db:
        if not isolated:
            reset_schema(db, reset)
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
async def server_runtime(store: Store, monkeypatch: pytest.MonkeyPatch, tmp_path):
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
            "history_root": tmp_path / "controller-history",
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
def activity(store, tmp_path):
    return ActivityStore(store.database, tmp_path)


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
    store.attempts.update_attempt(attempt)
    register_worker(store, "worker-a", repo=flow.repo, epoch="epoch")
    initial = enqueue_job(store, flow.id, models.JobKind.INITIAL)
    assert JobSchedulingService(store.database).assign_job("worker-a", "initial", "epoch") is not None
    assert store.assignments.finish_assignment(initial.id, "worker-a", "initial", models.JobState.DONE, "epoch")
    report_settled(store, initial.id, epoch="epoch")
    bind_open_pr(store, flow, "flow/1", 17, head="baseline", base="main")
    return flow


@pytest.fixture
def remote_priority():
    return models.FlowPriority.FEAT


@pytest.fixture
def initial_body():
    return "Body"


@pytest.fixture
async def prepared_initial(store: Store, service, recording_resources: None, request, initial_body):
    """Reuse the INITIAL workflow up to its prepared tool receipt, before terminal acceptance."""
    from app.contracts.protocol.common import call_header
    from app.contracts.protocol.execution import CodingResult, CodingTask
    from app.contracts.protocol.tools import FlowToolArguments, FlowToolRequest
    from tests.test_coordinator import claim_coding, coordinator, start_coding

    content = getattr(request, "param", None)
    flow = service.create_flow(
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
    start_coding(store, subject, job, task.attempt_id, "token")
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
        last_message="done", exit_code=0,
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
