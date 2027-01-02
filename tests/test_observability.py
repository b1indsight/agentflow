import asyncio
import io
import json
import logging
import threading
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import psycopg
import pytest
from fastapi import WebSocket
from fastapi.testclient import TestClient
from loguru import logger
from psycopg_pool import PoolTimeout
from pydantic import SecretStr

import app.controler.config as server_config
import app.controler.runtime as server_runtime
from app import cli
from app.communication.dispatch import Dispatcher
from app.contracts.protocol.execution import Succeeded, WorkspaceInitResult
from app.contracts.protocol.queries import ConversationQuery
from app.controler.config import ServerSettings
from app.controler.http.api import create_app
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind
from app.persistence import metrics as database_metrics
from app.persistence.activity import ActivityStore
from app.persistence.github_sync import PR_SOURCE
from app.persistence.metrics import read_snapshot
from app.telemetry.logging import configure_logging
from app.telemetry.metrics import Metrics
from app.telemetry.tracing import current_traceparent, execution_span, remote_parent, tracing
from app.worker.transport.framing import WorkerConnectionState
from app.worker.transport.state import WorkerStateCallbacks
from tests import wire
from tests.flow_fixtures import enqueue_job, sql_exec
from tests.sync_fixtures import due_checks
from tests.workspace_fixtures import register_worker


async def test_logs_isolate_concurrent_context_and_never_render_exception_values(spans):
    output = io.StringIO()
    configure_logging('serve', 'json', output)

    async def task(flow_id):
        with (
            execution_span("execute", trace_id=str(flow_id) * 32, flow_id=flow_id),
            logger.contextualize(flow_id=flow_id, attempt_id=flow_id + 2, trace_id=str(flow_id) * 32,
                                 assignment_token="secret-token", span_id="forged"),
        ):
            await asyncio.sleep(0)
            try:
                raise ValueError('postgres://private:password@db/payload')
            except ValueError:
                logger.bind(event='job_failed', reason_code='execution_failed').exception('raw prompt secret')

    try:
        await asyncio.gather(task(1), task(2))
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        assert {(row['flow_id'], row['attempt_id'], row['trace_id']) for row in rows} == {
            (1, 3, '1' * 32), (2, 4, '2' * 32),
        }
        assert all(row['exception_type'] == 'ValueError' for row in rows)
        assert all(row['event'] == 'job_failed' for row in rows)
        for row in rows:
            span, = [s for s in spans() if s.attributes["agentflow.flow_id"] == row["flow_id"]]
            assert row["trace_id"] == f"{span.context.trace_id:032x}"
            assert row["span_id"] == f"{span.context.span_id:016x}"
        logger.bind(trace_id='0' * 32, attempt_id=-1).info('')
        logger.bind(trace_id='secret-token').info('')
        for line in output.getvalue().splitlines()[2:]:
            assert 'trace_id' not in json.loads(line) and 'attempt_id' not in json.loads(line)
        for secret in ('secret-token', 'password', 'raw prompt', 'postgres://', 'payload'):
            assert secret not in output.getvalue()
    finally:
        logger.remove()


def test_reconnect_fields_reject_untrusted_extras():
    # Bound context and attached exceptions must never override the reconnect allowlist.
    output = io.StringIO()
    configure_logging("worker", "json", output)
    try:
        failure = type("PrivateClassName", (Exception,), {})("private error")
        warning = logger.bind(event="worker_reconnect_failed", reason_code="before_upgrade")
        warning.bind(exception_type="PrivateName", http_status="403", errno=True).opt(
            exception=failure,
        ).warning("private message")
        warning.bind(exception_type="InvalidStatus", http_status=600, errno="1").warning("")
        logger.bind(event="worker_connected", exception_type="OSError", errno=1, http_status=403).info("")
    finally:
        logger.remove()
    assert "private" not in output.getvalue().lower()
    first, second, other = map(json.loads, output.getvalue().splitlines())
    assert first["exception_type"] == "unknown"
    assert "exception_type" not in other
    for row in (first, second, other):
        assert "http_status" not in row and "errno" not in row


def test_stale_parent_cannot_change_execution_identity_or_sampling(spans):
    # A stale result may present a valid, unsampled parent belonging to another Flow.
    foreign = "00-" + "1" * 32 + "-" + "2" * 16 + "-00"
    owner = "3" * 32
    with (
        execution_span("result.receive", trace_id=owner, parent=remote_parent(foreign)),
        execution_span("result.apply", trace_id=owner),
    ):
        pass
    applied, received = spans()
    assert received.parent is None and received.attributes["agentflow.context_missing"]
    assert received.context.trace_id == applied.context.trace_id == int(owner, 16)
    assert applied.parent.span_id == received.context.span_id


async def test_mixed_envelope_isolates_execution_traces(monkeypatch):
    # Two Flow executions can share a frame with an unrelated history query.
    connection = WorkerConnectionState()
    connection.set_connected(True)
    callbacks = WorkerStateCallbacks(
        worker_id="worker", session=Mock(epoch="epoch-1"), runtime=Mock(), connection=connection, inference=None,
    )

    async def observe(item, message):
        logger.info("handled")

    monkeypatch.setattr(callbacks, "on_execute", observe)
    routes = Dispatcher()
    callbacks.bind(routes)
    routes.register("worker.history", ConversationQuery, observe)
    routes.freeze()
    first = wire.assignment_args(flow_id=1, job_id=11, attempt_id=21)
    second = wire.assignment_args(flow_id=2, job_id=12, attempt_id=22).model_copy(update={"trace_id": "2" * 32})
    message = wire.server_message(
        wire.assignment_message(first).payload[0], wire.assignment_message(second).payload[0], wire.history_query(23),
    )
    output = io.StringIO()
    configure_logging("worker", "json", output)
    try:
        await routes.route(message).run()
    finally:
        logger.remove()
    rows = [json.loads(line) for line in output.getvalue().splitlines()]
    assert [(r.get("trace_id"), r.get("flow_id"), r.get("job_id"), r.get("attempt_id")) for r in rows] == [
        (first.trace_id, 1, 11, 21), (second.trace_id, 2, 12, 22), (None, None, None, None),
    ]


@pytest.mark.parametrize('error_type', [psycopg.errors.CheckViolation, PoolTimeout])
@pytest.mark.parametrize('already_closed', [False, True])
def test_database_failures_preserve_websocket_close_and_http_response(error_type, already_closed):
    output = io.StringIO()
    configure_logging('serve', 'json', output)
    runtime = SimpleNamespace(settings=SimpleNamespace(host='test', port=0), metrics=Metrics(),
                              startup=Mock(), shutdown=AsyncMock())
    application = create_app(runtime)

    @application.websocket('/database-failure')
    async def fail_websocket(socket: WebSocket):
        await socket.accept()
        if already_closed:
            # Gateway may already have closed the connection while unwinding a DB failure.
            await socket.close(code=1012)
        raise error_type('postgresql://private:password@db/secret-payload')

    @application.get('/database-failure')
    async def fail_http():
        raise error_type('postgresql://private:password@db/secret-payload')

    try:
        with TestClient(application) as client:
            with client.websocket_connect('/database-failure') as socket:
                close = socket.receive()
                assert close['type'] == 'websocket.close'
                assert close['code'] == (1012 if already_closed else 1011)
            response = client.get('/database-failure')
            assert response.status_code == 503
            assert response.json() == {'detail': 'database_unavailable'}
            assert response.headers['cache-control'] == 'no-store'
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        failures = [row for row in rows if row.get('exception_type') == error_type.__name__]
        assert len(failures) == 1
        assert failures[0]['reason_code'] == 'database_unavailable'
        assert f'{__name__}:fail_websocket:' in failures[0]['exception_trace']
        assert not any(secret in output.getvalue() for secret in (
            'postgresql://', 'password', 'secret-payload', 'RuntimeError',
        ))
    finally:
        logger.remove()


def test_metrics_default_off_and_bearer_protected():
    class Context:
        def __init__(self):
            self.settings = SimpleNamespace(metrics_token=SecretStr('monitor-only'), host="test", port=0)
            self.metrics = Metrics()
        def startup(self): pass
        async def shutdown(self): pass

    context = Context()
    with TestClient(create_app(context)) as client:
        assert client.get('/metrics').status_code == 401
        assert client.get('/metrics', headers={'Authorization': 'Bearer worker-token'}).status_code == 401
        response = client.get('/metrics', headers={'Authorization': 'Bearer monitor-only'})
        assert response.status_code == 200
        assert 'agentflow_metrics_snapshot_ready 0' in response.text
        assert 'agentflow_inbox' not in response.text
        context.settings.metrics_token = None
        assert client.get('/metrics', headers={'Authorization': 'Bearer monitor-only'}).status_code == 404


def test_persistent_backlog_and_empty_age(store, postgresql_url):
    store.webhooks.receive('sensitive-delivery-id', 'ping', {}, 'a' * 64)
    snapshot = read_snapshot(postgresql_url)
    metrics = Metrics()
    metrics.accept(snapshot)
    text = metrics.render().decode()
    assert 'agentflow_inbox{state="pending"} 1.0' in text
    assert 'agentflow_jobs{kind="initial",state="queued"} 0.0' in text
    assert 'agentflow_oldest_age_seconds{queue="jobs"} 0.0' in text
    assert 'sensitive-delivery-id' not in text and 'aaaaaa' not in text
    # DB failure must retain backlog and expose staleness, not replace it with zero.
    metrics.failed()
    text = metrics.render().decode()
    assert 'agentflow_inbox{state="pending"} 1.0' in text
    assert 'agentflow_metrics_snapshot_errors_total 1.0' in text


async def test_snapshot_runs_off_event_loop_and_scrape_never_reads_database(monkeypatch):
    started, release = threading.Event(), threading.Event()
    calls = []

    def blocked_read(_):
        started.set()
        release.wait(2)
        calls.append(1)
        raise OSError('private database DSN')

    monkeypatch.setattr(server_runtime, 'read_snapshot', blocked_read)
    metrics = Metrics()
    task = asyncio.create_task(server_runtime.poll_metrics(metrics, 'unused', 15))
    try:
        while not started.is_set(): await asyncio.sleep(0.001)
        for _ in range(3): assert b'agentflow_metrics_snapshot_ready 0' in metrics.render()
        assert not calls
    finally:
        release.set()
        task.cancel()
        with pytest.raises(asyncio.CancelledError): await task


def test_repeated_snapshots_do_not_count_execution_receipt_twice(store, postgresql_url):
    flow = store.flows.create_flow('private/repository', 1, 1)
    job = enqueue_job(store, flow.id, JobKind.INITIAL)
    register_worker(store, 'w', repo=flow.repo, epoch='epoch')
    assert JobSchedulingService(store.database).assign_job('w', 'token', 'epoch')
    result = Succeeded(job_id=job.id, assignment_token='token',
                       result=WorkspaceInitResult())
    assert store.assignments.record_assignment_result(job.id, 'w', 'token', 'epoch',
                                          result) == 'pending'
    sql_exec(store, "UPDATE jobs SET started_at=result_received_at-interval '3 seconds' WHERE id=%s", (job.id,))
    metrics = Metrics()
    for _ in range(2):
        metrics.accept(read_snapshot(postgresql_url))
        rendered = metrics.render().decode()
        assert 'agentflow_execution_receipts{kind="initial"} 1.0' in rendered
        assert 'agentflow_execution_elapsed_seconds{kind="initial"} 3.0' in rendered
    assert 'private/repository' not in rendered


def test_snapshot_query_timeout_preserves_previous_facts(store, postgresql_url, monkeypatch):
    metrics = Metrics()
    metrics.accept(read_snapshot(postgresql_url))
    previous = metrics.snapshot
    assert database_metrics.SNAPSHOT_TIMEOUT_MS == 2000
    monkeypatch.setattr(database_metrics, 'SNAPSHOT_TIMEOUT_MS', 50)
    monkeypatch.setattr(database_metrics, 'SNAPSHOT_SQL', 'SELECT pg_sleep(10)')
    with pytest.raises(psycopg.errors.QueryCanceled): read_snapshot(postgresql_url)
    metrics.failed()
    assert metrics.snapshot is previous
    assert b'agentflow_metrics_snapshot_errors_total 1.0' in metrics.render()


def test_standard_logging_preserves_level_and_origin_without_payload():
    output = io.StringIO()
    configure_logging('serve', 'json', output)
    try:
        source = logging.getLogger('fixture.original')
        for level in (logging.WARNING, logging.ERROR):
            record = source.makeRecord(source.name, level, '/private/secret/path', 123,
                                       'private token %s', ('credential',), None, 'original_fn')
            source.handle(record)
        rows = [json.loads(line) for line in output.getvalue().splitlines()]
        assert [row['level'] for row in rows] == ['WARNING', 'ERROR']
        assert {row['source'] for row in rows} == {'fixture.original:original_fn:123'}
        assert 'credential' not in output.getvalue() and '/private' not in output.getvalue()
    finally:
        logger.remove()


@pytest.mark.parametrize('output_format', ['json', 'text'])
def test_serve_preserves_sanitized_uvicorn_logging(monkeypatch, capsys, output_format):
    output = io.StringIO()
    settings = ServerSettings.model_construct(database_url="postgresql://localhost/test",
        log_format=output_format)
    monkeypatch.setattr(server_config, "ServerSettings", lambda: settings)
    monkeypatch.setattr(server_runtime, "Database", Mock())
    monkeypatch.setattr(server_runtime, "GitHubApp", Mock())
    monkeypatch.setattr(server_runtime, "configure_logging",
                        lambda role, output_format: configure_logging(role, output_format, output))

    def fail_request(depth):
        if depth:
            fail_request(depth - 1)
        raise RuntimeError("private secret-error")

    def initialize_server(application, **kwargs):
        # CLI constructs the runtime first; Uvicorn configures its handlers afterwards.
        cli.uvicorn.Config(application, **kwargs)
        logging.getLogger("uvicorn.access").info('%s - "%s %s HTTP/%s" %d',
            "127.0.0.1:1", "GET", "/probe?token=secret-query", "1.1", 200)
        try:
            # ASGI failures need their innermost code locations, not just Uvicorn's log site.
            fail_request(24)
        except RuntimeError:
            with logger.contextualize(trace_id="a" * 32, attempt_id=8):
                logging.getLogger("uvicorn.error").exception("raw exception payload")

    monkeypatch.setattr(cli.uvicorn, "run", initialize_server)
    try:
        cli.serve()
        captured = capsys.readouterr()
        rendered = output.getvalue() + captured.out + captured.err
        assert not any(secret in rendered for secret in (
            "secret-query", "secret-error", "raw exception payload", __file__,
        ))
        rows = [json.loads(line) if output_format == 'json' else
                dict(field.split('=', 1) for field in line.split())
                for line in output.getvalue().splitlines()]
        assert {row["level"] for row in rows} == {"INFO", "ERROR"}
        assert rows[-1]["trace_id"] == "a" * 32 and str(rows[-1]["attempt_id"]) == "8"
        assert "trace_id" not in rows[0]
        assert rows[-1]["exception_type"] == "RuntimeError"
        frames = rows[-1]['exception_trace'].split('|')
        assert len(frames) == 16
        assert all(frame.startswith(f'{__name__}:fail_request:') for frame in frames)
        assert all(frame.rsplit(':', 1)[-1].isdigit() for frame in frames)
        assert 'exception_trace' not in rows[0]
    finally:
        logger.remove()


def test_reconcile_metrics_match_scheduler_eligibility(store, service, postgresql_url):
    for number, state, delivery_state, pr in [
        (1, FlowState.REVIEW, DeliveryState.OPEN, 11),
        (2, FlowState.ARCHIVED, DeliveryState.OPEN, 12),
        (4, FlowState.FINALIZING, DeliveryState.MERGED, 14),
        (5, FlowState.QUEUED, DeliveryState.NONE, None),
    ]:
        flow = store.flows.create_flow('fixture/repo', number, 1)
        delivery = store.attempts.bind_delivery(flow.required_attempt_id, f'flow/{number}')
        delivery.state, delivery.pr_number = delivery_state, pr
        store.attempts.update_delivery(delivery)
        if state is FlowState.ARCHIVED:
            service.cancel(flow)
            assert ActivityStore(store.database).archived(flow.id, flow.required_attempt_id) is not None
        elif state is not FlowState.QUEUED:
            with store.flows.locked(flow.id) as context:
                flow = context.flow
                if state is FlowState.FINALIZING:
                    flow.archive_reason = ArchiveReason.SUCCEEDED
                store.flows.using(context.database).transition(
                    flow, FlowEvent.FINALIZATION_REQUESTED if state is FlowState.FINALIZING
                    else FlowEvent.DELIVERY_APPLIED,
                )
        store.reconcile.hint(flow.id)
        sql_exec(store, "UPDATE github_sync_state SET next_at=now()-(%s * interval '1 second')"
                     " WHERE flow_id=%s AND source='pull_request'",
                     (60 if number <= 2 else 3600, flow.id))
    due = due_checks(store.database, PR_SOURCE, 100)
    assert len(due) == 2  # Archived PRs still need evidence; merged/no-PR do not.
    metrics = read_snapshot(postgresql_url)
    assert next(s.value for s in metrics.samples if s.family == 'reconcile_due') == len(due)
    age = next(s.value for s in metrics.samples if s.family == 'oldest_age_seconds' and s.labels == ['reconcile'])
    assert 60 <= age < 120


@pytest.mark.parametrize("header_key", ["OTEL_EXPORTER_OTLP_HEADERS", "OTEL_EXPORTER_OTLP_TRACES_HEADERS"])
def test_otlp_batches_sampled_spans_and_strips_payloads(monkeypatch, isolated_otel_environment, header_key):
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
    from requests import Response

    requests = []

    def collect(session, **kwargs):
        requests.append(kwargs)
        response = Response()
        response.status_code = 200
        return response

    monkeypatch.setattr("requests.Session.request", collect)
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "deployment.id=west,custom=secret")
    monkeypatch.setenv(header_key, "x-marker=public-worker")
    with tracing("serve"), execution_span("dispatch"):
        assert current_traceparent() is None

    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://collector/v1/traces")
    monkeypatch.setenv("AGENTFLOW_OTEL_SAMPLE_RATIO", "0")
    owner = "a" * 32
    with tracing("serve"), execution_span("dispatch", trace_id=owner):
        unsampled = current_traceparent()
        assert unsampled and int(unsampled[-2:], 16) & 1 == 0
        assert unsampled.split("-")[1] == owner
    monkeypatch.setenv("AGENTFLOW_OTEL_SAMPLE_RATIO", "1")
    with tracing("worker"):
        with execution_span("execute", trace_id=owner, parent=remote_parent(unsampled)) as ignored:
            assert not ignored.is_recording()
        with (
            pytest.raises(ValueError, match="secret"),
            execution_span("execute", job_id=4, trace_id=owner),
            execution_span("nested"),
        ):
            raise ValueError("secret")

    batch, = requests
    assert batch["timeout"] <= 2 and batch["url"] == "http://collector/v1/traces"
    assert batch["headers"]["x-marker"] == "public-worker"
    assert b"secret" not in batch["data"] and b"public-worker" not in batch["data"]
    resource, = ExportTraceServiceRequest.FromString(batch["data"]).resource_spans
    attrs = {item.key: item.value.string_value for item in resource.resource.attributes}
    assert attrs["deployment.id"] == "west" and attrs["service.name"] == "agentflow-worker"
    scope, = resource.scope_spans
    assert len(scope.spans) == 2
    assert {s.trace_id.hex() for s in scope.spans} == {owner}
    assert len({s.span_id for s in scope.spans}) == 2
    assert all(s.status.code == 2 and not s.events and not s.status.message for s in scope.spans)


def test_stalled_export_drops_spans_without_blocking_jobs(monkeypatch, isolated_otel_environment):
    from app.telemetry.tracing import OTLPSpanExporter

    stalled, release = threading.Event(), threading.Event()

    def export(exporter, spans):
        stalled.set()
        release.wait(5)
        raise TimeoutError("private endpoint")

    monkeypatch.setenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "http://collector/v1/traces")
    monkeypatch.setattr(OTLPSpanExporter, "export", export)
    output = io.StringIO()
    configure_logging("serve", "json", output)
    try:
        with tracing("serve"):
            try:
                for _ in range(128):
                    with execution_span("dispatch"):
                        pass
                assert stalled.wait(2)
                for _ in range(2049):
                    with execution_span("dispatch"):
                        pass
                assert "trace_queue_full" in output.getvalue()
            finally:
                release.set()
        assert "trace_export_failed" in output.getvalue()
        assert "private endpoint" not in output.getvalue()
    finally:
        logger.remove()
