"""Console contracts exercised through real PostgreSQL publication boundaries."""

import json
from datetime import timedelta

import pytest
from typer.testing import CliRunner

from app import cli
from app.contracts.console import ConsoleFailure
from app.contracts.protocol import ExecutionStopped
from app.controler.workflow.service import ControlService
from app.domain.flow_policy import FlowEvent
from app.domain.models import ArchiveReason, DeliveryState, FlowState, JobKind, JobState
from app.github.console import Observation
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from app.persistence.worker_jobs import WorkerJobStore
from tests.flow_fixtures import apply_flow_event, enqueue_job
from tests.test_cancel_drain import running
from tests.workspace_fixtures import register_worker


def test_archive_versions_snapshots_and_prior_interactions(store):
    flow = store.flows.create_flow("octo/repo", 7, 1)
    archive = ActivityStore(store._db)
    now = flow.created_at
    original = Observation(
        key="github:comment:9",
        source="issue.comments",
        kind="comment",
        author="alice",
        body="old" * 5000,
        occurred_at=now - timedelta(days=1),
        updated_at=now,
    )
    assert archive.append(flow.id, original)
    assert not archive.append(flow.id, original)
    before = archive.page(flow.id, limit=1)
    archive.append(
        flow.id,
        original.model_copy(update={"body": "edited", "updated_at": now + timedelta(seconds=1)}),
    )
    archive.append(
        flow.id,
        original.model_copy(
            update={"body": "", "deleted": True, "updated_at": now + timedelta(seconds=2)}
        ),
    )
    frozen = archive.page(flow.id, snapshot=before.snapshot, limit=20)
    old = next(item for item in frozen.items if item.key == original.key)
    assert old.prior and old.body_length == 15000
    assert (
        archive.content(flow.id, original.key, old.version, 2000, 1000).text
        == original.body[2000:3000]
    )
    assert archive.versions(flow.id, original.key, limit=20).total == 3
    current = archive.page(flow.id, since=before.snapshot, limit=20)
    assert next(item for item in current.items if item.key == original.key).deleted
    assert current.changes["deleted"] == 1
    with pytest.raises(ConsoleFailure):
        archive.page(flow.id + 1, cursor=before.next_cursor, limit=20)


def test_worker_slot_uses_recovered_version_without_changing_message_time(store):
    flow = store.flows.create_flow("octo/repo", 7, 1)
    archive = ActivityStore(store._db)

    def message(slot, body, second):
        timestamp = flow.created_at + timedelta(seconds=second)
        return Observation(key=f"worker:{slot}", source="worker", kind="message", author="assistant",
                           body=body, occurred_at=timestamp, updated_at=timestamp)

    # The recovered middle message predates the C previously published in its slot.
    c = message(1, "C", 2)
    archive.append(flow.id, message(0, "A", 0))
    archive.append(flow.id, c)
    old = archive.page(flow.id)
    b = message(1, "B", 1)
    archive.append(flow.id, b)
    archive.append(flow.id, message(2, "C", 2))
    recovered = archive.page(flow.id, since=old.snapshot)
    assert [i.body for i in recovered.items] == ["A", "B", "C"]
    assert recovered.items[1].occurred_at == recovered.items[1].updated_at == b.occurred_at
    assert recovered.items[1].previous_version == old.items[1].version
    assert recovered.changes["edited"] == 1
    assert archive.page(flow.id, snapshot=old.snapshot).items == old.items
    assert archive.append(flow.id, c) and not archive.append(flow.id, c)
    restored = archive.page(flow.id).items[1]
    assert restored.body == "C" and restored.previous_version == recovered.items[1].version


def test_activity_tail_resumes_in_latest_or_explicit_snapshot(store):
    # A late observation can fall before the reader's EOF while another arrives after it.
    flow = store.flows.create_flow("octo/repo", 7, 1)
    archive = ActivityStore(store._db)

    def append(key, second):
        timestamp = flow.created_at + timedelta(seconds=second)
        archive.append(flow.id, Observation(key=key, source="worker", kind="message",
                                           author="agent", occurred_at=timestamp, updated_at=timestamp))

    for second, key in enumerate("abc"):
        append(key, second)
    old = archive.page(flow.id)
    assert not old.has_more and old.next_cursor
    append("x", 0)
    backfill = archive.page(flow.id, cursor=old.next_cursor)
    assert backfill.snapshot > old.snapshot and not backfill.items and backfill.next_cursor
    append("d", 2)  # Same timestamp as c; the key breaks the tie.
    tail = archive.page(flow.id, cursor=backfill.next_cursor)
    assert [item.key for item in tail.items] == ["d"]
    assert tail.snapshot > backfill.snapshot and not tail.has_more and tail.next_cursor
    assert not archive.page(flow.id, cursor=tail.next_cursor).items
    assert not archive.page(flow.id, cursor=old.next_cursor, snapshot=old.snapshot).items
    assert archive.page(flow.id, cursor=old.next_cursor, snapshot=tail.snapshot).items == tail.items
    assert [item.key for item in archive.page(flow.id, snapshot=tail.snapshot).items] == list("axbcd")

    # Jump past the backfill, then page up across equal timestamps and reload evicted bodies.
    latest = archive.page(flow.id, backward=True, limit=2)
    assert [item.key for item in latest.items] == ["c", "d"]
    assert latest.previous_cursor and not latest.has_more and latest.next_cursor == tail.next_cursor
    assert archive.page(flow.id, cursor=latest.previous_cursor).items == latest.items
    earlier = archive.page(flow.id, backward=True, cursor=latest.previous_cursor, limit=3)
    assert [item.key for item in earlier.items] == ["a", "x", "b"]
    assert earlier.previous_cursor is None


def test_check_workflow_name_recovers_after_temporary_lookup_failure(store):
    # Actions enrichment can recover A→B→A without changing a completed check's remote clock.
    flow = store.flows.create_flow("octo/repo", 7, 1)
    archive = ActivityStore(store._db)
    original = Observation(
        key="github:octo/repo:check:9",
        source="pr.check_runs",
        kind="check",
        author="GitHub Actions",
        occurred_at=flow.created_at,
        updated_at=flow.created_at,
        metadata={"workflow_name": "CI"},
    )
    unavailable = original.model_copy(update={"metadata": {"workflow_name": None}})
    for item in (original, unavailable, original):
        assert archive.append(flow.id, item)
    assert archive.page(flow.id).items[0].metadata["workflow_name"] == "CI"
    assert not archive.append(flow.id, original)


def test_current_projection_and_history_rollback_with_facts(store):
    flow = store.flows.create_flow("octo/repo", 7, 1)
    console = ConsoleStore(store._db)
    activity = ActivityStore(store.database)
    before = console.detail(flow.id)
    history_before = activity.history(flow.id, flow.required_attempt_id)
    with pytest.raises(RuntimeError), store.transaction() as tx:
        apply_flow_event(tx, flow, FlowEvent.RESULT_FAILED)
        raise RuntimeError("rollback")
    assert console.detail(flow.id) == before
    assert activity.history(flow.id, flow.required_attempt_id) == history_before
    flow = apply_flow_event(store, flow, FlowEvent.RESULT_FAILED)
    assert console.detail(flow.id).phase == "blocked"
    with store._db.connection() as connection:
        connection.execute("UPDATE console_flows SET facts='{}' WHERE flow_id=%s", (flow.id,))
    console.rebuild(flow.id)
    assert console.detail(flow.id).lifecycle is FlowState.BLOCKED


def test_filter_counts_precede_column_pagination_and_payloads_are_private(store):
    for index in range(7):
        flow = store.flows.create_flow("octo/repo" if index < 6 else "other/repo", index + 1, 1)
        if index % 2:
            ControlService(database=store.database).cancel(flow)
    console = ConsoleStore(store._db)
    first = console.flows(q="repo:octo/repo", phase="queued", limit=2)
    assert first.counts["queued"] == 3 and first.counts["archived"] == 3
    assert first.has_more
    second = console.flows(q="repo:octo/repo", phase="queued", limit=2, cursor=first.next_cursor)
    assert len(second.items) == 1 and not second.has_more
    assert not {f.id for f in first.items} & {f.id for f in second.items}
    with pytest.raises(ConsoleFailure, match="cursor"):
        console.flows(q="repo:other/repo", phase="queued", cursor=first.next_cursor)
    # The sidebar can show only archived rows initially. Continue the omitted
    # queued group at the same watermark, then keep its own phase-bound cursor.
    newest = console.flows(q="repo:octo/repo", limit=1)
    assert [item.phase for item in newest.items] == ["archived"]
    queued = console.flows(q="repo:octo/repo", phase="queued", limit=2, cursor=newest.next_cursor)
    assert queued == first
    with pytest.raises(ConsoleFailure, match="cursor"):
        console.flows(q="repo:octo/repo", phase="archived", cursor=queued.next_cursor)
    assert console.repos(limit=1).has_more
    assert "installation_id" not in first.model_dump_json()


@pytest.mark.parametrize("delivery_state", [DeliveryState.CLOSED, DeliveryState.MERGED])
@pytest.mark.parametrize(
    "state,phase",
    [
        (FlowState.QUEUED, "queued"),
        (FlowState.RUNNING, "running"),
        (FlowState.REVIEW, "review"),
        (FlowState.BLOCKED, "blocked"),
        (FlowState.FINALIZING, "running"),
    ],
)
def test_delivery_facts_cannot_override_flow_phase_or_issue_ownership(
    store,
    delivery_state,
    state,
    phase,
):
    # Remote observations are facts, not permission to bypass lifecycle/cleanup transitions.
    flow = store.flows.create_flow("octo/repo", 7, 1)
    if state is not FlowState.QUEUED:
        with store.flows.locked(flow.id) as context:
            flow = context.flow
            if state is FlowState.FINALIZING:
                flow.archive_reason = ArchiveReason.SUCCEEDED
                flow.archive_summary = "Awaiting cleanup"
            store.flows.using(context.database).transition(flow, {
                FlowState.RUNNING: FlowEvent.JOB_CLAIMED,
                FlowState.REVIEW: FlowEvent.DELIVERY_APPLIED,
                FlowState.BLOCKED: FlowEvent.RESULT_FAILED,
                FlowState.FINALIZING: FlowEvent.FINALIZATION_REQUESTED,
            }[state])
    console = ConsoleStore(store._db)
    before = console.detail(flow.id)
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/7")
    delivery.pr_number, delivery.state = 17, delivery_state
    store.attempts.update_delivery(delivery)
    detail = console.detail(flow.id)
    assert detail.phase == before.phase == phase and detail.lifecycle is state
    assert detail.archived_at is None
    assert not console.flows(q="is:archived").items
    assert [item.id for item in console.flows(q="is:active").items] == [flow.id]
    assert [item.id for item in console.flows(q=f"status:{phase}").items] == [flow.id]
    assert store.flows.get_active_flow(flow.repo, flow.issue_number).id == flow.id
    assert ControlService(database=store.database).create_flow(flow.repo, 7, 1) is None
    delivery.state = DeliveryState.OPEN
    store.attempts.update_delivery(delivery)
    assert console.detail(flow.id).phase == phase


@pytest.mark.parametrize("reason", list(ArchiveReason))
def test_real_archive_filters_and_rebuild_preserve_business_outcome(store, reason):
    flow = store.flows.create_flow("octo/repo", 7, 1)
    service = ControlService(database=store.database)
    service.finish(flow, reason=reason, summary="本次执行调查结论", expected_attempt_id=flow.required_attempt_id)
    console = ConsoleStore(store.database)
    detail = console.detail(flow.id)
    assert detail.phase == "archived" and detail.lifecycle is FlowState.ARCHIVED
    assert detail.current_attempt_id == flow.current_attempt_id
    assert detail.archive_reason is reason and detail.archive_summary == "本次执行调查结论"
    assert detail.archived_at == store.flows.get_flow(flow.id).archived_at is not None
    assert ("成功" if reason is ArchiveReason.SUCCEEDED else "废弃") in detail.reason
    assert [item.id for item in console.flows(q="is:archived").items] == [flow.id]
    assert [item.id for item in console.flows(q="status:archived").items] == [flow.id]
    assert not console.flows(q="is:active").items
    assert console.flows().counts == {
        "queued": 0,
        "running": 0,
        "review": 0,
        "blocked": 0,
        "archived": 1,
    }
    for query in ("is:done", "status:done"):
        with pytest.raises(ConsoleFailure, match="search_invalid"):
            console.flows(q=query)
    service.finish(flow, reason=reason, summary="重复请求不能覆盖结论", expected_attempt_id=flow.required_attempt_id)
    assert console.detail(flow.id) == detail
    console.rebuild(flow.id)
    store.init_db()
    store.init_db()
    assert console.detail(flow.id) == detail


def test_cli_flow_history_spans_restarts_without_internal_ids(store, monkeypatch):
    store.flows.create_flow("octo/repo", 8, 1)
    flow = store.flows.create_flow("octo/repo", 7, 1)
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", store.database.database_url)
    monkeypatch.setenv("AGENTFLOW_WORKER_TOKENS", '{"worker":"test-token"}')
    runner = CliRunner()
    for command, *args in [("finish", "succeeded", "--summary", "调查完成"), ("resume",), ("show",), ("history",)]:
        result = runner.invoke(cli.app, ["flow", command, str(flow.id), *args])
        assert result.exit_code == 0, result.output
        assert "attempt" not in result.output.lower()
    rows = [json.loads(line) for line in result.stdout.splitlines()]
    titles = [row["title"] for row in rows]
    assert titles.count("Flow 创建") == 1
    assert titles.index("Flow 归档") < titles.index("重新开工")
    assert next(row for row in rows if row["title"] == "Flow 归档")["archive_summary"] == "调查完成"


def test_resume_starts_new_attempt_without_overwriting_archive_or_conversation(store):
    flow = store.flows.create_flow("octo/repo", 7, 1)
    original_job = enqueue_job(store, flow.id, JobKind.INITIAL)
    delivery = store.attempts.bind_delivery(flow.required_attempt_id, "flow/7")
    delivery.pr_number, delivery.state = 17, DeliveryState.CLOSED
    store.attempts.update_delivery(delivery)
    control = ControlService(database=store.database)
    control.cancel(flow)
    console = ConsoleStore(store.database)
    history = ActivityStore(store.database)
    observation = Observation(
        key="comment:7",
        source="issue.comments",
        kind="comment",
        author="owner",
        body="归档后仍可阅读",
        occurred_at=flow.created_at,
        updated_at=flow.created_at,
    )
    history.append(flow.id, observation)
    archived = console.detail(flow.id)
    first_archive = history.archived(flow.id, flow.required_attempt_id)
    assert first_archive is not None
    assert first_archive.metadata["pr_number"] == 17
    assert first_archive.metadata["archive_reason"] == "abandoned"
    assert first_archive.occurred_at == archived.archived_at is not None
    retired_job = store.jobs.get_job(original_job.id)
    assert retired_job.state is JobState.FAILED and retired_job.attempt_id == flow.current_attempt_id
    console.rebuild(flow.id)
    store.init_db()
    assert console.detail(flow.id) == archived
    resumed = control.resume(store.flows.get_flow(flow.id), expected_attempt_id=flow.required_attempt_id)
    detail = console.detail(flow.id)
    assert resumed.id == flow.id and detail.current_attempt_id == resumed.current_attempt_id != flow.current_attempt_id
    assert detail.phase == "queued" and detail.lifecycle is FlowState.QUEUED
    assert detail.archived_at is detail.archive_reason is detail.archive_summary is None
    assert detail.pr_number is None and detail.branch == f"flow/7-attempt-{resumed.current_attempt_id}"
    assert history.archived(flow.id, flow.required_attempt_id) == first_archive
    jobs = store.jobs.list_jobs(flow.id)
    assert [(job.attempt_id, job.state) for job in jobs] == [
        (flow.current_attempt_id, JobState.FAILED),
        (resumed.current_attempt_id, JobState.QUEUED),
    ]
    assert store.jobs.get_job(original_job.id) == retired_job
    assert {job.id for job in console.jobs(flow.id).items} == {job.id for job in jobs}
    assert "等待分配 Worker" in detail.reason
    assert history.page(flow.id).items[0].body == observation.body
    control.cancel(resumed)
    assert console.detail(flow.id).phase == "archived"
    assert history.archived(flow.id, flow.required_attempt_id) == first_archive
    second_archive = history.archived(flow.id, resumed.current_attempt_id)
    assert second_archive is not None and second_archive.metadata["archive_reason"] == "abandoned"


def test_pending_archive_notifications_survive_queue_upgrade(store):
    # Pre-upgrade queues only recorded the original worker and session.
    with store.connection() as conn:
        conn.execute("ALTER TABLE jobs RENAME COLUMN target_worker_id TO unused_target")
        conn.execute("DROP INDEX worker_archive_job_identity")
        conn.execute("DROP TABLE worker_flow_archives")
        conn.execute("INSERT INTO amp_thread_archives VALUES ('w', 'saved-session')")
    store.database.init_db()
    store.database.init_db()
    job, = WorkerJobStore(store.database).pending("w")
    assert job.payload == {"flow_id": None, "attempt_id": None, "session_id": "saved-session"}


def test_session_archive_requeues_on_reconnect_and_ignores_late_receipt(store):
    jobs = WorkerJobStore(store.database)
    jobs.enqueue_session_archive("worker", 1, 2, "session")
    job, = jobs.pending("worker")
    register_worker(store, "worker", epoch="first")
    assert jobs.claim(job, "old-call", "first")

    register_worker(store, "worker", epoch="second")
    assert jobs.pending("worker")[0].id == job.id
    assert jobs.claim(job, "new-call", "second")
    jobs.finish(job.id, "worker", "old-call", "first", None)
    assert store.jobs.get_job(job.id).state is JobState.RUNNING
    jobs.finish(job.id, "worker", "new-call", "second", None)
    jobs.enqueue_session_archive("worker", 1, 2, "session")
    assert store.jobs.get_job(job.id).state is JobState.DONE
    assert not jobs.pending("worker")


def test_archive_is_visible_before_stop_receipt_and_only_original_worker_gets_thread(store):
    # Cancelling an in-flight executor retains its slot until a real stop receipt arrives.
    flow, job = running(store)
    attempt = store.attempts.get_current_attempt(flow)
    thread = "T-01a15d70-eb3d-722c-9f6d-563dd65eb0a8"
    attempt.codex_session_id = thread
    store.attempts.update_attempt(attempt)
    control = ControlService(database=store.database)
    control.cancel(flow)
    stop = store.stops.pending("w")
    binding = store.flows.get_flow_execution(flow.id)
    job_before = store.jobs.get_job(job.id)
    console = ConsoleStore(store.database)
    detail = console.detail(flow.id)
    assert detail.lifecycle is FlowState.ARCHIVED and detail.phase == "archived"
    assert detail.archived_at is not None and binding.released_at is None
    assert store.flows.get_active_flow(flow.repo, flow.issue_number) is None
    assert console.flows(q="is:active").items == []
    worker_jobs = WorkerJobStore(store.database)
    assert not worker_jobs.pending("another-worker")
    cleanup, = worker_jobs.pending("w")
    assert cleanup.payload == {"flow_id": flow.id, "attempt_id": attempt.id, "session_id": thread}
    control.cancel(store.flows.get_flow(flow.id))
    assert worker_jobs.pending("w") == [cleanup]
    assert store.stops.pending("w") == stop
    assert store.flows.get_flow_execution(flow.id) == binding
    assert store.jobs.get_job(job.id) == job_before
    with pytest.raises(ValueError, match="explicit resume"):
        control.retry(store.flows.get_flow(flow.id))
    receipt = ExecutionStopped(**stop.fence().model_dump(), execution_nonce="owned")
    assert store.stops.confirm("w", receipt, "epoch")
    archived = console.detail(flow.id)
    assert archived.phase == "archived" and archived.lifecycle is FlowState.ARCHIVED
    assert archived.archive_reason is ArchiveReason.ABANDONED and archived.worker_historical
    assert archived.archived_at == store.flows.get_flow(flow.id).archived_at is not None
    assert store.flows.get_flow_execution(flow.id).released_at is not None
    assert store.flows.get_active_flow(flow.repo, flow.issue_number) is None


def test_late_description_cannot_regress_current_title_after_unchanged_newer_observation(store):
    flow = store.flows.create_flow("owner/repo", 7, 42)
    archive = ActivityStore(store._db)
    item = Observation(
        key="description:7",
        source="issue.description",
        kind="description",
        occurred_at=flow.created_at,
        updated_at=flow.created_at,
        author="owner",
        title="A",
    )
    archive.append(flow.id, item)
    archive.append(
        flow.id, item.model_copy(update={"updated_at": flow.created_at + timedelta(seconds=3)})
    )
    archive.append(
        flow.id,
        item.model_copy(
            update={"title": "B", "updated_at": flow.created_at + timedelta(seconds=2)}
        ),
    )
    assert ConsoleStore(store._db).detail(flow.id).title == "A"
    assert archive.versions(flow.id, item.key).total == 3
