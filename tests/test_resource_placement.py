"""First-start scheduling across independent polling connections."""

import asyncio
import threading
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

from app.contracts.protocol.execution import AskResult, AskTask, Failed, WorkspaceInitResult
from app.controler.config import ServerSettings
from app.controler.workflow.ask import AskJobs
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.placement import PlacementService
from app.controler.workflow.service import ControlService
from app.domain.ask import (
    AskFailure,
    AskMessage,
    InferenceCapability,
    StandaloneAskInput,
    StandaloneAskOutput,
)
from app.domain.models import FlowPriority, JobState
from app.domain.scheduling.policy import evaluate
from app.domain.scheduling.resources import (
    GPU,
    GiB,
    ResourceSnapshot,
    SchedulingDemand,
    resource_fit,
)
from app.github import GitHubError, GitHubErrorKind, Issue
from app.persistence.jobs import JobStore
from tests.github import RecordingGitHub
from tests.test_coordinator import apply_result, coordinator, finish_naming_and_claim
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414 -- fixture re-export
from tests.test_workspace_claims import connect, finish, provision
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import StubStandaloneAsk, stub_standalone_ask
from tests.workspace_fixtures import report_settled


@pytest.mark.parametrize(("competitor", "losses"), [("docs", 3), ("deploy", 15)])
async def test_inferred_priority_ages_only_on_successful_workspace_claims(
    store, service, monkeypatch, competitor, losses,
):
    connect(store, "a", execution_limit=1)
    provision(store, "a")
    provision(store, "a", 1)
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))
    placement = PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test"))
    study = service.create_flow("owner/repo", None, 42, task_content="Compare vendors")
    initial = store.jobs.latest_initial(study.required_attempt_id)

    async def infer(self, task, **kwargs):
        # No resource reports. A classification alone must not introduce resource constraints.
        assert set(task.output_schema["properties"]) == {"priority"}
        priority = "research" if task.messages[-1].content == study.task_content else competitor
        return await StubStandaloneAsk('{"priority":"' + priority + '"}').ask(task)

    monkeypatch.setattr(AskJobs, "ask", infer)
    assert JobSchedulingService(store.database).assign_job("a", "early", "epoch") is None
    for index in range(losses + 1):
        other = service.create_flow("owner/repo", None, 42, task_content=competitor)
        await placement.scan()
        # A fresh scheduler must recover the count from the waiting Flow.
        scheduler = JobSchedulingService(store.database)
        winner = scheduler.assign_job("a", f"claim-{index}", "epoch")
        if index == losses:
            assert winner.id == initial.id
            assert store.flows.get_flow(study.id).scheduling_misses == 0
            assert store.flows.get_flow(study.id).priority == "research"
            break
        assert winner.flow_id == other.id
        assert scheduler.assign_job("a", "full", "epoch") is None
        assert store.flows.get_flow(study.id).scheduling_misses == index + 1
        finish(store, winner)
        assert store.flows.release_flow_execution(other.id)


@pytest.mark.parametrize("disconnect", [False, True])
async def test_classification_without_compatible_provider_releases_initial(store, service, clock, disconnect):
    # JSON alone is insufficient. An unclaimed Ask has no execution timeout.
    connect(store, "a")
    provision(store, "a")
    connect(store, "provider")
    capability = InferenceCapability(adapter_version="mock", max_output_bytes=4096 if disconnect else 2048)
    store.workers.worker_ready("provider", "epoch", capability)
    flow = service.create_flow("owner/repo", None, 42, task_content="Compare vendors")
    placement = PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test"))
    await placement.scan()
    if disconnect:
        assert any(job.budget and job.state == JobState.QUEUED for job in store.jobs.list_jobs(flow.id))
        store.workers.worker_disconnected("provider", connection_epoch="epoch")
        assert store.assignments.sweep_expired_assignments() == (0, 0)
        clock.now += store.database.recovery_grace
        assert store.assignments.sweep_expired_assignments() == (0, 1)
        await placement.scan()
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FEAT
    assert not any(job.budget and job.state == JobState.QUEUED for job in store.jobs.list_jobs(flow.id))
    assert JobSchedulingService(store.database).assign_job("a", "claim", "epoch").flow_id == flow.id


async def _answer_placement(store, github, flow, source, response, epoch="epoch"):
    job = JobSchedulingService(store.database).assign_job(
        "provider", source, epoch, execute=False, blocked_flows=frozenset(),
    )
    assert job.source_key == source
    task = AskTask.from_job(job).invocation_input(job)
    assert task.messages[-1].content == flow.task_content
    assert ("priority" in task.output_schema["properties"]) == (not source.startswith("placement_resources"))
    assert store.assignments.authorize_dispatch(job.id, "provider", source, epoch)
    assert store.assignments.start_assignment(job.id, job.attempt_id, "provider", source, epoch)
    subject = coordinator(store, github)
    if isinstance(response, AskFailure):
        failure = Failed(job_id=job.id, assignment_token=source, error=response)
        store.assignments.record_assignment_result(job.id, "provider", source, epoch, failure)
        assert await subject.results.apply(job.id) == JobState.FAILED
    else:
        answer = await StubStandaloneAsk(response).ask(task)
        assert await apply_result(subject, job, AskResult(output=answer)) == JobState.DONE
    return job.id


def _connect_cpu(store):
    connect(store, "cpu")
    provision(store, "cpu")
    store.workers.report_resources("cpu", "epoch", machine(0).model_copy(update={"gpus": []}))


@pytest.fixture
async def queued_resource_followup(store, service):
    # The inference provider can finish classification before any execution worker registers.
    connect(store, "provider")
    capability = StubStandaloneAsk().inference_capability()
    store.workers.worker_ready("provider", "epoch", capability)
    flow = service.create_flow("owner/repo", None, 42, task_content="Fix training on CUDA")
    github = RecordingGitHub()
    placement = PlacementService(store.database, github, ServerSettings(database_url="test"))
    await placement.scan()
    await _answer_placement(store, github, flow, "placement", '{"priority":"fix"}')
    await placement.scan()
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FIX
    _connect_cpu(store)
    assert JobSchedulingService(store.database).assign_job("cpu", "early", "epoch") is None
    await placement.scan()
    followup, = [job for job in store.jobs.list_jobs(flow.id) if job.source_key == "placement_resources"]
    return github, placement, flow, followup


@pytest.mark.parametrize("restart", [None, "queued", "reserved"])
async def test_late_resources_assess_frozen_input_without_reclassifying(store, queued_resource_followup, restart):
    github, placement, flow, followup = queued_resource_followup
    claim = JobSchedulingService(store.database).assign_job
    epoch = "epoch"
    if restart:
        # A controller can stop between claim and dispatch authorization.
        if restart == "reserved":
            assert claim("provider", "lost", epoch, execute=False, blocked_flows=frozenset()).id == followup.id
        store.workers.recover_abandoned_assignments()
        await placement.scan()
        assert store.assignments.sweep_expired_assignments() == (0, 0)
        assert store.jobs.get_job(followup.id).state == JobState.QUEUED
        epoch = "reconnected"
        connect(store, "provider", epoch=epoch)
        store.workers.worker_ready("provider", epoch, StubStandaloneAsk().inference_capability())
        _connect_cpu(store)
    await placement.scan()
    assert await _answer_placement(
        store, github, flow, "placement_resources",
        '{"tier":"small","hard_constraints":{"gpu_backend":"cuda"},"evidence":["CUDA"]}', epoch,
    ) == followup.id
    await placement.scan()
    assert len(store.jobs.list_jobs(flow.id)) == 3
    assert claim("cpu", "wrong", "epoch") is None
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FIX
    assert evaluate(store.assignments.scheduling_snapshot([flow.id]))[flow.id].summary.can_reassess
    connect(store, "gpu")
    provision(store, "gpu")
    store.workers.report_resources("gpu", "epoch", machine(12))
    assert claim("gpu", "ok", "epoch").flow_id == flow.id


async def test_startup_does_not_lock_queued_resource_followup_during_cancel(store, queued_resource_followup):
    # Cancellation owns the Flow and its published card before it can retire the queued Ask.
    _, _, flow, followup = queued_resource_followup
    with store.transaction() as cancelling:
        cancelling.lock_workflow(flow.id)
        cancelling.database.exec("SELECT 1 FROM console_flows WHERE flow_id=%s FOR UPDATE", (flow.id,))
        with store.transaction() as startup:
            startup.database.exec("SET LOCAL lock_timeout='500ms'")
            startup.workers.recover_abandoned_assignments()
        ControlService(database=cancelling.database).cancel(flow)
    assert store.jobs.get_job(followup.id).state == JobState.FAILED


@pytest.mark.parametrize("provider_returns", [True, False])
async def test_expired_reservation_retries_resource_assessment_once(
    store, clock, queued_resource_followup, provider_returns,
):
    # Restart after the lease expires, before the provider can reconnect or see the reservation.
    github, placement, flow, followup = queued_resource_followup
    claim = JobSchedulingService(store.database).assign_job
    assert claim("provider", "lost", "epoch", execute=False, blocked_flows=frozenset()).id == followup.id
    clock.now += store.database.lease_duration + timedelta(seconds=1)
    store.workers.recover_abandoned_assignments()
    assert store.jobs.get_job(followup.id).budget.summary.last_failure_code == "execution_timeout"
    await asyncio.gather(placement.scan(), placement.scan())
    restarted = PlacementService(store.database, github, placement.settings)
    await restarted.scan()
    retry, = [job for job in store.jobs.list_jobs(flow.id) if job.state == JobState.QUEUED and job.budget]
    assert retry.source_job_id == followup.source_job_id
    assert retry.budget.logical_call_id != followup.budget.logical_call_id
    assert not store.assignments.pending_assessments()
    _connect_cpu(store)
    assert claim("cpu", "early", "epoch") is None
    if not provider_returns:
        sweep = store.assignments.sweep_expired_assignments
        assert sweep() == (0, 0)
        clock.now += store.database.recovery_grace
        assert sweep() == (0, 1)
        await restarted.scan()
        await restarted.scan()
        assert store.jobs.get_job(retry.id).state == JobState.FAILED
        assert len(store.jobs.list_jobs(flow.id)) == 4
        assert store.jobs.latest_initial(flow.required_attempt_id).payload["placement"]["degraded"]
        assert store.flows.get_flow(flow.id).priority == FlowPriority.FIX
        return
    connect(store, "provider", epoch="back")
    store.workers.worker_ready("provider", "back", StubStandaloneAsk().inference_capability())
    assert await _answer_placement(
        store, github, flow, "placement_resources_retry",
        '{"tier":"small","hard_constraints":{"gpu_backend":"cuda"},"evidence":["CUDA"]}', "back",
    ) == retry.id
    await restarted.scan()
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FIX
    assert claim("cpu", "wrong", "epoch") is None
    connect(store, "gpu")
    provision(store, "gpu")
    store.workers.report_resources("gpu", "epoch", machine(12))
    assert claim("gpu", "ok", "epoch").flow_id == flow.id


async def test_provider_cancel_finishes_live_placement(store, queued_resource_followup):
    # The provider stopped its own call. The user still expects the Flow to run.
    github, placement, flow, _ = queued_resource_followup
    await _answer_placement(store, github, flow, "placement_resources", AskFailure(code="cancelled"))
    await placement.scan()
    assert not store.assignments.pending_assessments()
    assert len(store.jobs.list_jobs(flow.id)) == 3
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FIX
    assert store.jobs.latest_initial(flow.required_attempt_id).payload["placement"]["degraded"]
    assert JobSchedulingService(store.database).assign_job("cpu", "fallback", "epoch").flow_id == flow.id


async def test_retry_after_survives_restart(store, clock, queued_resource_followup):
    # A late first scan must count from settlement, and repeated scans cannot restart the cooldown.
    github, placement, flow, _ = queued_resource_followup
    failure = AskFailure(code="rate_limited", retry_after_seconds=30)
    await _answer_placement(store, github, flow, "placement_resources", failure)
    clock.now += timedelta(seconds=10)
    await placement.scan()
    assert len(store.jobs.list_jobs(flow.id)) == 3
    restarted = PlacementService(store.database, github, placement.settings)
    clock.now += timedelta(seconds=19)
    await restarted.scan()
    assert len(store.jobs.list_jobs(flow.id)) == 3
    assert JobSchedulingService(store.database).assign_job("cpu", "early", "epoch") is None
    clock.now += timedelta(seconds=1)
    await asyncio.gather(placement.scan(), restarted.scan())
    assert len(store.jobs.list_jobs(flow.id)) == 4
    await _answer_placement(
        store, github, flow, "placement_resources_retry", '{"tier":"small","hard_constraints":{},"evidence":[]}',
    )
    await restarted.scan()
    assert not store.jobs.latest_initial(flow.required_attempt_id).payload["placement"]["degraded"]


async def test_consume_failure_read_error_does_not_spend_retry(store, queued_resource_followup, monkeypatch):
    # A database outage while consuming a failure must leave the original job available for the next scan.
    github, placement, flow, original = queued_resource_followup
    await _answer_placement(store, github, flow, "placement_resources", AskFailure(code="busy"))

    def unavailable(self, job_id):
        assert job_id == original.id
        raise psycopg.OperationalError("temporary disconnect")

    with monkeypatch.context() as patch:
        patch.setattr(JobStore, "consume_failure", unavailable)
        await placement.scan()
    assert not store.jobs.get_job(original.id).failure_consumed
    assert len(store.jobs.list_jobs(flow.id)) == 3
    assert store.assignments.pending_assessments()
    await placement.scan()
    await placement.scan()
    assert store.jobs.get_job(original.id).failure_consumed
    retry, = [job for job in store.jobs.list_jobs(flow.id) if job.source_key == "placement_resources_retry"]
    assert retry.state == JobState.QUEUED


async def test_invalid_priority_retry_keeps_valid_cuda_requirement(store, service, monkeypatch):
    # A malformed classification must not discard the first response's valid resource evidence.
    _connect_cpu(store)
    connect(store, "provider")
    store.workers.worker_ready("provider", "epoch", StubStandaloneAsk().inference_capability())
    flow = service.create_flow("owner/repo", None, 42, task_content="Fix training on CUDA")
    github = RecordingGitHub()
    placement = PlacementService(store.database, github, ServerSettings(database_url="test"))
    await placement.scan()
    original = await _answer_placement(
        store, github, flow, "placement",
        '{"priority":"wrong","tier":"small","hard_constraints":{"gpu_backend":"cuda"},"evidence":["CUDA"]}',
    )
    # A deployment can change the prompt, schema and limits after the first response.
    frozen = AskTask.from_job(store.jobs.get_job(original)).input
    changed = StandaloneAskInput(
        messages=[AskMessage(role="user", content="changed")], output_schema={"type": "string"},
        max_output_bytes=512, timeout_seconds=5,
    )
    monkeypatch.setattr(placement, "_request", lambda *args: changed)
    await placement.scan()
    assert store.flows.get_flow(flow.id).priority is None
    retry = await _answer_placement(store, github, flow, "placement_retry", '{"priority":"fix"}')
    replay = AskTask.from_job(store.jobs.get_job(retry)).input
    assert replay.request_id != frozen.request_id
    assert replay == frozen.model_copy(update={"request_id": replay.request_id})
    await placement.scan()
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FIX
    assert JobSchedulingService(store.database).assign_job("cpu", "wrong", "epoch") is None
    assert len(store.jobs.list_jobs(flow.id)) == 3


async def test_queued_resource_followup_loses_provider(store, clock, queued_resource_followup):
    # Repeated restarts during a single outage must not extend the recovery window.
    _, placement, flow, followup = queued_resource_followup
    sweep = store.assignments.sweep_expired_assignments
    store.workers.recover_abandoned_assignments()
    assert sweep() == (0, 0)
    clock.now += store.database.recovery_grace - timedelta(seconds=1)
    await placement.scan()
    assert store.jobs.get_job(followup.id).state == JobState.QUEUED
    store.workers.recover_abandoned_assignments()
    clock.now += timedelta(seconds=1)
    assert sweep() == (0, 1)
    await placement.scan()
    assert store.jobs.get_job(followup.id).state == JobState.FAILED
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FIX
    assert not store.assignments.pending_assessments()


async def test_queued_resource_followup_survives_separate_outages(store, clock, queued_resource_followup):
    # A compatible provider can return without immediately claiming the waiting Ask.
    _, placement, _, followup = queued_resource_followup
    sweep = store.assignments.sweep_expired_assignments
    store.workers.recover_abandoned_assignments()
    sweep()
    connect(store, "provider", epoch="back")
    store.workers.worker_ready("provider", "back", StubStandaloneAsk().inference_capability())
    clock.now += store.database.recovery_grace
    assert sweep() == (0, 0)
    store.workers.recover_abandoned_assignments()
    await placement.scan()
    assert sweep() == (0, 0)
    assert store.jobs.get_job(followup.id).state == JobState.QUEUED


def machine(vram, cores=8, os="linux"):
    return ResourceSnapshot(
        os=os,
        arch="x86_64",
        available_cores=cores,
        available_ram_bytes=16 * GiB,
        free_disk_bytes=40 * GiB,
        gpus=[GPU(backend="cuda", free_vram_bytes=vram * GiB)],
    )


@pytest.mark.parametrize("recover", [False, True])
async def test_first_start_waits_for_inference_and_matching_device(
    store, service, monkeypatch, recover
):
    flow = service.create_flow("owner/repo", None, 42, task_content="Linux x86_64 CUDA 12 GiB")
    for worker, sample in [("a", machine(24, os="macos")), ("b", machine(14)), ("c", machine(4))]:
        connect(store, worker)
        provision(store, worker)
        store.workers.report_resources(worker, "epoch", sample)
    store.workers.worker_ready("b", "epoch", InferenceCapability(adapter_version="mock"))
    placement = PlacementService(
        store.database, RecordingGitHub(), ServerSettings(database_url="test")
    )
    claim = JobSchedulingService(store.database).assign_job
    assert claim("a", "early", "epoch") is None

    async def infer(self, task, **kwargs):
        return StandaloneAskOutput(
            request_id=task.request_id,
            request_digest=task.digest,
            adapter_version="mock",
            text='{"priority":"feat","tier":"large","evidence":["Linux x86_64 CUDA 12 GiB"],"hard_constraints":'
            '{"os":"linux","arch":"x86_64","gpu_backend":"cuda"}}',
        )

    monkeypatch.setattr(AskJobs, "ask", infer)
    await placement.scan()
    assert claim("a", "wrong-platform", "epoch") is None
    # Winning another job on macOS must not age a Linux-only job in the same repository.
    other = service.create_flow("owner/repo", None, 42, task_content="macOS")
    mac_job = store.jobs.latest_initial(other.required_attempt_id)
    assert store.assignments.freeze_assessment(mac_job, "macOS")
    demand = SchedulingDemand.model_validate(
        {"tier": "small", "evidence": ["macOS"], "hard_constraints": {"os": "macos"}}
    )
    store.assignments.finish_assessment(mac_job, demand, priority=FlowPriority.DOCS, degraded=False)
    assert claim("a", "mac", "epoch").id == mac_job.id
    assert store.flows.get_flow(flow.id).scheduling_misses == 0
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FEAT
    assert claim("c", "lower-score", "epoch") is None
    if recover:
        now = store.database.now()
        monkeypatch.setattr(store.database, "_clock", lambda: now + timedelta(seconds=46))
        assert claim("b", "expired", "epoch") is None
        assert (
            evaluate(store.assignments.scheduling_snapshot([flow.id]))[flow.id].summary.reason
            == "resources_unknown"
        )
        store.workers.report_resources("b", "epoch", machine(4))
        store.workers.report_resources("c", "epoch", machine(4))
        store.workers.report_resources("c", "old", machine(24))
        assert claim("c", "stale", "epoch") is None
        summary = evaluate(store.assignments.scheduling_snapshot([flow.id]))[flow.id].summary
        assert summary.state == "ready" and summary.scores == [81.25, 81.25]
        store.workers.report_resources("b", "epoch", machine(2))
    assert claim("c" if recover else "b", "token", "epoch").flow_id == flow.id


@pytest.mark.parametrize("first", ["a", "b"])
def test_available_capacity_beats_poll_order(store, service, first):
    flow = service.create_flow("owner/repo", None, 42, task_content="build")
    second = "b" if first == "a" else "a"
    for worker, cores in [(first, 1), (second, 8)]:
        connect(store, worker)
        provision(store, worker)
        store.workers.report_resources(worker, "epoch", machine(0, cores))
    assert JobSchedulingService(store.database).assign_job(first, "early", "epoch") is None
    assert JobSchedulingService(store.database).assign_job(second, "token", "epoch").flow_id == flow.id


@pytest.mark.parametrize("remote_flow", [None], indirect=True)
@pytest.mark.parametrize("valid", [True, False])
async def test_wire_assessment_before_workspace_binding(store, remote_flow, monkeypatch, valid):
    flow, server, github, worker, _ = remote_flow
    monkeypatch.setattr("app.worker.transport.workspace.sample", lambda root: machine(12))
    model = StubStandaloneAsk(
        '{"priority":"fix","tier":"small","hard_constraints":{},"evidence":[]}' if valid else '{"tier":"invalid"}'
    )
    release = asyncio.Event()
    schemas = []

    async def paused(task, **kwargs):
        schemas.append(task.output_schema)
        await release.wait()
        return await model.ask(task, **kwargs)

    stub_standalone_ask(monkeypatch, worker, paused)
    placement = PlacementService(server.database, github, server.settings)
    async with remote_connection(server, worker):
        await wait_until(lambda: bool(store.assignments.pending_assessments()))
        await placement.scan()
        await placement.scan()
        initial = store.jobs.latest_initial(flow.required_attempt_id)
        assert store.database.scalar("SELECT count(*) FROM jobs WHERE kind='ask' AND budget IS NOT NULL") == 1
        assert (
            store.database.scalar(
                "SELECT source_job_id FROM jobs WHERE kind='ask' AND budget IS NOT NULL AND source_key='placement'"
            )
            == initial.id
        )
        await wait_until(lambda: bool(schemas))
        assert not store.assignments.pending_assessments()
        epoch = store.workers.list_workers()[0].connection_epoch
        assert JobSchedulingService(store.database).assign_job(worker.worker_id, "pending", epoch) is None
        assert store.flows.get_flow_execution(flow.id) is None

        # Recreate the service while the job runs. Only the result notification
        # can advance it before the long recovery interval.
        listener = server.database.listener
        async with asyncio.TaskGroup() as group:
            watching = group.create_task(listener.run(lambda _: None, lambda: None, lambda: None))
            await asyncio.wait_for(listener.first_listen.wait(), 5)
            service = PlacementService(server.database, github, server.settings)
            checked = asyncio.Event()
            scan = service.scan

            async def observe_scan():
                await scan()
                checked.set()

            monkeypatch.setattr(service, "scan", observe_scan)
            scanning = group.create_task(service.run(interval=120))
            await asyncio.wait_for(checked.wait(), 5)
            release.set()
            await wait_until(lambda: store.flows.get_flow_execution(flow.id) is not None)
            if not valid:
                # Invalid structured output gets exactly one retry with the original schema.
                assert len(schemas) == 2
                assert schemas.pop() == schemas[0]
            scanning.cancel()
            watching.cancel()
        # Codex requires every declared property, including nested fields with defaults.
        (schema,) = schemas
        for obj in (schema, schema["$defs"]["HardConstraints"]):
            assert set(obj.get("required", [])) == set(obj["properties"])
            assert obj["additionalProperties"] is False
        assert store.database.scalar("SELECT payload #>> '{placement,demand,tier}' FROM jobs WHERE kind='initial'") == (
            "small" if valid else "medium"
        )
        assert store.flows.get_flow(flow.id).priority == ("fix" if valid else "feat")


@pytest.mark.usefixtures("recording_resources")
async def test_issue_input_frozen_before_inference_reaches_coding(store, service, monkeypatch):
    flow = service.create_flow("owner/repo", 8, 42)
    connect(store, "worker-a")
    provision(store, "worker-a")
    store.workers.report_resources("worker-a", "epoch", machine(12))
    store.workers.worker_ready("worker-a", "epoch", InferenceCapability(adapter_version="mock"))
    github = RecordingGitHub()
    github.refs = {}
    subject = coordinator(store, github)
    placement = PlacementService(store.database, github, subject.settings)
    reads = []

    async def edited(issue):
        reads.append(issue.number)
        return Issue(
            issue.repository,
            issue.number,
            title="Build",
            body="CPU" if len(reads) == 1 else "GPU",
            state="open",
        )

    async def infer(self, task, **kwargs):
        assert task.messages[-1].content == "Build\n\nCPU"
        return await StubStandaloneAsk('{"priority":"feat","tier":"small","hard_constraints":{},"evidence":[]}').ask(
            task
        )

    monkeypatch.setattr(Issue, "refetch", edited)
    monkeypatch.setattr(AskJobs, "ask", infer)
    await placement.scan()
    initial = JobSchedulingService(store.database).assign_job("worker-a", "init-token", "epoch")
    await subject.initialize_execution(initial, "worker-a", "init-token", "epoch")
    assert store.assignments.start_assignment(
        initial.id, flow.required_attempt_id, "worker-a", "init-token", "epoch"
    )
    assert await apply_result(subject, initial, WorkspaceInitResult()) is JobState.DONE
    report_settled(store, initial.id, epoch="epoch")
    ask = store.jobs.get_job(store.flows.get_flow(flow.id).title_job_id)
    assert ask.payload["ask"]["input"]["task_content"] == "Build\n\nCPU"
    coding = await finish_naming_and_claim(store, subject, initial, "worker-a", "coding", "epoch")
    assert coding.payload["coding"]["task_content"] == "Build\n\nCPU"
    assert reads == [8]


@pytest.mark.parametrize("kind", [GitHubErrorKind.NOT_FOUND, GitHubErrorKind.TRANSIENT])
async def test_issue_failure_settles_before_placement(store, service, monkeypatch, kind):
    flow = service.create_flow("owner/repo", 8, 42)
    connect(store, "a")
    provision(store, "a")
    store.workers.report_resources("a", "epoch", machine(12))
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))
    github = RecordingGitHub()
    subject = coordinator(store, github)
    subject.settings.prepare_max_failures = 2
    placement = PlacementService(store.database, github, subject.settings)

    async def fail(issue):
        raise GitHubError(kind, "issue")

    monkeypatch.setattr(Issue, "refetch", fail)
    await placement.scan()
    job = store.jobs.latest_initial(flow.required_attempt_id)
    assert job.prepare_failures == 1
    if kind == GitHubErrorKind.TRANSIENT:
        assert job.prepare_next_at is not None
        await placement.scan()
        assert store.jobs.get_job(job.id).prepare_failures == 1
        monkeypatch.setattr(store.database, "_clock", lambda: job.prepare_next_at)
        await placement.scan()
    await subject.results.recover_pending_results()
    assert store.jobs.get_job(job.id).state is JobState.FAILED
    assert store.flows.get_flow_execution(flow.id) is None
    assert not store.assignments.pending_assessments()


@pytest.mark.parametrize(
    "gpu,reason", [("any", None), ("required", "gpu_unavailable"), ("cuda", "gpu_unavailable")]
)
def test_gpu_choice_and_tier_scoring(gpu, reason):
    now = datetime.now(UTC)
    demand = SchedulingDemand.model_validate(
        {
            "hard_constraints": {"os": "any", "arch": "any", "gpu_backend": gpu},
            "tier": "large",
            "evidence": [],
        }
    )
    cpu = machine(0).model_copy(update={"gpus": []})
    assert resource_fit(demand, cpu, now, now)[1] == reason
    metal = cpu.model_copy(update={"gpus": [GPU(backend="metal")]})
    assert resource_fit(demand, metal, now, now)[1] == (
        "gpu_unavailable" if gpu == "cuda" else None
    )
    assert resource_fit(demand, machine(4), now, now) == (100 if gpu == "any" else 81.25, None)


def test_numeric_minima_are_not_inference_options():
    with pytest.raises(ValueError, match="min_vram_bytes"):
        SchedulingDemand.model_validate(
            {"tier": "large", "evidence": [], "hard_constraints": {"min_vram_bytes": 12 * GiB}}
        )


def test_placement_cannot_adopt_an_unrelated_inference(store, service):
    flow = service.create_flow("owner/repo", None, 42, task_content="build")
    initial = store.jobs.latest_initial(flow.required_attempt_id)
    assert store.assignments.freeze_assessment(initial, "build")
    task = StandaloneAskInput(messages=[AskMessage(role="user", content="build")])
    generic = store.jobs.enqueue_ask(AskTask(input=task), flow_id=flow.id)
    with pytest.raises(ValueError, match="another source"):
        store.jobs.enqueue_ask(AskTask(input=task), flow_id=flow.id, initial=initial)
    assert store.jobs.get_job(generic.id).source_job_id is None


def test_placement_preserves_initial_payload_and_scores_cuda(store, service):
    flow = service.create_flow("owner/repo", None, 42, task_content="CUDA 12 GiB")
    connect(store, "a")
    provision(store, "a")
    store.workers.report_resources("a", "epoch", machine(4))
    initial = store.jobs.latest_initial(flow.required_attempt_id)
    assert store.assignments.freeze_assessment(initial, "CUDA 12 GiB")
    demand = SchedulingDemand.model_validate(
        {"tier": "large", "evidence": ["CUDA"], "hard_constraints": {"gpu_backend": "cuda"}}
    )
    store.assignments.finish_assessment(initial, demand, priority=FlowPriority.FEAT, degraded=False)
    saved = store.jobs.latest_initial(flow.required_attempt_id).payload
    assert saved["workspace_init"]["flow_id"] == flow.id
    assert saved["placement"]["content"] == "CUDA 12 GiB"
    assert saved["placement"]["demand"]["tier"] == "large"
    status = evaluate(store.assignments.scheduling_snapshot([flow.id]))[flow.id]
    assert status.summary.scores == [81.25]
    assert JobSchedulingService(store.database).assign_job("a", "token", "epoch").flow_id == flow.id


async def test_placement_queries_leave_the_controller_loop_free(store, monkeypatch):
    service = PlacementService(
        store.database, RecordingGitHub(), ServerSettings(database_url="test")
    )
    loop_thread = threading.get_ident()
    queries = []

    def pending():
        queries.append(threading.get_ident())
        return []

    monkeypatch.setattr(service.store, "pending_assessments", pending)
    await service.scan()
    assert queries and loop_thread not in queries


def test_delayed_sample_cannot_release_unobserved_claim(store, service):
    from app.contracts.protocol.execution import execution_call_id

    connect(store, "a")
    provision(store, "a")
    provision(store, "a", 1)
    for issue in (1, 2):
        service.create_flow("owner/repo", None, issue, task_content="build")
    sample = machine(0, cores=4)
    report = store.workers.report_resources
    claim = JobSchedulingService(store.database).assign_job
    report("a", "epoch", sample)
    first = claim("a", "first", "epoch")
    assert first
    report("a", "epoch", sample)
    assert claim("a", "premature", "epoch") is None
    observed = [execution_call_id(first.id, "first")]
    report("a", "epoch", machine(0, cores=0).model_copy(update={"observed_executions": observed}))
    assert claim("a", "exhausted", "epoch") is None
    for token in ("old", "first"):
        observed = [execution_call_id(first.id, token)]
        report("a", "epoch", sample.model_copy(update={"observed_executions": observed}))
        second = claim("a", "second", "epoch")
        if token == "old":
            assert second is None
        else:
            assert second and second.flow_id != first.flow_id


@pytest.mark.parametrize("mask", ["", "-1"])
def test_hidden_cuda_devices(monkeypatch, mask):
    from app.worker import resources

    monkeypatch.setattr(resources.platform, "system", lambda: "Linux")
    monkeypatch.setattr(resources.shutil, "which", lambda _: "nvidia-smi")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", mask)
    assert resources._devices() == []


def test_cuda_mask_uses_driver_order_and_only_visible_memory(monkeypatch):
    from app.worker import resources

    monkeypatch.setattr(resources.platform, "system", lambda: "Linux")
    monkeypatch.setattr(resources.shutil, "which", lambda _: "nvidia-smi")
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "0")

    def query(command):
        if command[0] == "nvidia-smi":
            return ["GPU-hidden, 24576, 24576", "GPU-visible, 8192, 4096"]
        return ["GPU-visible"]

    monkeypatch.setattr(resources, "_query", query)
    assert resources._devices() == [GPU(backend="cuda", vram_bytes=8 * GiB, free_vram_bytes=4 * GiB)]


def test_zero_headroom_waits_but_partial_capacity_scores():
    from app.domain.scheduling.resources import DEFAULT_DEMAND

    now = datetime.now(UTC)
    for field in ("available_cores", "available_ram_bytes", "free_disk_bytes"):
        empty = machine(4).model_copy(update={field: 0})
        assert resource_fit(DEFAULT_DEMAND, empty, now, now)[1] == "resources_pending"
    assert resource_fit(DEFAULT_DEMAND, machine(4, 2), now, now) == (83.333, None)


async def test_retry_unbound_flow_reassesses_once(store, service, monkeypatch):
    flow = service.create_flow("owner/repo", None, 42, task_content="CUDA documentation")
    connect(store, "a")
    provision(store, "a")
    store.workers.report_resources("a", "epoch", machine(0).model_copy(update={"gpus": []}))
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))
    placement = PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test"))
    calls = []

    async def infer(self, task, **kwargs):
        calls.append(task.request_id)
        assert ("priority" in task.output_schema["properties"]) == (len(calls) == 1)
        gpu = "cuda" if len(calls) == 1 else "any"
        return StandaloneAskOutput(
            request_id=task.request_id, request_digest=task.digest, adapter_version="mock",
            text='{"priority":"docs","tier":"small","evidence":["CUDA"],"hard_constraints":{"gpu_backend":"' + gpu + '"}}',
        )

    monkeypatch.setattr(AskJobs, "ask", infer)
    await placement.scan()
    assert JobSchedulingService(store.database).assign_job("a", "early", "epoch") is None
    assert evaluate(store.assignments.scheduling_snapshot([flow.id]))[flow.id].summary.can_reassess
    assert service.retry(flow)
    assert not service.retry(flow)
    await placement.scan()
    assert len(set(calls)) == 2
    assert store.flows.get_flow(flow.id).priority == "docs"
    assert JobSchedulingService(store.database).assign_job("a", "placed", "epoch").flow_id == flow.id
    assert not service.retry(flow)


def test_host_cpu_uses_busy_percentage(tmp_path, monkeypatch, worker_cpu):
    from app.worker import resources

    monkeypatch.setattr(resources, "CGROUP", tmp_path)
    monkeypatch.setattr(resources.psutil, "cpu_percent", lambda interval: 25)
    assert worker_cpu(8) == (8, 6)


def test_container_uses_quota_and_cgroup_usage(tmp_path, monkeypatch, worker_cpu):
    from types import SimpleNamespace

    from app.worker import resources

    monkeypatch.setattr(resources, "_cpu", worker_cpu)
    (tmp_path / "cpu.max").write_text("400000 100000")
    (tmp_path / "memory.max").write_text(str(8 * GiB))
    (tmp_path / "memory.current").write_text(str(3 * GiB))
    stat = tmp_path / "cpu.stat"
    stat.write_text("usage_usec 100000")
    monkeypatch.setattr(resources, "CGROUP", tmp_path, raising=False)
    monkeypatch.setattr(resources.psutil, "cpu_count", lambda: 64)
    monkeypatch.setattr(resources.os, "sched_getaffinity", lambda _: set(range(64)), raising=False)
    monkeypatch.setattr(resources, "_devices", list)
    monkeypatch.setattr(resources.psutil, "cpu_percent", lambda interval: 0)
    monkeypatch.setattr(resources.psutil, "virtual_memory", lambda: SimpleNamespace(total=64 * GiB, available=32 * GiB))
    with monkeypatch.context() as clock:
        ticks = iter([0.0, 0.1])
        clock.setattr(resources, "monotonic", lambda: next(ticks), raising=False)
        clock.setattr(resources, "sleep", lambda _: stat.write_text("usage_usec 400000"), raising=False)
        snapshot = resources.sample(tmp_path)
    assert snapshot.cpu_cores == 4 and snapshot.available_cores == pytest.approx(1)
    assert snapshot.ram_bytes == 8 * GiB and snapshot.available_ram_bytes == 5 * GiB


def test_one_reservation_calculation_per_worker_per_scan(store, service, monkeypatch):
    from unittest.mock import Mock

    from app.persistence import assignments

    connect(store, "a", limit=3)
    for index in range(3):
        provision(store, "a", index)
        service.create_flow("owner/repo", None, index + 1, task_content="build")
    store.workers.report_resources("a", "epoch", machine(0))
    assert JobSchedulingService(store.database).assign_job("a", "first", "epoch")
    identify = Mock(wraps=assignments.execution_call_id)
    monkeypatch.setattr(assignments, "execution_call_id", identify)
    ids = store.database.all("SELECT flow_id FROM jobs WHERE state='queued'")
    for count in (1, 2):
        statuses = evaluate(store.assignments.scheduling_snapshot([row["flow_id"] for row in ids]))
        assert len(statuses) == 2
        assert all(status.summary.scores == [100] for status in statuses.values())
        assert identify.call_count == count


def test_placement_does_not_extend_jobs_schema(store):
    store.init_db()
    assert not store.database.exists(
        "SELECT FROM pg_attribute WHERE attrelid='jobs'::regclass AND NOT attisdropped"
        " AND attname IN ('assessment', 'demand', 'placed_at', 'resource_score', 'scheduling_misses', 'workspace_turn_id')"
    )
