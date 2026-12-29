"""First-start scheduling across independent polling connections."""

import asyncio
import threading
from datetime import UTC, datetime, timedelta

import pytest

from app.contracts.protocol.execution import AskTask, Failed, WorkspaceInitResult
from app.controler.config import ServerSettings
from app.controler.workflow.ask import AskJobs
from app.controler.workflow.job_scheduling import JobSchedulingService
from app.controler.workflow.placement import PlacementService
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
from tests.flow_fixtures import commit_result
from tests.github import RecordingGitHub
from tests.test_coordinator import apply_result, coordinator, finish_naming_and_claim
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414 -- fixture re-export
from tests.test_workspace_claims import connect, provision
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import StubStandaloneAsk, stub_standalone_ask
from tests.workspace_fixtures import report_settled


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

    async def infer(self, task):
        return StandaloneAskOutput(
            request_id=task.request_id,
            request_digest=task.digest,
            adapter_version="mock",
            text='{"tier":"large","evidence":["Linux x86_64 CUDA 12 GiB"],"hard_constraints":'
            '{"os":"linux","arch":"x86_64","gpu_backend":"cuda"}}',
        )

    monkeypatch.setattr(AskJobs, "ask", infer)
    await placement.scan()
    assert claim("a", "wrong-platform", "epoch") is None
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


@pytest.mark.parametrize("remote_priority", [None])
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
            scanning.cancel()
            watching.cancel()
        # Codex requires every declared property, including nested fields with defaults.
        assert len(schemas) == (1 if valid else 2)
        schema = schemas[0]
        for obj in (schema, schema["$defs"]["HardConstraints"]):
            assert set(obj.get("required", [])) == set(obj["properties"])
            assert obj["additionalProperties"] is False
        assert store.database.scalar("SELECT payload #>> '{placement,demand,tier}' FROM jobs WHERE kind='initial'") == (
            "small" if valid else "medium"
        )


@pytest.mark.usefixtures("recording_resources")
async def test_issue_input_frozen_before_inference_reaches_coding(store, service, monkeypatch):
    flow = service.create_flow("owner/repo", 8, 42)
    connect(store, "worker-a")
    provision(store, "worker-a")
    store.workers.report_resources("worker-a", "epoch", machine(12))
    store.workers.worker_ready("worker-a", "epoch", InferenceCapability(adapter_version="mock"))
    github = RecordingGitHub(refs={})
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

    async def infer(self, task):
        assert task.messages[-1].content == "Build\n\nCPU"
        return await StubStandaloneAsk('{"tier":"small","hard_constraints":{},"evidence":[]}').ask(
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
        store.jobs.enqueue_ask(AskTask(input=task), flow_id=flow.id, initial_id=initial.id)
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
    store.assignments.finish_assessment(initial.id, demand, degraded=False)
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

    async def infer(self, task):
        calls.append(task.request_id)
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
        " AND attname IN ('assessment', 'demand', 'placed_at', 'resource_score')"
    )


async def assess_pair(store, service, monkeypatch, *, with_ask=False):
    study = service.create_flow("owner/repo", None, 42, task_content="compare pricing")
    if with_ask:
        store.jobs.enqueue_ask(AskTask(input=StandaloneAskInput(messages=[AskMessage(role="user", content="summarize")])))
    release = service.create_flow("owner/repo", None, 42, task_content="deploy")
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))

    async def infer(self, task):
        priority = "deploy" if self.flow_id == release.id else "research"
        return await StubStandaloneAsk(
            '{"priority":"' + priority + '","tier":"medium","hard_constraints":{},"evidence":[]}'
        ).ask(task)

    monkeypatch.setattr(AskJobs, "ask", infer)
    await PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test")).scan()
    return study, release


@pytest.mark.parametrize("order", ["ab", "ba"])
async def test_priority_spills_to_second_worker(store, service, monkeypatch, order):
    # Both prefer a. Choosing each Flow's best machine independently strands b.
    for worker, cores in [("a", 8), ("b", 1)]:
        connect(store, worker, execution_limit=1)
        provision(store, worker)
        store.workers.report_resources(worker, "epoch", machine(0, cores))
    study, release = await assess_pair(store, service, monkeypatch)
    claim = JobSchedulingService(store.database).assign_job
    assigned = {w: claim(w, w, "epoch") for w in order}
    assert assigned["a"].flow_id == release.id
    assert assigned["b"].flow_id == study.id
    assert store.flows.get_flow(study.id).scheduling_misses == 0


@pytest.mark.parametrize("allow_ask", [True, False])
async def test_ask_cannot_split_priority_queue(store, service, monkeypatch, allow_ask):
    # A standalone call inserted between two initializations must not isolate the older one.
    connect(store, "a", execution_limit=1)
    provision(store, "a")
    store.workers.report_resources("a", "epoch", machine(0))
    study, release = await assess_pair(store, service, monkeypatch, with_ask=True)
    claim = JobSchedulingService(store.database).assign_job
    first = claim("a", "one", "epoch", blocked_flows=set() if allow_ask else None)
    if not first.uses_workspace:
        assert allow_ask and store.flows.get_flow(study.id).scheduling_misses == 0
        first = claim("a", "two", "epoch")
    assert first.flow_id == release.id
    assert claim("a", "full", "epoch") is None
    assert store.flows.get_flow(study.id).scheduling_misses == 1


@pytest.mark.parametrize(("competitor", "threshold"), [(FlowPriority.DOCS, 3), (FlowPriority.DEPLOY, 15)])
def test_aging_counts_only_committed_competition(store, service, competitor, threshold):
    # Two directories share one execution slot. Polling or rolling back cannot age a Flow.
    connect(store, "a", execution_limit=1)
    provision(store, "a")
    provision(store, "a", 1)
    create = service.flow_service.create_flow
    study = create("owner/repo", None, 42, task_content="compare prices", priority=FlowPriority.RESEARCH)
    for n in range(1, threshold + 2):
        release = create("owner/repo", None, 42, task_content="urgent", priority=competitor)
        if n == 1:
            with pytest.raises(RuntimeError, match="rollback"), store.transaction() as tx:
                assert JobSchedulingService(tx.database).assign_job("a", "rolled-back", "epoch").flow_id == release.id
                raise RuntimeError("rollback")
            assert store.flows.get_flow(study.id).scheduling_misses == 0
        claim = JobSchedulingService(store.database).assign_job
        job = claim("a", str(n), "epoch")
        if n > threshold:
            assert job.flow_id == study.id
            saved = store.flows.get_flow(study.id)
            assert saved.priority == FlowPriority.RESEARCH and saved.scheduling_misses == 0
            break
        assert job.flow_id == release.id
        assert claim("a", "empty", "epoch") is None
        assert store.flows.get_flow(study.id).scheduling_misses == n
        assert store.assignments.finish_assignment(job.id, "a", str(n), JobState.DONE, "epoch")
        assert store.flows.release_flow_execution(release.id)


@pytest.mark.parametrize("first", ["priority", "constraints"])
async def test_placement_retry_keeps_valid_fields(store, service, monkeypatch, first):
    # A partial answer followed by a timeout must not drop a valid CUDA restriction or priority.
    from app.domain.ask import AskError

    flow = service.create_flow("owner/repo", None, 42, task_content="deploy CUDA")
    connect(store, "a")
    provision(store, "a")
    store.workers.report_resources("a", "epoch", machine(0).model_copy(update={"gpus": []}))
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))
    calls = []

    async def infer(self, task):
        calls.append(task.output_schema["properties"])
        if len(calls) > 1:
            raise AskError(AskFailure(code="execution_timeout"), settled=True)
        text = ('{"priority":"deploy"}' if first == "priority" else
                '{"tier":"small","hard_constraints":{"gpu_backend":"cuda"},"evidence":["CUDA"]}')
        return await StubStandaloneAsk(text).ask(task)

    monkeypatch.setattr(AskJobs, "ask", infer)
    placement = PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test"))
    await placement.scan()
    await placement.scan()
    assert len(calls) == 2 and ("priority" in calls[1]) == (first == "constraints")
    assert store.flows.get_flow(flow.id).priority == ("deploy" if first == "priority" else "feat")
    job = JobSchedulingService(store.database).assign_job("a", "first", "epoch")
    assert (job is None) == (first == "constraints")
    if first == "constraints":
        study = service.flow_service.create_flow(
            "owner/repo", None, 42, task_content="research", priority=FlowPriority.RESEARCH,
        )
        await placement.scan()
        assert JobSchedulingService(store.database).assign_job("a", "next", "epoch").flow_id == study.id
    assert store.flows.get_flow(flow.id).scheduling_misses == 0


async def test_classification_without_reports_expires_after_provider_loss(store, service, monkeypatch):
    flow = service.create_flow("owner/repo", None, 42, task_content="deploy")
    connect(store, "a")
    provision(store, "a")
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))
    placement = PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test"))
    await placement.scan()
    initial, call = store.jobs.list_jobs(flow.id)
    assert set(AskTask.from_job(call).input.output_schema["properties"]) == {"priority"}
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock", formats=frozenset({"text"})))
    store.assignments.sweep_expired_assignments()
    assert store.jobs.get_job(call.id).state is JobState.QUEUED
    later = store.database.now() + store.database.recovery_grace
    monkeypatch.setattr(store.database, "_clock", lambda: later)
    store.assignments.sweep_expired_assignments()
    await placement.scan()
    assert store.flows.get_flow(flow.id).priority == "feat"
    assert JobSchedulingService(store.database).assign_job("a", "claim", "epoch").id == initial.id


@pytest.mark.isolated_schema
def test_priority_upgrade_does_not_refresh_old_cards(store, service):
    from app.persistence.console import ConsoleStore

    flow = service.create_flow("owner/repo", None, 42, task_content="research")
    console = ConsoleStore(store.database)
    assert console.detail(flow.id).priority is None
    store.database.exec("UPDATE console_flows SET facts=facts-'priority' WHERE flow_id=%s", (flow.id,))
    store.database.exec("ALTER TABLE flows DROP COLUMN priority, DROP COLUMN scheduling_misses")
    store.init_db()
    assert console.detail(flow.id).priority == FlowPriority.RESEARCH
    assert not store.database.scalar("SELECT facts ? 'priority' FROM console_flows WHERE flow_id=%s", (flow.id,))


@pytest.mark.usefixtures("recording_resources")
async def test_oversized_issue_can_still_bind(store, service, monkeypatch):
    # A valid Issue can exceed the Ask byte limit once the multibyte text is serialized.
    body = "调" * 45_000

    async def refetch(issue):
        return Issue(issue.repository, issue.number, title="Build", body=body, state="open")

    monkeypatch.setattr(Issue, "refetch", refetch)
    flow = service.create_flow("owner/repo", 8, 42)
    connect(store, "a")
    provision(store, "a")
    store.workers.report_resources("a", "epoch", machine(0))
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))
    placement = PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test"))
    await placement.scan()
    initial, = store.jobs.list_jobs(flow.id)
    assert initial.placement_content == "Build\n\n" + body
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FEAT
    assert initial.payload["placement"]["degraded"]
    assert not store.assignments.pending_assessments()
    assert JobSchedulingService(store.database).assign_job("a", "claim", "epoch").id == initial.id


async def test_placement_retry_uses_saved_failure_time(store, service, monkeypatch):
    # Restart during a rate limit. The original deadline still applies, but a
    # second rate limit must settle immediately without creating a third Job.
    flow = service.create_flow("owner/repo", None, 42, task_content="deploy")
    connect(store, "a")
    store.workers.worker_ready("a", "epoch", InferenceCapability(adapter_version="mock"))
    now = store.database.now()
    monkeypatch.setattr(store.database, "_clock", lambda: now)
    claim = JobSchedulingService(store.database).assign_job

    async def scan():
        await PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test")).scan()

    await scan()
    for token in ("first", "retry"):
        call = claim("a", token, "epoch", execute=False, blocked_flows=set())
        assert store.assignments.authorize_dispatch(call.id, "a", token, "epoch")
        assert store.assignments.start_assignment(call.id, call.attempt_id, "a", token, "epoch")
        result = Failed(job_id=call.id, assignment_token=token, error=AskFailure(code="rate_limited", retry_after_seconds=30))
        assert store.assignments.record_assignment_result(call.id, "a", token, "epoch", result) == "pending"
        assert commit_result(store, call.id, JobState.FAILED)
        await scan()
        if token == "first":
            now += timedelta(seconds=29)
            await scan()
            assert len(store.jobs.list_jobs(flow.id)) == 2
            assert store.flows.get_flow(flow.id).priority is None
            now += timedelta(seconds=1)
            await scan()
    assert len(store.jobs.list_jobs(flow.id)) == 3
    assert store.flows.get_flow(flow.id).priority == FlowPriority.FEAT


async def test_provider_recovery_shares_inventory_and_resets_grace(store, service, monkeypatch):
    # A short outage must not consume the grace period of a later outage.
    from app.persistence.database import Database

    connect(store, "a")
    provider = InferenceCapability(adapter_version="mock")
    store.workers.worker_ready("a", "epoch", provider)
    flows = [service.create_flow("owner/repo", None, 42, task_content=body) for body in ("deploy", "study")]
    await PlacementService(store.database, RecordingGitHub(), ServerSettings(database_url="test")).scan()
    calls = [store.jobs.list_jobs(f.id)[1].id for f in flows]
    reads = 0
    query_all = Database.all

    def counted(db, query, *args, **kwargs):
        nonlocal reads
        if isinstance(query, str) and "FROM workers" in query and "inference IS NOT NULL" in query:
            reads += 1
        return query_all(db, query, *args, **kwargs)

    monkeypatch.setattr(Database, "all", counted)
    store.workers.worker_ready("a", "epoch", None)
    store.assignments.sweep_expired_assignments()
    assert reads == 1
    assert all(store.jobs.get_job(key).recovery_deadline for key in calls)
    store.workers.worker_ready("a", "epoch", provider)
    store.assignments.sweep_expired_assignments()
    assert reads == 2
    assert all(store.jobs.get_job(key).recovery_deadline is None for key in calls)


def test_freezing_issue_excludes_concurrent_first_binding(store, service):
    # The provider went offline while fetching an Issue. A poll can see the
    # unfrozen INITIAL until commit, but must not allocate it during the write.
    flow = service.create_flow("owner/repo", 8, 42)
    initial, = store.jobs.list_jobs(flow.id)
    connect(store, "a")
    provision(store, "a")
    with store.transaction() as writer:
        assert writer.assignments.freeze_assessment(initial, "requires CUDA")
        with store.transaction() as poll:
            poll.database.lock_workers()
            assert not poll.assignments.first_bindings(poll.database.now())
    assert JobSchedulingService(store.database).assign_job("a", "early", "epoch") is None
    assert store.assignments.pending_assessments()
