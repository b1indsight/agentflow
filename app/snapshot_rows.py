"""Version 1 controller snapshot whitelist, also enforced on offline inputs."""

from typing import Annotated, ClassVar

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    NonNegativeInt,
    PositiveInt,
    Strict,
)

Timestamp = Annotated[AwareDatetime, Strict(False)]
Workspace = Annotated[str, Field(pattern=r"^([0-9a-f]{32}|legacy-[0-9a-f]{64})$")]


class Row(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    key: ClassVar[tuple[str, ...]] = ("id",)


class Flow(Row):
    id: int
    repo: str
    issue_number: int | None
    history_only: bool
    state: str
    current_attempt_id: int | None
    archive_reason: str | None
    priority: str | None
    scheduling_misses: int
    depends_on: list[int]
    child_flow_ids: list[int]
    activity_version: NonNegativeInt | None
    fact_version: PositiveInt | None


class Attempt(Row):
    id: int
    flow_id: int
    awaiting_input: bool
    revision_cycles: int
    delivery_state: str | None
    delivery_pr_number: int | None
    delivery_version: int | None
    delivery_head_sha: str | None
    merged: bool


class Edge(Row):
    key = ("source_attempt", "target_attempt")
    source_attempt: int
    target_attempt: int
    source_job: int | None
    source_flow_id: int
    target_flow_id: int


class Wait(Row):
    key = ("flow_id",)
    flow_id: int
    job_id: int
    dispatch_attempt: int
    since: Timestamp
    recheck_until: Timestamp | None


class Job(Row):
    id: int
    flow_id: int | None
    attempt_id: int | None
    source_job_id: int | None
    kind: str
    state: str
    attempt: int
    assigned_worker_id: str | None
    target_worker_id: str | None
    workspace: Workspace | None
    generation: int | None
    started: bool
    authorized: bool
    lease_expired: bool | None
    recovery_expired: bool | None
    result_received: bool
    result_applied: bool
    prepare_failures: int
    verify_failures: int
    failure_consumed: bool


class Worker(Row):
    key = ("worker_id", "workspace")
    worker_id: str
    workspace: Workspace
    repository: str | None
    generation: int
    reported_generation: int | None
    current_job_id: int | None
    flow_id: int | None
    status: str | None
    draining: bool | None
    execute: bool | None
    repo_workspace_limit: int | None
    execution_limit: int | None
    last_seen_at: Timestamp | None


class Binding(Row):
    key = ("flow_id",)
    flow_id: int
    worker_id: str
    workspace: Workspace
    generation: int
    released: bool
    recovery_expired: bool | None


class Stop(Row):
    key = ("request_id",)
    request_id: str
    flow_id: int
    job_id: int
    worker_id: str
    workspace: Workspace
    generation: int
    state: str


class Quota(Row):
    id: int
    max_unarchived_flows: int


class Webhook(Row):
    key = ("delivery_id",)
    delivery_id: str
    event_type: str
    flow_id: int | None
    inbox_position: int
    state: str
    attempts: int
    next_at: Timestamp
    claim_expired: bool | None


class Application(Row):
    key = ("job_id",)
    job_id: int
    flow_id: int | None
    attempt_id: int | None
    applied: bool


class Effect(Row):
    key = ("job_id", "effect_key")
    job_id: int
    effect_key: str
    flow_id: int | None
    position: int
    state: str
    attempts: int
    dispatched: bool
    acknowledged: bool
    claim_expired: bool | None
    next_attempt_at: Timestamp


class ReviewVersion(Row):
    key = ("item_id", "version")
    item_id: int
    version: int
    kind: str
    github_id: int
    flow_id: int
    attempt_id: int
    relayed: bool
    consumed: bool
    addressed_job_id: int | None


class ReviewBuffer(Row):
    key = ("flow_id",)
    flow_id: int
    due_at: Timestamp | None


class ReviewBatch(Row):
    id: int
    flow_id: int
    attempt_id: int
    job_id: int | None
    ask_job_id: int | None
    state: str


class Notification(Row):
    key = ("request_id",)
    request_id: str
    event_type: str
    event_id: str
    target_attempt: int | None
    target_flow_id: int | None
    source_flow_id: int | None
    state: str
    tries: int
    due_at: Timestamp
    claim_expired: bool | None


class Schedule(Row):
    key = ("name",)
    name: str
    next_run_at: Timestamp


class Sync(Row):
    key = ("flow_id", "source")
    flow_id: int
    source: str
    pending: bool
    next_at: Timestamp
    failures: int
    last_success_at: Timestamp | None


class GitHubSync(Sync):
    scan_incomplete: bool
    hint_version: int


class ConsoleSync(Sync):
    status: str
    dirty: bool
    claim_expired: bool | None


class Backoff(Row):
    key = ("installation_id",)
    installation_id: int
    until_at: Timestamp


class Destination(Row):
    key = ("repo", "project_id")
    repo: str
    project_id: str


class Projection(Row):
    id: int
    repo: str
    project_id: str
    issue_number: int
    flow_id: int
    item_id: str | None
    desired_status: str
    desired_version: int
    synced_version: int
    next_at: Timestamp
    failures: int
    blocked: bool
    scan_incomplete: bool
    add_started: bool


ENTITIES: dict[str, type[Row]] = {
    "flows": Flow,
    "attempts": Attempt,
    "scheduling_edges": Edge,
    "scheduling_waits": Wait,
    "jobs": Job,
    "workers": Worker,
    "flow_executions": Binding,
    "execution_stops": Stop,
    "runtime_settings": Quota,
    "events": Webhook,
    "result_applications": Application,
    "result_effects": Effect,
    "review_versions": ReviewVersion,
    "review_buffers": ReviewBuffer,
    "review_batches": ReviewBatch,
    "notify": Notification,
    "task_schedules": Schedule,
    "github_sync_state": GitHubSync,
    "console_sync": ConsoleSync,
    "console_installation_backoff": Backoff,
    "project_destinations": Destination,
    "project_projections": Projection,
}
