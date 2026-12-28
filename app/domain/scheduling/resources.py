"""Validated machine observations and resource fit for initial Flow placement."""

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

MAX_OBSERVED_EXECUTIONS = 1024
GiB = 1 << 30
Amount = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]
Cores = Annotated[float, Field(strict=True, ge=0, le=65536)]
OS = Literal["linux", "macos", "windows", "other"]
Arch = Literal["x86_64", "arm64", "other"]
Backend = Literal["cuda", "rocm", "metal"]
Tier = Literal["small", "medium", "large"]


class ResourceModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class GPU(ResourceModel):
    backend: Backend
    vram_bytes: Amount | None = None
    free_vram_bytes: Amount | None = None

    @model_validator(mode="after")
    def bounds(self) -> Self:
        if self.vram_bytes is not None and (self.free_vram_bytes or 0) > self.vram_bytes:
            raise ValueError("GPU memory exceeds capacity")
        return self


class ResourceSnapshot(ResourceModel):
    os: OS
    arch: Arch
    cpu_cores: Cores | None = None
    available_cores: Cores | None = None
    ram_bytes: Amount | None = None
    available_ram_bytes: Amount | None = None
    disk_bytes: Amount | None = None
    free_disk_bytes: Amount | None = None
    observed_executions: list[Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]] = Field(
        default_factory=list, max_length=MAX_OBSERVED_EXECUTIONS
    )
    gpus: list[GPU] | None = Field(default=None, max_length=64)

    @model_validator(mode="after")
    def bounds(self) -> Self:
        for free, total in (
            (self.available_cores, self.cpu_cores),
            (self.available_ram_bytes, self.ram_bytes),
            (self.free_disk_bytes, self.disk_bytes),
        ):
            if total is not None and free is not None and free > total:
                raise ValueError("available resources exceed capacity")
        return self


class HardConstraints(ResourceModel):
    # Require explicit "any" in model output while accepting omitted fields on input.
    model_config = ConfigDict(json_schema_serialization_defaults_required=True)

    os: Literal["any", "linux", "macos", "windows"] = "any"
    arch: Literal["any", "x86_64", "arm64"] = "any"
    gpu_backend: Literal["any", "required", "cuda", "rocm", "metal"] = "any"


Budget = tuple[int, int, int, int]


class SchedulingDemand(ResourceModel):
    hard_constraints: HardConstraints
    tier: Tier
    evidence: list[str] = Field(max_length=16)

    def targets(self) -> Budget:
        scale = {"small": 1, "medium": 2, "large": 4}[self.tier]
        vram = 0 if self.hard_constraints.gpu_backend == "any" else scale * 4 * GiB
        return scale * 2, scale * 4 * GiB, scale * 10 * GiB, vram


DEFAULT_DEMAND = SchedulingDemand(hard_constraints=HardConstraints(), tier="medium", evidence=[])


def reservation_total(
    observed: set[str], active: list[tuple[str | None, SchedulingDemand]]
) -> Budget | None:
    """Only executions absent from this sample need a provisional budget."""
    pending = [d.targets() for identity, d in active if identity not in observed]
    if not pending:
        return None
    cpu, ram, disk, vram = zip(*pending, strict=True)
    return sum(cpu), sum(ram), sum(disk), sum(vram)


def resource_fit(
    demand: SchedulingDemand,
    snapshot: ResourceSnapshot | None,
    received: datetime | None,
    now: datetime,
    reserved: Budget | None = None,
) -> tuple[float, str | None]:
    """Filter explicit constraints before scoring headroom since the last sample."""
    h = demand.hard_constraints
    if snapshot is None:
        return (0, "resources_unknown" if h != HardConstraints() else None)
    if h.os not in ("any", snapshot.os) or h.arch not in ("any", snapshot.arch):
        return 0, "platform_mismatch"
    fresh = received is not None and now - received <= timedelta(seconds=45)
    devices = [g for g in snapshot.gpus or [] if h.gpu_backend in ("required", g.backend)]
    targets = demand.targets()
    if fresh and targets[3] and snapshot.gpus is not None and not devices:
        return 0, "gpu_unavailable"
    if targets[3] and (not fresh or snapshot.gpus is None):
        return 0, "resources_unknown"
    free = (
        snapshot.available_cores,
        snapshot.available_ram_bytes,
        snapshot.free_disk_bytes,
        max((g.free_vram_bytes for g in devices if g.free_vram_bytes is not None), default=None),
    )
    scores = []
    for i, target in enumerate(targets):
        if not target:
            continue
        value = free[i] if fresh else None
        remaining = max(0, (value or 0) - (reserved[i] if reserved else 0))
        if value == 0 or (snapshot.observed_executions and not fresh):
            return 0, "resources_pending"
        if reserved and remaining < target:
            return 0, "resources_pending"
        scores.append(min(1.0, remaining / target))
    return round(100 * sum(scores) / len(scores), 3), None
