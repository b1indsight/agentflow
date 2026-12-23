"""Validated machine observations and resource fit for initial Flow placement."""

from datetime import datetime, timedelta
from typing import Annotated, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

GiB = 1 << 30
Amount = Annotated[int, Field(strict=True, ge=0, le=2**63 - 1)]
Minimum = Annotated[int, Field(strict=True, gt=0, le=2**63 - 1)]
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
    os: Literal["linux", "macos", "windows"] | None = None
    arch: Literal["x86_64", "arm64"] | None = None
    gpu_backend: Backend | None = None
    min_cores: Minimum | None = None
    min_ram_bytes: Minimum | None = None
    min_disk_bytes: Minimum | None = None
    min_vram_bytes: Minimum | None = None


class SchedulingDemand(ResourceModel):
    hard_constraints: HardConstraints
    tier: Tier
    evidence: list[str] = Field(max_length=16)

    def targets(self) -> tuple[int, int, int, int]:
        h = self.hard_constraints
        scale = {"small": 1, "medium": 2, "large": 4}[self.tier]
        return (
            max(scale * 2, h.min_cores or 0),
            max(scale * 4 * GiB, h.min_ram_bytes or 0),
            max(scale * 10 * GiB, h.min_disk_bytes or 0),
            max(scale * 4 * GiB, h.min_vram_bytes or 0) if h.gpu_backend or h.min_vram_bytes else 0,
        )


DEFAULT_DEMAND = SchedulingDemand(hard_constraints=HardConstraints(), tier="medium", evidence=[])


def resource_fit(
    demand: SchedulingDemand,
    snapshot: ResourceSnapshot | None,
    received: datetime | None,
    now: datetime,
    reservations: list[SchedulingDemand],
) -> tuple[float, str | None]:
    """Filter explicit constraints before scoring headroom since the last sample."""
    h = demand.hard_constraints
    if snapshot is None:
        return (0, "resources_unknown" if h != HardConstraints() else None)
    if (h.os and h.os != snapshot.os) or (h.arch and h.arch != snapshot.arch):
        return 0, "platform_mismatch"
    fresh = received is not None and now - received <= timedelta(seconds=45)
    devices = [g for g in snapshot.gpus or [] if not h.gpu_backend or h.gpu_backend == g.backend]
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
    minima = (h.min_cores, h.min_ram_bytes, h.min_disk_bytes, h.min_vram_bytes)
    scores = []
    for i, target in enumerate(targets):
        if not target:
            continue
        value = free[i] if fresh else None
        minimum = minima[i]
        if minimum and value is None:
            return 0, "resources_unknown"
        remaining = max(0, (value or 0) - sum(r.targets()[i] for r in reservations))
        if minimum and remaining < minimum:
            return 0, (
                "cpu_insufficient",
                "ram_insufficient",
                "disk_insufficient",
                "vram_insufficient",
            )[i]
        scores.append(min(1.0, remaining / target))
    return round(100 * sum(scores) / len(scores), 3), None
