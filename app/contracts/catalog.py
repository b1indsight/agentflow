"""Model metadata exposed by coding workers and the owner-only settings page."""

from typing import Annotated, Literal, get_args

from pydantic import BaseModel, Field

AgyEffort = Literal["low", "medium", "high", "xhigh", "max"]


# The same order is used to validate saved defaults and display discovered efforts.
EFFORTS_BY_AGENT: dict[str, tuple[str, ...]] = {
    "codex": ("none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra"),
    "amp": ("none", "minimal", "low", "medium", "high", "xhigh", "max"),
    "agy": get_args(AgyEffort),
}


class CatalogModel(BaseModel, extra="forbid"):
    id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]*$", max_length=256)
    displayName: str = Field(min_length=1, max_length=256)
    efforts: list[Annotated[str, Field(pattern=r"^[a-z][a-z0-9_-]{0,31}$")]] = Field(max_length=32)


class CatalogGroup(BaseModel):
    status: Literal["ok", "partial", "unavailable"]
    models: list[CatalogModel]
