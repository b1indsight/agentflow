"""Controller-attributed task input shared by the console, ledger and Worker."""

from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.domain.identity import IdentityRef


class TurnContext(BaseModel):
    """Snapshot at intake. Absence on a legacy task means its sender is unknown."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    source: IdentityRef
    source_attempt_id: int | None = Field(default=None, strict=True, gt=0, exclude_if=lambda v: v is None)
    request_id: str = Field(min_length=1)
    notify: list[IdentityRef] = Field(default_factory=list)

    @model_validator(mode="after")
    def _attempt(self) -> Self:
        if self.source.startswith("flow:") != (self.source_attempt_id is not None):
            raise ValueError("only Flow sources must carry an Attempt")
        return self
