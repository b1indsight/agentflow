"""Controller-attributed task input shared by the console, ledger and Worker."""

from typing import Annotated, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator


def _identity(value: str) -> str:
    kind, _, key = value.partition(":")
    if kind == "user" and key and key.isprintable() and not any(c.isspace() for c in key):
        return value
    if (kind == "flow" and len(key) <= 19 and key.isascii() and key.isdecimal()
            and key[0] != "0" and int(key) < 2**63):
        return value
    raise ValueError("expected user:<subject> or flow:<positive ID>")


IdentityRef = Annotated[
    str,
    Field(strict=True, description="user:<Access subject> or flow:<positive ID>. A reference grants no permissions."),
    AfterValidator(_identity),
]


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
