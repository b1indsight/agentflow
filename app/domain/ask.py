"""Shared single-turn Ask inputs and outputs, independent of scheduling and business rules."""

import hashlib
import json
from typing import Annotated, Literal, Self
from uuid import uuid4

from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from app.domain.json import strict_json

MAX_INPUT_BYTES = 128_000
MAX_OUTPUT_BYTES = 64_000
RequestId = Annotated[str, Field(strict=True, pattern=r"^[0-9a-f]{32}$")]
AdapterVersion = Annotated[str, Field(strict=True, pattern=r"^[a-zA-Z0-9._/-]{1,64}$")]


class AskModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class AskMessage(AskModel):
    role: Literal["system", "user", "assistant"]
    content: str = Field(strict=True, max_length=MAX_INPUT_BYTES)


class AskInput(AskModel):
    """One model turn. Scheduling, permissions and workspace binding belong to the caller."""

    version: Literal[1] = 1
    request_id: RequestId = Field(default_factory=lambda: uuid4().hex)
    messages: list[AskMessage] = Field(min_length=1, max_length=64)
    output_schema: dict[str, JsonValue] | None = None
    max_output_bytes: int = Field(default=MAX_OUTPUT_BYTES, strict=True, gt=0, le=MAX_OUTPUT_BYTES)
    timeout_seconds: float | None = Field(default=60.0, gt=0, allow_inf_nan=False)

    @model_validator(mode="after")
    def _bounds(self) -> Self:
        # Bound the text envelope independently of attachments added by specialized callers.
        if len(self.model_dump_json(include=set(AskInput.model_fields)).encode()) > MAX_INPUT_BYTES:
            raise ValueError("ask input exceeds byte limit")
        pending: list[tuple[JsonValue, int]] = [(self.output_schema, 0)]
        while pending:
            value, depth = pending.pop()
            if depth > 32:
                raise ValueError("ask schema exceeds nesting limit")
            if isinstance(value, dict):
                ref = value.get("$ref")
                if isinstance(ref, str) and not ref.startswith("#"):
                    raise ValueError("external schema references are not supported")
                pending.extend((child, depth + 1) for child in value.values())
            elif isinstance(value, list):
                pending.extend((child, depth + 1) for child in value)
        return self

    @property
    def digest(self) -> str:
        canonical = json.dumps(self.model_dump(mode="json"), sort_keys=True,
                               ensure_ascii=False, separators=(",", ":"))
        return hashlib.sha256(canonical.encode()).hexdigest()


class AskOutput(AskModel):
    request_id: RequestId
    request_digest: str = Field(strict=True, pattern=r"^[0-9a-f]{64}$")
    text: str = Field(strict=True, max_length=MAX_OUTPUT_BYTES)
    adapter_version: AdapterVersion
    model: str | None = Field(default=None, strict=True, max_length=256)

    @model_validator(mode="after")
    def _bytes(self) -> Self:
        if len(self.text.encode()) > MAX_OUTPUT_BYTES:
            raise ValueError("ask output exceeds byte limit")
        return self

    def parse_for(self, task: AskInput) -> object:
        """Check identity and bounds before decoding. Business validation stays with the caller."""
        if self.request_id != task.request_id or self.request_digest != task.digest:
            raise AskResponseError("invalid_response")
        if len(self.text.encode()) > task.max_output_bytes:
            raise AskResponseError("output_limit")
        if not self.text.strip():
            raise AskResponseError("invalid_response")
        if task.output_schema is None:
            return self.text
        try:
            return strict_json(self.text)
        except ValueError:
            raise AskResponseError("invalid_response") from None


class AskResponseError(ValueError):
    def __init__(self, code: Literal["invalid_response", "output_limit"]) -> None:
        super().__init__(code)
        self.code = code
