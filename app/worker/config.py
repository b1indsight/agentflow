"""Worker configuration and its process-wide settings instance."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Literal
from uuid import uuid4

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.domain.models import CodingBackend, normalize_coding_backend

DEFAULT_WORKSPACE_BUDGET_BYTES = 20 * 1024**3


class WorkerSettings(BaseSettings):
    """Set execute=False to serve inference without opening repository workspaces."""

    log_format: Literal["text", "json"] = "text"

    model_config = SettingsConfigDict(
        env_prefix="AGENTFLOW_",
        env_file=None,
        env_file_encoding="utf-8",
        extra="ignore",
    )

    worker_id: str | None = None
    execute: bool = Field(default=True, frozen=True)
    worker_token: SecretStr | None = None
    serve_ws_url: str | None  # Explicit None selects a caller-supplied transport.
    worker_status_path: Path | None = None
    worker_root: Path = Field(default_factory=lambda: Path("~/.agentflow/workers") / str(uuid4()))
    worker_repo_workspace_limit: int = Field(default=2, ge=1)
    worker_workspace_budget_bytes: int = Field(default=DEFAULT_WORKSPACE_BUDGET_BYTES, ge=0)
    worker_execution_limit: int = Field(default=10, ge=1)
    allowed_coding_agents: tuple[CodingBackend, ...] = Field(default=("codex",), min_length=1)
    codex_run_timeout_seconds: float = Field(default=1200.0, gt=0, allow_inf_nan=False)
    agy_run_timeout_seconds: float = Field(default=1200.0, gt=0, allow_inf_nan=False)
    amp_run_timeout_seconds: float = Field(default=1200.0, gt=0, allow_inf_nan=False)
    trusted_host_execution: bool = True
    allow_insecure_worker_ws: bool = False
    reconnect_min_backoff: float = Field(default=1.0, gt=0)
    reconnect_max_backoff: float = Field(default=30.0, gt=0)
    reconnect_jitter: float = Field(default=0.2, ge=0, le=1)

    @classmethod
    def settings_customise_sources(cls, settings_cls, init_settings, env_settings,
                                   dotenv_settings, file_secret_settings):
        # An embedded peer uses its caller's configuration, not the host's worker environment.
        if init_settings().get("serve_ws_url", "") is None:
            return (init_settings,)
        return init_settings, env_settings, dotenv_settings, file_secret_settings

    @property
    def coding_agent(self) -> CodingBackend:
        return self.allowed_coding_agents[0]

    @field_validator("allowed_coding_agents", mode="before")
    @classmethod
    def _normalize_legacy_agents(cls, value: object) -> object:
        if isinstance(value, (list, tuple)) and all(isinstance(item, str) for item in value):
            if len(set(value)) != len(value):
                raise ValueError("duplicate allowed coding agent")
            return tuple(dict.fromkeys(normalize_coding_backend(item) for item in value))
        return value

    @field_validator("allowed_coding_agents")
    @classmethod
    def _ordered_agents(cls, value: tuple[CodingBackend, ...]) -> tuple[CodingBackend, ...]:
        if len(set(value)) != len(value):
            raise ValueError("duplicate allowed coding agent")
        return tuple(sorted(value))

    @field_validator("worker_id")
    @classmethod
    def _require_worker_id(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("AGENTFLOW_WORKER_ID must not be blank")
        return value

    @field_validator("worker_root", mode="after")
    @classmethod
    def _expand_worker_root(cls, value: Path) -> Path:
        return value.expanduser()

    @model_validator(mode="after")
    def _require_secure_websocket(self) -> WorkerSettings:
        if self.reconnect_max_backoff < self.reconnect_min_backoff:
            raise ValueError("worker reconnect backoff range or jitter is invalid")
        if self.serve_ws_url is None:
            return self
        if self.worker_token is None or not self.worker_token.get_secret_value().strip():
            raise ValueError("AGENTFLOW_WORKER_TOKEN is required")
        if self.serve_ws_url.startswith("wss://"):
            return self
        if self.allow_insecure_worker_ws and self.serve_ws_url.startswith("ws://"):
            return self
        raise ValueError(
            "AGENTFLOW_SERVE_WS_URL must use wss://; set "
            "AGENTFLOW_ALLOW_INSECURE_WORKER_WS=true only for development"
        )

if TYPE_CHECKING:
    settings: WorkerSettings


def __getattr__(name: str) -> WorkerSettings:
    """Create the process-wide settings on first access, keeping type imports inert."""
    if name != "settings":
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = WorkerSettings()  # type: ignore[call-arg]
    globals()["settings"] = value
    return value
