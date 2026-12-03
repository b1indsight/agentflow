"""Worker configuration and its process-wide settings instance."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Literal

from pydantic import Field, SecretStr, ValidationInfo, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.domain.models import CodingBackend


class WorkerSettings(BaseSettings):
    """Set execute=False to serve inference without opening repository workspaces."""

    log_format: Literal["text", "json"] = "text"

    model_config = SettingsConfigDict(
        env_prefix="AGENTFLOW_",
        env_file=None,
        env_file_encoding="utf-8",
        extra="ignore",
    )

    worker_id: str
    execute: bool = Field(default=True, frozen=True)
    worker_token: SecretStr | None = None
    serve_ws_url: str | None  # Explicit None selects a caller-supplied transport.
    worker_status_path: Path | None = None
    worker_root: Path = Path("~/.agentflow/workers/{worker_id}")
    worker_repo_workspace_limit: int = Field(default=2, ge=1)
    coding_agent: CodingBackend = "codex"
    # AGENTFLOW_ALLOWED_CODING_AGENTS is a JSON array, not a list of installed CLIs.
    allowed_coding_agents: tuple[CodingBackend, ...] = Field(
        default_factory=lambda data: (data["coding_agent"],),
    )
    codex_run_timeout_seconds: float = Field(default=1200.0, gt=0, allow_inf_nan=False)
    agy_run_timeout_seconds: float = Field(default=1200.0, gt=0, allow_inf_nan=False)
    amp_run_timeout_seconds: float = Field(default=1200.0, gt=0, allow_inf_nan=False)
    trusted_host_execution: bool = False
    execution_isolation: Literal["dedicated-account", "container", "vm"] | None = None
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

    @field_validator("allowed_coding_agents")
    @classmethod
    def _include_default(cls, value: tuple[CodingBackend, ...], info: ValidationInfo) -> tuple[CodingBackend, ...]:
        if info.data.get("coding_agent") not in value:
            raise ValueError("allowed coding agents must include the startup coding agent")
        if len(set(value)) != len(value):
            raise ValueError("duplicate allowed coding agent")
        return value

    @model_validator(mode="after")
    def _require_full_access_isolation(self) -> WorkerSettings:
        if self.trusted_host_execution and self.execution_isolation is None:
            raise ValueError(
                "trusted-host execution requires external execution isolation "
                "(dedicated-account, container, or vm)"
            )
        return self

    @field_validator("worker_id")
    @classmethod
    def _require_worker_id(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("AGENTFLOW_WORKER_ID is required")
        return value

    @field_validator("worker_root", mode="after")
    @classmethod
    def _expand_worker_root(cls, value: Path, info: ValidationInfo) -> Path:
        if value == Path("~/.agentflow/workers/{worker_id}"):
            worker_id = info.data.get("worker_id")
            if worker_id is None:
                return value
            value = Path(f"~/.agentflow/workers/{worker_id}")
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
