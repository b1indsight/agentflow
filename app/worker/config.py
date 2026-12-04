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

    worker_id: str | None = None
    execute: bool = Field(default=True, frozen=True)
    worker_token: SecretStr | None = None
    serve_ws_url: str | None  # Explicit None selects a caller-supplied transport.
    worker_status_path: Path | None = None
    worker_root: Path = Path("~/.agentflow/workers/worker-1")
    worker_repo_workspace_limit: int = Field(default=2, ge=1)
    allowed_coding_agents: tuple[CodingBackend, ...] = Field(default=("codex",), min_length=1)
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

    @property
    def coding_agent(self) -> CodingBackend:
        return self.allowed_coding_agents[0]

    @field_validator("allowed_coding_agents")
    @classmethod
    def _ordered_agents(cls, value: tuple[CodingBackend, ...]) -> tuple[CodingBackend, ...]:
        if len(set(value)) != len(value):
            raise ValueError("duplicate allowed coding agent")
        return tuple(sorted(value))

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
    def _require_worker_id(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("AGENTFLOW_WORKER_ID must not be blank")
        return value

    @field_validator("worker_root", mode="after")
    @classmethod
    def _expand_worker_root(cls, value: Path, info: ValidationInfo) -> Path:
        if value == Path("~/.agentflow/workers/{worker_id}"):
            # Older deployments could explicitly configure the former default template.
            worker_id = info.data.get("worker_id")
            if worker_id is None:
                raise ValueError("set AGENTFLOW_WORKER_ROOT to the existing worker directory")
            value = Path(f"~/.agentflow/workers/{worker_id}")
        return value.expanduser()

    @model_validator(mode="after")
    def _check_legacy_default_root(self) -> WorkerSettings:
        # An existing installation may have used the former ID-derived default.
        # Require an explicit choice before a restart can initialize a different directory.
        if self.execute and self.worker_id and "worker_root" not in self.model_fields_set:
            legacy = Path(f"~/.agentflow/workers/{self.worker_id}").expanduser()
            if legacy != self.worker_root and (legacy / ".worker.lock").is_file():
                raise ValueError(f"set AGENTFLOW_WORKER_ROOT={legacy} to reuse the existing worker root")
        return self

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
