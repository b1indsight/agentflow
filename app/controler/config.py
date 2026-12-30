"""Control configuration and its process-wide settings instance."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, NoDecode, SettingsConfigDict

from app.github import ProjectConfig

RepositoryName = Annotated[str, Field(pattern=r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")]


class FileShareRule(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    installation_id: int = Field(strict=True, gt=0)
    source: RepositoryName
    target: RepositoryName


FlowId = Annotated[int, Field(strict=True, gt=0, lt=2**63)]


class FlowReadRule(BaseModel):
    """Grant a single caller extra search and history targets within its installation."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    caller_flow_id: FlowId
    target_flow_ids: tuple[FlowId, ...] = Field(min_length=1)


class ServerSettings(BaseSettings):
    """Secrets and tuning used only by the control-plane process."""

    log_format: Literal["text", "json"] = "text"

    model_config = SettingsConfigDict(
        env_prefix="AGENTFLOW_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    metrics_token: SecretStr | None = None
    access_issuer: str | None = None
    access_audience: str | None = None
    access_owner_email: str | None = None
    metrics_interval_seconds: float = Field(default=15, ge=5, le=300, allow_inf_nan=False)

    webhook_max_body_bytes: int = Field(default=25 * 1024 * 1024, ge=1, le=100 * 1024 * 1024)
    github_app_id: int = 0
    history_root: Path = Path("~/.local/share/agentflow/history")
    github_private_key_path: Path = Path("./agentflow-app.private-key.pem")
    github_webhook_secret: str = ""
    github_request_timeout_seconds: float = Field(default=30.0, gt=0, allow_inf_nan=False)

    flow_read_rules: tuple[FlowReadRule, ...] = ()
    file_share_rules: tuple[FileShareRule, ...] = ()
    trigger_label: str = "flow"
    allowlist: Annotated[list[str], NoDecode] = Field(default_factory=list)
    reviewers: Annotated[list[str], NoDecode] = Field(default_factory=list)
    reviewer_logins: dict[Annotated[str, Field(pattern=r"^user:\S+$")],
                          Annotated[str, Field(pattern="^[A-Za-z0-9][A-Za-z0-9-]*$")]] = Field(default_factory=dict)
    in_review_label: str = "flow:in-review"
    done_label: str = "flow:done"
    projects: dict[str, ProjectConfig] = Field(default_factory=dict)

    @field_validator("access_issuer", "access_audience", "access_owner_email", mode="before")
    @classmethod
    def _access_blank_is_disabled(cls, value: object) -> object:
        return value.strip() or None if isinstance(value, str) else value

    @model_validator(mode="after")
    def _validate_access(self) -> ServerSettings:
        values = (self.access_issuer, self.access_audience, self.access_owner_email)
        if any(values) and not all(values):
            raise ValueError("Access issuer, audience and owner email must be configured together")
        if self.access_issuer and not re.fullmatch(
            r"https://[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.cloudflareaccess\.com", self.access_issuer,
        ):
            raise ValueError("Access issuer must be an HTTPS Cloudflare team domain without a path")
        if self.access_audience and not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", self.access_audience):
            raise ValueError("Invalid Access application audience")
        if self.access_owner_email and not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", self.access_owner_email):
            raise ValueError("Access owner email must be a single email address")
        return self

    @field_validator("projects")
    @classmethod
    def _project_repositories(cls, value: dict[str, ProjectConfig]) -> dict[str, ProjectConfig]:
        normalized = {repo.casefold(): config for repo, config in value.items()}
        if len(normalized) != len(value) or any(
            not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repo) for repo in value
        ):
            raise ValueError("Projects keys must be unique owner/repository names")
        return normalized

    database_url: str

    judge_model: str = ""
    judge_api_key: SecretStr | None = None
    judge_api_base: str | None = None
    judge_timeout_seconds: float = Field(default=60.0, gt=0, allow_inf_nan=False)

    settle_seconds: float = 75.0
    submit_grace_seconds: float = 15.0
    confidence_threshold: float = Field(default=0.6, ge=0, le=1, allow_inf_nan=False)
    max_revision_cycles: int = 500
    prepare_max_failures: int = Field(default=5, ge=1, le=100)
    prepare_retry_window_seconds: float = Field(default=900, gt=0, allow_inf_nan=False)

    host: str = "0.0.0.0"
    port: int = 8000
    worker_heartbeat_interval: float = Field(default=15.0, gt=0)
    worker_heartbeat_timeout: float = Field(default=45.0, gt=0)
    worker_lease_duration: float = Field(default=60.0, gt=0)
    worker_recovery_grace: float = Field(default=300.0, gt=0)
    worker_sweep_interval: float = Field(default=5.0, gt=0)
    worker_poll_interval: float = Field(default=2.0, gt=0)
    result_recovery_concurrency: int = Field(default=4, ge=1, le=64)
    result_recovery_batch_size: int = Field(default=64, ge=1, le=1000)
    reconcile_interval_seconds: float = Field(default=300.0, gt=0, allow_inf_nan=False)
    reconcile_batch_size: int = Field(default=64, ge=1, le=1000)
    reconcile_concurrency: int = Field(default=4, ge=1, le=64)

    @field_validator("trigger_label", "in_review_label", "done_label")
    @classmethod
    def _require_label(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("status and trigger labels must not be empty")
        return value.strip()

    @model_validator(mode="after")
    def _validate_status_labels(self) -> ServerSettings:
        labels = {label.casefold() for label in
                  (self.trigger_label, self.in_review_label, self.done_label)}
        if len(labels) != 3:
            raise ValueError("trigger, in_review and done labels must be distinct")
        return self

    @model_validator(mode="after")
    def _validate_recovery_timing(self) -> ServerSettings:
        if self.worker_lease_duration <= max(
            self.worker_heartbeat_interval * 3,
            self.worker_heartbeat_timeout,
        ):
            raise ValueError(
                "worker lease duration must exceed the heartbeat timeout and three intervals"
            )
        if self.worker_recovery_grace <= self.worker_lease_duration:
            raise ValueError("worker recovery grace must exceed the lease duration")
        return self

    @field_validator("allowlist", "reviewers", mode="before")
    @classmethod
    def _parse_name_list(cls, value: object) -> object:
        if isinstance(value, str):
            stripped = value.strip()
            if stripped.startswith("["):
                return json.loads(stripped)
            return [item.strip() for item in value.split(",") if item.strip()]
        return value

    @field_validator("database_url")
    @classmethod
    def _require_database_url(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("AGENTFLOW_DATABASE_URL is required")
        return value

    @field_validator("github_private_key_path", "history_root", mode="after")
    @classmethod
    def _expand_path(cls, value: Path) -> Path:
        return value.expanduser()


class WorkerImportSettings(BaseSettings):
    """Read the legacy credential map only for the explicit import command."""

    model_config = ServerSettings.model_config
    worker_tokens: dict[str, SecretStr]

    @field_validator("worker_tokens")
    @classmethod
    def _validate_worker_tokens(
        cls, value: dict[str, SecretStr]
    ) -> dict[str, SecretStr]:
        if not value:
            raise ValueError("AGENTFLOW_WORKER_TOKENS must configure at least one worker")
        tokens: list[str] = []
        for worker_id, token in value.items():
            if not worker_id.strip() or not worker_id.isascii() or not worker_id.isprintable():
                raise ValueError("expected printable ASCII worker IDs in AGENTFLOW_WORKER_TOKENS")
            secret = token.get_secret_value()
            if not secret.strip():
                raise ValueError("worker tokens in AGENTFLOW_WORKER_TOKENS cannot be empty")
            tokens.append(secret)
        if len(tokens) != len(set(tokens)):
            raise ValueError("worker tokens in AGENTFLOW_WORKER_TOKENS must be unique")
        return value
