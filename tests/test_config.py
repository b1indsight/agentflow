from pathlib import Path
from uuid import UUID

import pytest
from pydantic import SecretStr, ValidationError

from app.controler.config import ServerSettings, WorkerImportSettings
from app.worker.agents.codex import CodexAgent
from app.worker.config import WorkerSettings
from app.worker.runtime import validate_worker_environment
from app.worker.workspace.credentials import agent_environment, credential_values


@pytest.mark.parametrize("changes", [
    {"access_owner_email": None},
    {"access_issuer": "http://test.cloudflareaccess.com"},
    {"access_issuer": "https://attacker.example"},
    {"access_issuer": "https://test.cloudflareaccess.com/path"},
    {"access_issuer": "https://user@test.cloudflareaccess.com"},
    {"access_audience": "app,other"},
    {"access_owner_email": "owner"},
    {"access_owner_email": "a@example.com,b@example.com"},
])
def test_access_requires_complete_single_owner_configuration(changes: dict[str, str | None],
                                                           monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    values: dict[str, str | None] = {"access_issuer": "https://test.cloudflareaccess.com", "access_audience": "app",
              "access_owner_email": "owner@example.com"}
    values.update(changes)
    with pytest.raises(ValidationError, match="Access"):
        ServerSettings(database_url="postgresql://localhost/test",
                       access_issuer=values["access_issuer"], access_audience=values["access_audience"],
                       access_owner_email=values["access_owner_email"])


def test_blank_access_configuration_disables_user_api(monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    settings = ServerSettings(database_url="postgresql://localhost/test",
                              access_issuer="",
                              access_audience=" ", access_owner_email="")
    assert settings.access_issuer is settings.access_audience is settings.access_owner_email is None
    assert "control_api_token" not in ServerSettings.model_fields


@pytest.mark.parametrize("labels", [
    {"in_review_label": "  "}, {"done_label": "FLOW"},
], ids=["blank-label", "label-collision"])
def test_archive_status_labels_cannot_be_empty_or_conflict(labels):
    with pytest.raises(ValidationError, match="label"):
        ServerSettings(_env_file=None, database_url="postgresql://localhost/test",
                      **labels)


def test_judge_credentials_stay_out_of_config_serialization_and_code_agent_environment(monkeypatch):
    monkeypatch.setenv("AGENTFLOW_JUDGE_MODEL", "openai:test")
    monkeypatch.setenv("AGENTFLOW_JUDGE_API_KEY", "judge-secret")
    # An upgraded worker can still inherit obsolete credentials from its service account.
    monkeypatch.setenv("FLOWTOOL_JUDGE_API_KEY", "stale-secret")
    configured = ServerSettings(database_url="postgresql://localhost/test")
    assert "judge_model" not in WorkerSettings.model_fields
    assert configured.judge_model == "openai:test"
    assert configured.judge_api_key.get_secret_value() == "judge-secret"
    assert "judge-secret" not in configured.model_dump_json()
    assert "AGENTFLOW_JUDGE_API_KEY" not in CodexAgent._environment()
    assert "FLOWTOOL_JUDGE_API_KEY" not in CodexAgent._environment()


@pytest.mark.parametrize("value,expected", [
    ("alice, bob ,carol", ["alice", "bob", "carol"]),
    ('["alice", "bob"]', ["alice", "bob"]),
], ids=["csv", "json"])
def test_settings_parse_allowlist_environment_formats(monkeypatch, tmp_path, value, expected) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("AGENTFLOW_ALLOWLIST", value)
    monkeypatch.setenv("AGENTFLOW_REVIEWERS", "carol,dave")
    monkeypatch.setenv(
        "AGENTFLOW_DATABASE_URL", "postgresql://agentflow:secret@db.example/agentflow"
    )

    settings = ServerSettings()  # type: ignore[call-arg]

    assert settings.allowlist == expected
    assert settings.reviewers == ["carol", "dave"]
    assert settings.in_review_label == "flow:in-review"
    assert settings.database_url == "postgresql://agentflow:secret@db.example/agentflow"


def test_import_settings_require_unique_nonempty_worker_credentials() -> None:
    with pytest.raises(ValidationError):
        WorkerImportSettings(
            worker_tokens={"": SecretStr("secret")},
        )
    with pytest.raises(ValidationError):
        WorkerImportSettings(
            worker_tokens={"worker-1": SecretStr("")},
        )
    with pytest.raises(ValidationError):
        WorkerImportSettings(
            worker_tokens={
                "worker-1": SecretStr("shared"),
                "worker-2": SecretStr("shared"),
            }
        )


def test_worker_settings_do_not_require_control_plane_secrets(monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("AGENTFLOW_DATABASE_URL", raising=False)
    monkeypatch.delenv("AGENTFLOW_GITHUB_WEBHOOK_SECRET", raising=False)
    monkeypatch.delenv("AGENTFLOW_WORKER_ROOT", raising=False)
    monkeypatch.delenv("AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT", raising=False)
    monkeypatch.delenv("AGENTFLOW_WORKER_EXECUTION_LIMIT", raising=False)
    monkeypatch.delenv("AGENTFLOW_ALLOW_INSECURE_WORKER_WS", raising=False)

    settings = WorkerSettings(
        worker_id="worker-1",
        worker_token=SecretStr("secret"),
        serve_ws_url="wss://control.example/internal/workers/connect",
    )

    assert settings.worker_repo_workspace_limit == 2
    assert settings.worker_execution_limit == 10
    assert not hasattr(settings, "database_url")

    config = settings.model_dump(exclude={"worker_execution_limit"})
    monkeypatch.setenv("AGENTFLOW_WORKER_EXECUTION_LIMIT", "3")
    assert WorkerSettings(**config).worker_execution_limit == 3
    for value in ("0", "-1", "1.5", "invalid"):
        monkeypatch.setenv("AGENTFLOW_WORKER_EXECUTION_LIMIT", value)
        with pytest.raises(ValidationError, match="worker_execution_limit"):
            WorkerSettings(**config)

    monkeypatch.setenv("AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT", "4")
    assert WorkerSettings(**settings.model_dump(exclude={"worker_repo_workspace_limit"})).worker_repo_workspace_limit == 4
    for value in ("0", "-1", "invalid"):
        monkeypatch.setenv("AGENTFLOW_WORKER_REPO_WORKSPACE_LIMIT", value)
        with pytest.raises(ValidationError, match="worker_repo_workspace_limit"):
            WorkerSettings(**settings.model_dump(exclude={"worker_repo_workspace_limit"}))


@pytest.mark.parametrize("backend", ["AMP", "CODEX"])
@pytest.mark.parametrize("timeout", ["0", "-1", "nan", "inf"])
def test_coding_idle_timeout_must_be_positive_and_finite(monkeypatch, backend, timeout):
    monkeypatch.setenv(f"AGENTFLOW_{backend}_RUN_TIMEOUT_SECONDS", timeout)
    with pytest.raises(ValidationError, match=f"{backend.lower()}_run_timeout_seconds"):
        WorkerSettings(worker_id="worker", worker_token=SecretStr("secret"),
                       serve_ws_url="wss://control.example/connect")


@pytest.mark.parametrize("authorization", [None, "true"])
def test_worker_allows_execution_without_isolation_declaration(monkeypatch, authorization) -> None:
    monkeypatch.delenv("AGENTFLOW_EXECUTION_ISOLATION", raising=False)
    if authorization is None:
        monkeypatch.delenv("AGENTFLOW_TRUSTED_HOST_EXECUTION", raising=False)
    else:
        monkeypatch.setenv("AGENTFLOW_TRUSTED_HOST_EXECUTION", authorization)
    settings = WorkerSettings(
        worker_token=SecretStr("secret"),
        serve_ws_url="wss://control.example/internal/workers/connect",
    )
    assert settings.trusted_host_execution is True

    with pytest.raises(RuntimeError, match="control-plane secrets"):
        validate_worker_environment(
            settings,
            {"AGENTFLOW_DATABASE_URL": "postgresql://secret"},
        )


@pytest.mark.parametrize("key", [
    "AgentFlow_Database_Url", "agentflow_github_private_key_path", "AGENTFLOW_github_webhook_secret",
    "AgentFlow_Judge_Api_Key", "agentflow_metrics_token", "Gh_Token", "github_token",
])
def test_control_credentials_are_rejected_and_never_inherited(key):
    # A differently cased, empty duplicate must not mask a credential on a case-sensitive host.
    source = {key: "private-value", key.upper(): ""}
    with pytest.raises(RuntimeError, match=key) as rejected:
        validate_worker_environment(WorkerSettings(serve_ws_url=None), source)
    assert "private-value" not in str(rejected.value)
    assert CodexAgent._environment(source) == {}


def test_worker_environment_is_filtered_without_rejecting_valid_worker_settings():
    source = {"AgentFlow_Worker_Token": "worker", "git_dir": "/parent", "Custom_Mcp_Key": "custom"}
    validate_worker_environment(WorkerSettings(serve_ws_url=None), source)
    assert CodexAgent._environment(source) == {"Custom_Mcp_Key": "custom"}


def test_worker_settings_do_not_read_the_control_plane_dotenv(
    monkeypatch, tmp_path: Path
) -> None:
    for key in ("AGENTFLOW_WORKER_ID", "AGENTFLOW_WORKER_TOKEN", "AGENTFLOW_SERVE_WS_URL"):
        monkeypatch.delenv(key, raising=False)
    (tmp_path / ".env").write_text(
        "AGENTFLOW_WORKER_ID=worker-1\n"
        "AGENTFLOW_WORKER_TOKEN=secret\n"
        "AGENTFLOW_SERVE_WS_URL=wss://control.example/internal/workers/connect\n"
    )
    monkeypatch.chdir(tmp_path)

    with pytest.raises(ValidationError):
        WorkerSettings()  # type: ignore[call-arg]


def test_worker_requires_explicit_opt_in_for_plaintext_websocket(monkeypatch) -> None:
    monkeypatch.delenv("AGENTFLOW_ALLOW_INSECURE_WORKER_WS", raising=False)

    with pytest.raises(ValidationError):
        WorkerSettings(
            worker_id="worker-1",
            worker_token=SecretStr("secret"),
            serve_ws_url="ws://localhost:8000/internal/workers/connect",
        )

    settings = WorkerSettings(
        worker_id="worker-1",
        worker_token=SecretStr("secret"),
        serve_ws_url="ws://localhost:8000/internal/workers/connect",
        allow_insecure_worker_ws=True,
    )
    assert settings.serve_ws_url == "ws://localhost:8000/internal/workers/connect"


def test_recovery_timing_settings_require_safe_ordering(monkeypatch) -> None:
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", "postgresql://localhost/agentflow")

    with pytest.raises(ValidationError, match="lease duration"):
        ServerSettings(
            database_url="postgresql://localhost/agentflow",
            worker_heartbeat_interval=10,
            worker_lease_duration=20,
        )
    with pytest.raises(ValidationError, match="recovery grace"):
        ServerSettings(
            database_url="postgresql://localhost/agentflow",
            worker_heartbeat_interval=10,
            worker_heartbeat_timeout=30,
            worker_lease_duration=31,
            worker_recovery_grace=30,
        )


def test_worker_reconnect_backoff_requires_a_valid_range() -> None:
    with pytest.raises(ValidationError, match="reconnect"):
        WorkerSettings(
            worker_id="worker-1",
            worker_token=SecretStr("secret"),
            serve_ws_url="ws://localhost:8000/internal/workers/connect",
            allow_insecure_worker_ws=True,
            reconnect_min_backoff=5,
            reconnect_max_backoff=1,
        )


def test_explicit_blank_worker_id_is_reported_as_a_settings_error(monkeypatch) -> None:
    monkeypatch.setenv("AGENTFLOW_WORKER_ID", "   ")

    with pytest.raises(ValidationError):
        WorkerSettings(
            worker_token=SecretStr("secret"),
            serve_ws_url="wss://control.example/internal/workers/connect",
        )  # type: ignore[call-arg]


def test_worker_root_is_unique_unless_configured(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.delenv("AGENTFLOW_WORKER_ROOT", raising=False)
    monkeypatch.setenv("AGENTFLOW_SERVE_WS_URL", "wss://control.example/internal/workers/connect")
    monkeypatch.setenv("AGENTFLOW_WORKER_TOKEN", "test")
    monkeypatch.setenv("AGENTFLOW_WORKER_ID", "other")
    first, second = WorkerSettings().worker_root, WorkerSettings().worker_root
    assert first.parent == second.parent == tmp_path / ".agentflow/workers"
    assert UUID(first.name).version == UUID(second.name).version == 4
    assert first != second
    monkeypatch.setenv("AGENTFLOW_WORKER_ROOT", "~/second")
    assert WorkerSettings().worker_root == tmp_path / "second"


@pytest.mark.parametrize(("backend", "allowed"), [
    ("codex", {"OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN"}),
    ("amp", {"Amp_Api_Key"}),
    ("agy", {"GEMINI_API_KEY", "GOOGLE_API_KEY"}),
])
def test_agent_credentials_are_backend_specific(backend, allowed):
    # One worker can launch several CLIs with different logins from the same parent environment.
    source = dict.fromkeys(("OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN", "Amp_Api_Key",
                            "GEMINI_API_KEY", "GOOGLE_API_KEY", "CUSTOM_MCP_TOKEN"), "test")
    # The worker exports spans, but its collector credentials must never reach a coding CLI.
    headers = {
        "OTEL_EXPORTER_OTLP_HEADERS": "x-marker=public-general",
        "OTEL_EXPORTER_OTLP_TRACES_HEADERS": "x-marker=public-traces",
    }
    source.update(headers)
    validate_worker_environment(WorkerSettings(serve_ws_url=None), headers)
    environment = agent_environment(source, backend=backend)
    assert environment.keys() == allowed | {"CUSTOM_MCP_TOKEN"}
    assert credential_values(environment) == ("test",)
    assert set(headers.values()) <= set(credential_values(source))
