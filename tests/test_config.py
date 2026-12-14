from pathlib import Path
from uuid import UUID

import pytest
from pydantic import SecretStr, ValidationError

from app.controler.config import ServerSettings
from app.worker.agents.codex import _codex_environment
from app.worker.config import WorkerSettings
from app.worker.runtime import validate_worker_environment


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
                       worker_tokens={"worker": SecretStr("secret")},
                       access_issuer=values["access_issuer"], access_audience=values["access_audience"],
                       access_owner_email=values["access_owner_email"])


def test_blank_access_configuration_disables_user_api(monkeypatch, tmp_path) -> None:
    monkeypatch.chdir(tmp_path)
    settings = ServerSettings(database_url="postgresql://localhost/test",
                              worker_tokens={"worker": SecretStr("secret")}, access_issuer="",
                              access_audience=" ", access_owner_email="")
    assert settings.access_issuer is settings.access_audience is settings.access_owner_email is None
    assert "control_api_token" not in ServerSettings.model_fields


@pytest.mark.parametrize("labels", [
    {"in_review_label": "  "}, {"done_label": "FLOW"},
], ids=["blank-label", "label-collision"])
def test_archive_status_labels_cannot_be_empty_or_conflict(labels):
    with pytest.raises(ValidationError, match="label"):
        ServerSettings(_env_file=None, database_url="postgresql://localhost/test",
                      worker_tokens={"worker": SecretStr("secret")}, **labels)


def test_judge_credentials_stay_out_of_config_serialization_and_code_agent_environment(monkeypatch):
    monkeypatch.setenv("AGENTFLOW_JUDGE_MODEL", "openai:test")
    monkeypatch.setenv("AGENTFLOW_JUDGE_API_KEY", "judge-secret")
    # An upgraded worker can still inherit obsolete credentials from its service account.
    monkeypatch.setenv("FLOWTOOL_JUDGE_API_KEY", "stale-secret")
    configured = ServerSettings(database_url="postgresql://localhost/test",
                               worker_tokens={"worker": SecretStr("worker-secret")})
    assert "judge_model" not in WorkerSettings.model_fields
    assert configured.judge_model == "openai:test"
    assert configured.judge_api_key.get_secret_value() == "judge-secret"
    assert "judge-secret" not in configured.model_dump_json()
    assert "AGENTFLOW_JUDGE_API_KEY" not in _codex_environment()
    assert "FLOWTOOL_JUDGE_API_KEY" not in _codex_environment()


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

    monkeypatch.setenv("AGENTFLOW_WORKER_TOKENS", '{"worker-1":"secret"}')

    settings = ServerSettings()  # type: ignore[call-arg]

    assert settings.allowlist == expected
    assert settings.reviewers == ["carol", "dave"]
    assert settings.in_review_label == "flow:in-review"
    assert settings.database_url == "postgresql://agentflow:secret@db.example/agentflow"


def test_serve_settings_require_unique_nonempty_worker_credentials(monkeypatch) -> None:
    monkeypatch.setenv("AGENTFLOW_DATABASE_URL", "postgresql://localhost/agentflow")

    with pytest.raises(ValidationError):
        ServerSettings(
            database_url="postgresql://localhost/agentflow",
            worker_tokens={"": SecretStr("secret")},
        )
    with pytest.raises(ValidationError):
        ServerSettings(
            database_url="postgresql://localhost/agentflow",
            worker_tokens={"worker-1": SecretStr("")},
        )
    with pytest.raises(ValidationError):
        ServerSettings(
            database_url="postgresql://localhost/agentflow",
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
    monkeypatch.delenv("AGENTFLOW_ALLOW_INSECURE_WORKER_WS", raising=False)

    settings = WorkerSettings(
        worker_id="worker-1",
        worker_token=SecretStr("secret"),
        serve_ws_url="wss://control.example/internal/workers/connect",
    )

    assert settings.worker_repo_workspace_limit == 2
    assert settings.trusted_host_execution is False
    assert not hasattr(settings, "database_url")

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


def test_worker_rejects_full_access_without_external_isolation() -> None:
    with pytest.raises(ValidationError, match="execution isolation"):
        WorkerSettings(
            worker_id="worker-1",
            worker_token=SecretStr("secret"),
            serve_ws_url="wss://control.example/internal/workers/connect",
            trusted_host_execution=True,
        )


def test_full_access_worker_rejects_control_plane_environment() -> None:
    settings = WorkerSettings(
        worker_id="worker-1",
        worker_token=SecretStr("secret"),
        serve_ws_url="wss://control.example/internal/workers/connect",
        trusted_host_execution=True,
        execution_isolation="container",
    )

    with pytest.raises(RuntimeError, match="control-plane secrets"):
        validate_worker_environment(
            settings,
            {"AGENTFLOW_DATABASE_URL": "postgresql://secret"},
        )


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
            worker_tokens={"worker-1": SecretStr("secret")},
            worker_heartbeat_interval=10,
            worker_lease_duration=20,
        )
    with pytest.raises(ValidationError, match="recovery grace"):
        ServerSettings(
            database_url="postgresql://localhost/agentflow",
            worker_tokens={"worker-1": SecretStr("secret")},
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
