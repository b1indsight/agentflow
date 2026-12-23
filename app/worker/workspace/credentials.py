"""Agent environment inheritance, assignment-scoped credentials, and task image staging."""

import json
import os
import re
import secrets
import shlex
import shutil
from collections.abc import Iterable, Mapping
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

from pydantic import SecretStr

from app.contracts.input_images import decode_image, image_ref
from app.domain.models import CodingBackend, CodingExecutionContext, PushCapability
from app.worker.errors import VcsVerificationError

# A resumed session may echo a previous turn's token. Keep exact redactions in task memory only.
push_redactions: ContextVar[set[SecretStr] | None] = ContextVar("push_redactions", default=None)


def validate_repository(repository: str) -> tuple[str, str]:
    """Accept only an unambiguous GitHub owner/repository, never a path or URL."""
    parts = repository.split("/")
    if (len(parts) != 2 or any(
        not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", part)
        or part in {".", ".."} or "--flow-" in part for part in parts
    )):
        raise VcsVerificationError("binding", "invalid repository identity")
    return parts[0], parts[1]


_CREDENTIAL_OWNER: dict[str, CodingBackend] = {
    "OPENAI_API_KEY": "codex",
    "CODEX_API_KEY": "codex",
    "CODEX_ACCESS_TOKEN": "codex",
    "AMP_API_KEY": "amp",
    "GEMINI_API_KEY": "agy",
    "GOOGLE_API_KEY": "agy",
}


def credential_values(environment: Mapping[str, str]) -> tuple[str, ...]:
    """Known CLI and worker secrets, longest first so a shared prefix cannot mask a longer key."""
    keys = {*_CREDENTIAL_OWNER, "AGENTFLOW_WORKER_TOKEN", "AGENTFLOW_PUSH_TOKEN", "AGENTFLOW_MCP_TOKEN",
            "GH_TOKEN", "GITHUB_TOKEN"}
    values = {value for key, value in environment.items() if value and key.upper() in keys}
    return tuple(sorted(values, key=len, reverse=True))


def environment_scope(key: str) -> Literal["control", "worker", "agent"]:
    """Classify each original name independently using the settings parser's case rules."""
    name = key.lower()
    if name in {
        "agentflow_database_url",
        "agentflow_github_app_id",
        "agentflow_github_private_key_path",
        "agentflow_github_webhook_secret",
        "agentflow_judge_api_key",
        "agentflow_metrics_token",
        "agentflow_worker_tokens",
        "gh_token",
        "github_token",
    }:
        return "control"
    if name.startswith(("agentflow_", "flowtool_", "git_", "gh_", "github_", "ssh_")) or name in {
        "amp_current_thread_id", "amp_thread_id", "codex_thread_id", "claudecode",
    }:
        return "worker"
    return "agent"


def inherited_agent_environment(source: Mapping[str, str]) -> dict[str, str]:
    """Keep native CLI/MCP configuration without ambient task or Git authentication state.

    Custom credentials deliberately remain available to skills and MCP servers. This
    filtering does not isolate a full-access agent from the worker account's files.
    """
    return {key: value for key, value in source.items() if environment_scope(key) == "agent"}


def agent_environment(
    source: Mapping[str, str] | None = None,
    context: CodingExecutionContext | None = None,
    *,
    backend: CodingBackend,
    extra: Mapping[str, str] | None = None,
    include_mcp_token: bool = True,
) -> dict[str, str]:
    """Scope known provider credentials to the target CLI before adding task capabilities."""
    inherited = inherited_agent_environment(os.environ if source is None else source)
    if extra:
        inherited.update(extra)
    environment = {
        key: value for key, value in inherited.items()
        if _CREDENTIAL_OWNER.get(key.upper(), backend) == backend
    }
    if context is not None:
        environment.update(git_credential_environment(context.github))
        if include_mcp_token and context.mcp_token is not None:
            environment["AGENTFLOW_MCP_TOKEN"] = context.mcp_token.get_secret_value()
    return environment


def require_gh(capability: PushCapability, repository: str, path: str | None = None) -> str:
    """Validate the capability and resolve the real executable before changing PATH."""
    validate_repository(repository)
    if (capability.repository != repository or not capability.token.get_secret_value().strip()
            or capability.expires_at.tzinfo is None
            or capability.expires_at <= datetime.now(UTC)):
        raise VcsVerificationError("capability", "missing, mismatched or expired GitHub capability")
    executable = shutil.which("gh", path=path)
    if executable is None:
        raise VcsVerificationError("bootstrap", "required executable is unavailable: gh")
    return str(Path(executable).absolute())


def github_environment(
    capability: PushCapability, directory: Path, source: Mapping[str, str],
) -> dict[str, str]:
    """Create the wrapper/config in a caller-owned private directory and return its environment."""
    real_gh = require_gh(capability, capability.repository, source.get("PATH", os.defpath))
    binaries, config = directory / "bin", directory / "config"
    binaries.mkdir(mode=0o700)
    config.mkdir(mode=0o700)
    wrapper = binaries / "gh"
    wrapper.write_text(
        '#!/bin/sh\n'
        f'if [ "$(/bin/date +%s)" -ge {int(capability.expires_at.timestamp())} ]; then\n'
        '  printf "%s\\n" "GitHub capability expired; report the unfinished delivery to the worker" >&2\n'
        '  exit 1\n'
        'fi\n'
        f'exec {shlex.quote(real_gh)} "$@"\n'
    )
    wrapper.chmod(0o700)
    return {
        "PATH": f"{binaries}{os.pathsep}{source.get('PATH', os.defpath)}",
        "GH_TOKEN": capability.token.get_secret_value(),
        "GH_CONFIG_DIR": str(config),
        "GH_HOST": "github.com",
        "GH_REPO": capability.repository,
        "GH_PROMPT_DISABLED": "1",
        "GH_NO_UPDATE_NOTIFIER": "1",
        "GH_NO_EXTENSION_UPDATE_NOTIFIER": "1",
    }


def write_images(images: tuple[str, ...], directory: Path) -> list[Path]:
    """Materialize validated task images outside the checkout for one agent invocation."""
    paths = []
    for url in images:
        kind, data = decode_image(url)
        path = directory / f"{image_ref(url).removeprefix('image:')}.{kind}"
        path.write_bytes(data)
        paths.append(path)
    return paths


def git_credential_environment(cap: PushCapability | None) -> dict[str, str]:
    """Supply just this turn's GitHub capability to task Git operations."""
    return repository_credential_environment(cap.repository, cap.token) if cap else {}


def repository_credential_environment(repository: str, token: SecretStr) -> dict[str, str]:
    """Bind Git's credential response to a single GitHub repository, without persisting it."""
    # Git also supplies a path for child repositories. Match the full field (never a URL prefix),
    # using the C locale to fold only ASCII. Never store credentials on approve/reject.
    helper = '!f() { [ "$1" = get ] || return 0; LC_ALL=C /usr/bin/awk -v repo=' + shlex.quote(repository) + """ '
        /^protocol=/ { protocol = substr($0, 10) }
        /^host=/ { host = tolower(substr($0, 6)) }
        /^path=/ { path = tolower(substr($0, 6)) }
        /^username=/ { user = substr($0, 10) }
        END { repo = tolower(repo);
              if (protocol == "https" && (host == "github.com" || host == "github.com:443") &&
                  (path == repo || path == repo ".git") && (!length(user) || user == "x-access-token"))
                  print "username=x-access-token\\npassword=" ENVIRON["AGENTFLOW_PUSH_TOKEN"];
              else print "quit=true"; }'; }; f"""
    config = [
        ("credential.https://github.com.useHttpPath", "true"),
        ("credential.helper", ""),
        ("credential.helper", helper),
        ("credential.https://github.com.username", "x-access-token"),
        ("http.https://github.com.followRedirects", "false"),
    ]
    # URL-specific Authorization headers can win over a generic empty http.extraHeader.
    for suffix in ("", ".git"):
        http = f"http.https://github.com/{repository}{suffix}"
        config.extend([(f"{http}.extraHeader", ""), (f"{http}.emptyAuth", "false"),
                       (f"{http}.proactiveAuth", "basic")])
    env = {
        "AGENTFLOW_PUSH_TOKEN": token.get_secret_value(),
        "GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "/bin/false", "GIT_CONFIG_COUNT": str(len(config)),
    }
    for i, (key, value) in enumerate(config):
        env[f"GIT_CONFIG_KEY_{i}"], env[f"GIT_CONFIG_VALUE_{i}"] = key, value
    return env


# History can outlive the issuing worker. Give bare MCP tokens a recognizable format
# so readers can mask them without keeping a registry of past credentials.
_MCP_TOKEN_PREFIX = "afmcp_"


def new_mcp_token() -> SecretStr:
    return SecretStr(_MCP_TOKEN_PREFIX + secrets.token_hex(32))


_SECRET_PATTERN = re.compile(
    rf"{_MCP_TOKEN_PREFIX}[0-9a-f]{{64}}|"
    r"\b(?:gh[pousr]_[A-Za-z0-9_.-]+|github_pat_[A-Za-z0-9_]+|sgamp_[A-Za-z0-9_-]+|sk-[A-Za-z0-9_-]{16,})"
)
_BEARER_PATTERN = re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._~+/-]+")
# Escaped quotes cannot open a JSON literal; skip them when an unterminated string fails.
_JSON_STRING = re.compile(
    r'(?<!\\)"[^"\\\x00-\x1f]*(?:\\(?:["\\/bfnrt]|u[0-9a-fA-F]{4})[^"\\\x00-\x1f]*)*"'
)


def redact_agent_text(value: str, secrets: Iterable[str] = ()) -> str:
    """Redact plaintext and escaped JSON strings without parsing entire documents."""
    secrets = tuple(sorted({secret for secret in secrets if secret}
                           | {token.get_secret_value() for token in push_redactions.get() or ()},
                           key=len, reverse=True))

    def literal(match: re.Match[str]) -> str:
        raw = match.group()
        if "\\" not in raw:
            return raw
        decoded: str = json.loads(raw)
        redacted = redact_agent_text(decoded, secrets)
        return raw if redacted == decoded else json.dumps(redacted)

    # Decode string boundaries before plaintext rules, including escaped Bearer slashes.
    # Only replaced literals are rewritten; non-sensitive formatting stays unchanged.
    value = _JSON_STRING.sub(literal, value)
    for secret in secrets:
        value = value.replace(secret, "[REDACTED]")
    value = _SECRET_PATTERN.sub("[REDACTED]", value)
    return _BEARER_PATTERN.sub(r"\1[REDACTED]", value)
