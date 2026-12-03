"""Agent environment inheritance and assignment-scoped Git credentials."""

import json
import re
import shlex
import sys
from collections.abc import Iterable, Mapping
from contextvars import ContextVar
from pathlib import Path

from pydantic import SecretStr

from app.domain.models import PushCredentialAccess

# A turn may echo a token long after rotation. Keep exact redactions in task memory only.
push_redactions: ContextVar[list[SecretStr] | None] = ContextVar("push_redactions", default=None)
PUSH_CLIENT = shlex.join((sys.executable, "-I", str(Path(__file__).resolve().with_name("push_client.py"))))


def credential_values(environment: Mapping[str, str]) -> tuple[str, ...]:
    """Known CLI and worker secrets, longest first so a shared prefix cannot mask a longer key."""
    keys = ("GEMINI_API_KEY", "GOOGLE_API_KEY", "AMP_API_KEY", "OPENAI_API_KEY", "CODEX_API_KEY", "CODEX_ACCESS_TOKEN",
            "AGENTFLOW_WORKER_TOKEN", "AGENTFLOW_PUSH_TOKEN", "AGENTFLOW_PUSH_KEY", "AGENTFLOW_MCP_TOKEN",
            "GH_TOKEN", "GITHUB_TOKEN")
    return tuple(sorted({value for key in keys if (value := environment.get(key))}, key=len, reverse=True))


def inherited_agent_environment(source: Mapping[str, str]) -> dict[str, str]:
    """Keep native CLI/MCP configuration without ambient task or Git authentication state.

    Custom credentials deliberately remain available to skills and MCP servers. This
    filtering does not isolate a full-access agent from the worker account's files.
    """
    parent_agent = {"AMP_CURRENT_THREAD_ID", "AMP_THREAD_ID", "CODEX_THREAD_ID", "CLAUDECODE"}
    return {
        key: value for key, value in source.items()
        if key not in parent_agent
        and not key.startswith(("AGENTFLOW_", "FLOWTOOL_", "GIT_", "GH_", "GITHUB_", "SSH_"))
    }


def push_client_environment(access: PushCredentialAccess) -> dict[str, str]:
    """Pass only the socket address, repository binding and task-local client key."""
    return {"AGENTFLOW_PUSH_SOCKET": access.endpoint, "AGENTFLOW_PUSH_REPO": access.repository,
            "AGENTFLOW_PUSH_KEY": access.client_key.get_secret_value()}


def git_credential_environment(push_token: PushCredentialAccess | SecretStr | None) -> dict[str, str]:
    """Supply the current capability without placing a token in argv or repository config."""
    if push_token is None:
        return {}
    if isinstance(push_token, PushCredentialAccess):
        config = [
            ("credential.https://github.com.useHttpPath", "true"),
            ("credential.helper", ""),
            ("credential.helper", f"!{PUSH_CLIENT} git"),
            ("credential.https://github.com.username", "x-access-token"),
        ]
        # URL-specific Authorization headers can win over a generic empty http.extraHeader.
        for suffix in ("", ".git"):
            http = f"http.https://github.com/{push_token.repository}{suffix}"
            config.extend([(f"{http}.extraHeader", ""), (f"{http}.emptyAuth", "false"),
                           (f"{http}.proactiveAuth", "basic")])
        env = push_client_environment(push_token) | {
            "GIT_TERMINAL_PROMPT": "0", "GIT_ASKPASS": "/bin/false", "GIT_CONFIG_COUNT": str(len(config)),
        }
        for i, (key, value) in enumerate(config):
            env[f"GIT_CONFIG_KEY_{i}"], env[f"GIT_CONFIG_VALUE_{i}"] = key, value
        return env
    return {
        "AGENTFLOW_PUSH_TOKEN": push_token.get_secret_value(),
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_CONFIG_COUNT": "3",
        "GIT_CONFIG_KEY_0": "credential.https://github.com.username",
        "GIT_CONFIG_VALUE_0": "x-access-token",
        "GIT_CONFIG_KEY_1": "credential.https://github.com.helper",
        "GIT_CONFIG_VALUE_1": "",
        "GIT_CONFIG_KEY_2": "credential.https://github.com.helper",
        "GIT_CONFIG_VALUE_2": '!f() { [ "$1" = get ] && printf "password=%s\\n" "$AGENTFLOW_PUSH_TOKEN"; }; f',
    }


_SECRET_PATTERN = re.compile(
    r"\b(?:gh[pousr]_[A-Za-z0-9_.-]+|github_pat_[A-Za-z0-9_]+|(?:sgamp|afpush)_[A-Za-z0-9_-]+|sk-[A-Za-z0-9_-]{16,})"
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
