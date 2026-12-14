"""Usage is a local coding agent capability, independent of conversation queries."""

import json

import pytest

from app.contracts.conversation import ConversationFailure
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.bub import BubCodingAgent
from app.worker.agents.codex import CodexAgent

SESSION = "019eac3b-a60c-7a93-a442-3718f660fc8c"


@pytest.fixture
def agent(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    return CodexAgent()


def rollout(root, records, *, metadata_id=SESSION):
    path = root / "sessions" / f"rollout-test-{SESSION}.jsonl"
    path.parent.mkdir()
    rows = [{"type": "session_meta", "payload": {"id": metadata_id}}, *records]
    path.write_text("".join(json.dumps(row) + "\n" for row in rows))
    return path


@pytest.mark.parametrize("backend", [AgyAgent, AmpCodingAgent, BubCodingAgent])
def test_backend_without_usage_returns_no_snapshot(backend):
    assert backend().read_usage(SESSION) is None


def test_usage_verifies_session_before_reading(tmp_path, agent):
    assert agent.read_usage(SESSION) is None
    rollout(tmp_path, [], metadata_id="other")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        agent.read_usage(SESSION)


def test_usage_reads_latest_complete_quota_without_conversation_content(tmp_path, agent):
    # A live rollout may end halfway through a new snapshot, after unrelated quota records.
    def snapshot(percent, limit="codex"):
        return {"type": "event_msg", "payload": {"type": "token_count", "rate_limits": {
            "limit_id": limit, "primary": {"used_percent": percent, "window_minutes": 300,
                                            "resets_at": 1900000000, "private": "secret"},
            "secondary": {"used_percent": 101, "window_minutes": 10080, "resets_at": 1900000000},
        }}}

    path = rollout(tmp_path, [snapshot(5), snapshot(0), snapshot(9, "other")])
    with path.open("a") as file:
        file.write('{"rate_limits":' + "[" * 2000 + "]" * 2000 + "}\n")
        file.write(json.dumps(snapshot(42)))
    usage = agent.read_usage(SESSION)
    assert usage and usage.tokens is None
    assert [window.model_dump() for window in usage.windows] == [
        {"used_percent": 0, "window_minutes": 300, "resets_at": 1900000000},
    ]


@pytest.mark.parametrize("with_limits", [True, False])
def test_usage_reads_session_totals_independently_of_quota(tmp_path, agent, with_limits):
    totals = {"input_tokens": 100, "cached_input_tokens": 90, "output_tokens": 20,
              "reasoning_output_tokens": 5, "total_tokens": 120}

    def event(**fields):
        return {"type": "event_msg", "payload": {"type": "token_count", **fields}}

    rows = [
        event(info={"total_token_usage": {**totals, "private": "secret"}}),
        event(info={"total_token_usage": {**totals, "total_tokens": -1},
                    "last_token_usage": {**totals, "total_tokens": 1}}),
    ]
    if with_limits:
        rows.append(event(rate_limits={"primary": {"used_percent": 30, "window_minutes": 300,
                                                   "resets_at": 1900000000}}))
    rollout(tmp_path, rows)
    usage = agent.read_usage(SESSION)
    assert usage and usage.tokens and usage.tokens.model_dump() == totals
    assert bool(usage.windows) == with_limits
