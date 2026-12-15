"""Usage is a coding agent capability, independent of conversation queries."""

import json

import pytest

from app.contracts.conversation import ConversationFailure
from app.worker.agents.agy import AgyAgent
from app.worker.agents.amp import AmpCodingAgent
from app.worker.agents.bub import BubCodingAgent
from app.worker.agents.cli_process import ProcessResult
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


@pytest.mark.parametrize("backend", [AmpCodingAgent, BubCodingAgent])
async def test_backend_without_usage_returns_no_snapshot(backend):
    assert await backend().read_usage(SESSION) is None


async def test_usage_verifies_session_before_reading(tmp_path, agent):
    assert await agent.read_usage(SESSION) is None
    rollout(tmp_path, [], metadata_id="other")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        await agent.read_usage(SESSION)


async def test_usage_reads_latest_complete_quota_without_conversation_content(tmp_path, agent):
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
    usage = await agent.read_usage(SESSION)
    assert usage and usage.tokens is None
    assert [window.model_dump() for window in usage.windows] == [
        {"used_percent": 0, "window_minutes": 300, "resets_at": 1900000000},
    ]


@pytest.mark.parametrize("with_limits", [True, False])
async def test_usage_reads_session_totals_independently_of_quota(tmp_path, agent, with_limits):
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
    usage = await agent.read_usage(SESSION)
    assert usage and usage.tokens and usage.tokens.model_dump() == totals
    assert bool(usage.windows) == with_limits


@pytest.mark.parametrize(("model", "group", "percent"), [
    ("gemini-4-neon-high", "agy-gemini", 55),
    ("claude-opus", "agy-3p", 0),
])
async def test_agy_session_counters_and_model_quota(tmp_path, monkeypatch, model, group, percent):
    monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(tmp_path))
    logs = tmp_path / "brain" / SESSION / ".system_generated" / "logs"
    logs.mkdir(parents=True)
    row = {"type": "PLANNER_RESPONSE", "model": model, "input_tokens": 10,
           "cache_read_tokens": 100, "output_tokens": 3}
    for name in ("transcript.jsonl", "transcript_full.jsonl"):
        (logs / name).write_text((json.dumps(row) + "\n") * 2)

    async def quota(command, **kwargs):
        assert command == ["agy", "usage", "--json"]
        groups = [{"buckets": [
            {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": 0.45,
             "reset_time": "2030-01-01T00:00:00Z"},
            {"id": "gemini-5h", "window": "5h", "remaining_fraction": 2},
        ]}, {"buckets": [{"id": "3p-5h", "window": "5h", "remaining_fraction": 1}]}]
        return ProcessResult(json.dumps({"command": {"data": {"groups": groups}}}).encode(), b"", 0)

    monkeypatch.setattr("app.worker.agents.agy.usage.run_cli_process", quota)
    usage = await AgyAgent().read_usage(f"agy-{SESSION}")
    assert usage and usage.quota_group == group and usage.tokens
    assert usage.tokens.model_dump() == {
        "input_tokens": 220, "cached_input_tokens": 200, "output_tokens": 6,
        "reasoning_output_tokens": None, "total_tokens": 226,
    }
    window, = usage.windows
    assert window.used_percent == percent
    assert window.resets_at == (1893456000 if group == "agy-gemini" else None)


async def test_agy_quota_failure_keeps_session_totals(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(tmp_path))
    logs = tmp_path / "brain" / SESSION / ".system_generated" / "logs"
    logs.mkdir(parents=True)
    (logs / "transcript_full.jsonl").write_text(json.dumps({
        "type": "PLANNER_RESPONSE", "model": "gemini-4", "input_tokens": 8,
        "cache_read_tokens": 0, "output_tokens": 2,
    }) + "\n")

    async def unavailable(*args, **kwargs):
        raise FileNotFoundError()

    monkeypatch.setattr("app.worker.agents.agy.usage.run_cli_process", unavailable)
    usage = await AgyAgent().read_usage(f"agy-{SESSION}")
    assert usage and not usage.windows and usage.tokens and usage.tokens.total_tokens == 10


async def test_agy_tail_identifies_group_without_reporting_partial_totals(tmp_path, monkeypatch):
    monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(tmp_path))
    monkeypatch.setattr("app.worker.agents.agy.usage.MAX_SCAN", 256)
    logs = tmp_path / "brain" / SESSION / ".system_generated" / "logs"
    logs.mkdir(parents=True)
    row = {"type": "PLANNER_RESPONSE", "input_tokens": 100, "output_tokens": 2, "cache_read_tokens": 0}
    (logs / "transcript.jsonl").write_text(
        (json.dumps({**row, "model": "gemini-4"}) + "\n") * 3
        + json.dumps({**row, "model": "claude-opus"}) + "\n"
    )

    async def quota(command, **kwargs):
        bucket = {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 0.7}
        data = {"command": {"data": {"groups": [{"buckets": [bucket]}]}}}
        return ProcessResult(json.dumps(data).encode(), b"", 0)

    monkeypatch.setattr("app.worker.agents.agy.usage.run_cli_process", quota)
    usage = await AgyAgent().read_usage(f"agy-{SESSION}")
    assert usage and usage.quota_group == "agy-3p" and usage.tokens is None
    assert usage.windows[0].used_percent == 30
