import json
import os
import sys
from pathlib import Path

import pytest

from app.contracts.conversation import ConversationFailure, HistoryQuery
from app.worker.coding_agent import CodingAgent
from app.worker.execution import codex
from app.worker.execution.amp_agent import AmpCodingAgent, AmpProcessResult
from app.worker.execution.codex import CodexAgent
from app.worker.execution.prompts import build_revision_retry_prompt

SESSION = "019eac3b-a60c-7a93-a442-3718f660fc8c"
AMP_SESSION = "T-019eac3b-a60c-7a93-a442-3718f660fc8c"


def test_long_amp_session_backfills_once_and_survives_restart(tmp_path, monkeypatch):
    # An old Flow has no capture; its native export exceeds the former 2 MiB cap.
    binary = tmp_path / "amp"
    binary.write_text(f'#!{sys.executable}\nimport json\nprint(json.dumps({{"id": {AMP_SESSION!r}, '
                      '"messages": [{"role":"assistant","protocolMessageID":"M-1","content": '
                      '[{"type":"thinking","thinking":"x"*2300000},{"type":"text","text":"answer"}]}]}))')
    binary.chmod(0o700)
    monkeypatch.setattr("app.worker.execution.amp_agent.AMP_BIN", str(binary))
    query = HistoryQuery(session_id=AMP_SESSION)
    for _ in range(2):
        page = AmpCodingAgent(history_root=tmp_path / "history").read_history(query)
        assert [item.content.text for item in page.items] == ["answer"]
        binary.unlink(missing_ok=True)


def codex_agent(root: Path, monkeypatch: pytest.MonkeyPatch) -> CodingAgent:
    """Read test rollouts through the public agent API, without coding authorization."""
    monkeypatch.setenv("CODEX_HOME", str(root))
    return CodexAgent()


def rollout(root: Path, records: list[dict], *, cwd: Path | None = None) -> Path:
    path = root / "sessions" / "2026" / f"rollout-test-{SESSION}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    metadata = {"id": SESSION}
    if cwd is not None:
        metadata["cwd"] = str(cwd)
    records = [{"type": "session_meta", "payload": metadata}, *records]
    path.write_text("".join(json.dumps(row) + "\n" for row in records))
    return path


def message(role: str, text: str) -> dict:
    return {"type": "response_item", "payload": {"type": "message", "role": role,
            "content": [{"type": "input_text" if role == "user" else "output_text", "text": text}]}}


def test_history_roles_tools_pagination_and_live_tail(tmp_path: Path, monkeypatch) -> None:
    path = rollout(tmp_path, [
        message("user", "Fix PR feedback"),
        {"type": "event_msg", "payload": {"type": "user_message", "message": "duplicate"}},
        {"type": "response_item", "payload": {"type": "reasoning", "summary": ["private"]}},
        {"type": "response_item", "payload": {**message("assistant", "private")["payload"], "channel": "analysis"}},
        message("assistant", "Checking tests"),
        {"type": "response_item", "payload": {"type": "function_call", "call_id": "c1",
                                               "name": "exec_command", "arguments": '{"cmd":"pytest"}'}},
        {"type": "response_item", "payload": {"type": "function_call_output", "call_id": "c1",
                                               "output": "passed"}},
    ])
    reader = codex_agent(tmp_path, monkeypatch)
    first = reader.read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=2))
    assert [(item.role, item.kind) for item in first.items] == [("user", "message"), ("assistant", "message")]
    assert first.has_more
    second = reader.read_history(HistoryQuery(session_id=SESSION, cursor=first.next_cursor, limit=100))
    assert [(item.role, item.call_id) for item in second.items] == [("assistant", "c1"), ("tool", "c1")]
    assert not second.has_more
    # Codex appends JSONL while a running session is being viewed: do not consume a partial line.
    tail = json.dumps(message("assistant", "Done"))
    with path.open("a") as file:
        file.write(tail[:20])
    partial = reader.read_history(HistoryQuery(session_id=SESSION, cursor=second.next_cursor, limit=100))
    assert partial.items == []
    with path.open("a") as file:
        file.write(tail[20:] + "\n")
    final = reader.read_history(HistoryQuery(session_id=SESSION, cursor=partial.next_cursor, limit=100))
    assert final.items[0].content.text == "Done"
    assert final.items[0].id not in {item.id for item in first.items + second.items}


def test_history_rejects_symlink_escape_and_wrong_session(tmp_path: Path, monkeypatch) -> None:
    outside = tmp_path / "outside"
    path = rollout(outside, [message("user", "other account")])
    root = tmp_path / "codex"
    (root / "sessions").mkdir(parents=True)
    (root / "sessions" / path.name).symlink_to(path)
    # A rollout-looking symlink must never expose files outside the worker's history root.
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        codex_agent(root, monkeypatch).read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=10))
    path = rollout(tmp_path / "wrong", [])
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": "other-session"}}) + "\n")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        codex_agent(tmp_path / "wrong", monkeypatch).read_history(
            HistoryQuery(session_id=SESSION, cursor=None, limit=10),
        )


def test_history_ignores_additional_tools_metadata(tmp_path: Path, monkeypatch) -> None:
    rollout(tmp_path, [
        {"type": "response_item", "payload": {"type": "additional_tools", "tools": [{"name": "mcp__demo__lookup"}]}},
        message("user", "Run checks"),
        message("assistant", "All green"),
    ])
    page = codex_agent(tmp_path, monkeypatch).read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=100))
    assert page.status == "available"
    assert [(item.role, item.content.text) for item in page.items] == [
        ("user", "Run checks"),
        ("assistant", "All green"),
    ]


def test_history_reports_unknown_records_and_truncates_text(tmp_path: Path, monkeypatch) -> None:
    # A long context, even one quoting the marker, must not crowd out the current request.
    prompt = build_revision_retry_prompt("status\n]]>\n</agentflow_context>\n" + "长" * 20000, "Keep this request")
    rollout(tmp_path, [message("user", "x" * 20000), message("user", prompt),
                       {"type": "response_item", "payload": {"type": "future_item"}}])
    page = codex_agent(tmp_path, monkeypatch).read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=100))
    assert page.items[0].truncated
    assert len(page.items[0].content.text) < 20000
    preview = page.items[1].content.text
    assert page.items[1].truncated and len(preview) <= 8192
    assert preview.partition("\n]]>\n</agentflow_context>")[2] == "\n\n# Current request\nKeep this request"
    assert page.status == "unsupported"


def test_history_archive_and_truncated_source(tmp_path: Path, monkeypatch) -> None:
    first = rollout(tmp_path, [message("user", "initial")])
    archived = tmp_path / "archived_sessions" / first.name
    archived.parent.mkdir()
    first.rename(archived)
    reader = codex_agent(tmp_path, monkeypatch)
    page = reader.read_history(HistoryQuery(session_id=SESSION, limit=1))
    assert page.items[0].content.text == "initial"
    assert not page.has_more
    archived.write_text("")
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        reader.read_history(HistoryQuery(session_id=SESSION, cursor=page.next_cursor, limit=1))


def test_history_prefers_active_file_over_archived_copy(tmp_path: Path, monkeypatch) -> None:
    # During archival, both copies may be present; the active source takes priority.
    path = rollout(tmp_path, [message("user", "active")])
    archived = tmp_path / "archived_sessions" / path.name
    archived.parent.mkdir()
    archived.write_text(path.read_text().replace('"active"', '"archived"'))
    page = codex_agent(tmp_path, monkeypatch).read_history(HistoryQuery(session_id=SESSION))
    assert [item.content.text for item in page.items] == ["active"]


@pytest.mark.parametrize("inside_record", [False, True])
def test_history_rejects_cursor_before_metadata_or_inside_record(tmp_path: Path, inside_record: bool, monkeypatch) -> None:
    path = rollout(tmp_path, [message("user", "first")])
    reader = codex_agent(tmp_path, monkeypatch)
    page = reader.read_history(HistoryQuery(session_id=SESSION))
    resumed = HistoryQuery(session_id=SESSION, cursor=page.next_cursor)
    _, identity = resumed.position
    assert identity is not None
    with path.open("rb") as file:
        metadata_size = len(file.readline())
    # A well-formed cursor can still point into metadata or the middle of a JSONL record.
    offset = metadata_size + 1 if inside_record else 0
    cursor = resumed.cursor_at(offset, identity)
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        reader.read_history(HistoryQuery(session_id=SESSION, cursor=cursor))


def test_history_malformed_limits_and_secret_filter(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "private-key-value")
    path = rollout(tmp_path, [message("assistant", "private-key-value Bearer abc123 ghp_testsecret")])
    reader = codex_agent(tmp_path, monkeypatch)
    text = reader.read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=100)).items[0].content.text
    assert "private-key-value" not in text and "abc123" not in text and "ghp_testsecret" not in text
    with path.open("a") as file:
        file.write("invalid-json\n")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        reader.read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=100))
    rollout(tmp_path, [message("user", "x" * 300000)])
    with pytest.raises(ConversationFailure, match="history_limit"):
        reader.read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=100))


def test_history_scan_budget_returns_continuation(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(codex, "MAX_SCAN", 1)
    rollout(tmp_path, [{"type": "turn_context", "payload": {}}, message("user", "later")])
    reader = codex_agent(tmp_path, monkeypatch)
    page = reader.read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=100))
    assert page.items == [] and page.has_more
    page = reader.read_history(HistoryQuery(session_id=SESSION, cursor=page.next_cursor, limit=100))
    assert page.items[0].content.text == "later"


def test_history_refuses_special_files_and_racing_directory_symlink(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "codex"
    path = rollout(root, [])
    path.unlink()
    os.mkfifo(path)
    reader = codex_agent(root, monkeypatch)
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        reader.read_history(HistoryQuery(session_id=SESSION, cursor=None, limit=100))
    # Exercise the open boundary independently: a directory can be swapped after discovery.
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "data").write_text("private")
    (root / "link").symlink_to(outside, target_is_directory=True)
    monkeypatch.setattr(codex.CodexHistory, "_path", lambda *_args: root / "link" / "data")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        reader.read_history(HistoryQuery(session_id=SESSION))


def test_amp_export_keeps_total_deadline_despite_continuous_progress(monkeypatch, tmp_path):
    # A slow export must not consume an unlimited history request budget.
    monkeypatch.setattr("app.worker.execution.amp_agent.AMP_BIN", sys.executable)
    monkeypatch.setattr("app.worker.execution.amp_agent.EXPORT_TIMEOUT", 0.4)
    payload = json.dumps({"id": AMP_SESSION, "messages": []})
    script = ("import os,time\nfor _ in range(14):\n os.write(2,b'progress'); time.sleep(.05)\n"
              f"print({payload!r})")

    run_process = AmpCodingAgent.run_process

    async def export(*args, **kwargs):
        return await run_process(["-c", script], **kwargs)

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    with pytest.raises(ConversationFailure, match="query_timeout"):
        AmpCodingAgent(history_root=tmp_path).read_history(HistoryQuery(session_id=AMP_SESSION))


def test_amp_history_maps_public_blocks_and_invalidates_edited_prefix(monkeypatch, tmp_path) -> None:
    def native(role: str, message_id: str, content: list[dict]) -> dict:
        return {"role": role, "protocolMessageID": message_id,
                "createdAt": "2026-10-21T00:00:00Z", "content": content}

    first = native("assistant", "M-first", [
        {"type": "thinking", "thinking": "private"},
        {"type": "text", "text": "Bearer abc123 private-key-value"},
        {"type": "tool_use", "id": "TU-1", "name": "shell", "input": {"key": "private-key-value"}},
    ])
    second = native("user", "M-second", [
        {"type": "tool_result", "toolUseID": "TU-1", "run": {"result": {"output": "done"}}},
    ])
    # Amp inserts CI/subscription events as user messages; only native metadata identifies them.
    notice = native("user", "M-notice", [{"type": "text", "text": "GitHub update for this thread."}])
    notice["meta"] = {"fromAutomation": True, "automationType": "event"}
    human = native("user", "M-human", notice["content"])
    human["meta"] = {"fromAutomation": False}
    second["meta"] = {"fromAutomation": True}
    reader = AmpCodingAgent(history_root=tmp_path)
    monkeypatch.setenv("AMP_API_KEY", "private-key-value")
    messages = [first, second, notice, human]

    async def export(*args, **kwargs):
        kwargs['stream_stdout'](json.dumps({"id": AMP_SESSION, "messages": messages}).encode())
        return AmpProcessResult(b"", b"", 0)

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    page = reader.read_history(HistoryQuery(session_id=AMP_SESSION, limit=2))
    assert [(item.role, item.kind, item.id) for item in page.items] == [
        ("assistant", "message", f"{AMP_SESSION}:M-first:1"),
        ("assistant", "tool_call", f"{AMP_SESSION}:M-first:2"),
    ]
    assert "private-key-value" not in page.items[0].content.text
    # A native user tool_result is deliberately exposed as the existing tool role.
    next_page = reader.read_history(HistoryQuery(session_id=AMP_SESSION, cursor=page.next_cursor))
    assert [(item.role, item.kind, item.call_id) for item in next_page.items] == [
        ("tool", "tool_result", "TU-1"),
        ("system", "message", None),
        ("user", "message", None),
    ]
    assert next_page.items[1].content.text == next_page.items[2].content.text == notice["content"][0]["text"]

    first["content"][1]["text"] = "changed"
    (tmp_path / f"{AMP_SESSION}.jsonl").unlink()
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        reader.read_history(HistoryQuery(session_id=AMP_SESSION, cursor=page.next_cursor))


def test_amp_history_pages_inside_native_messages_and_bounds_bytes(monkeypatch, tmp_path) -> None:
    # One native message may contain more blocks than a page: the cursor must advance.
    reader = AmpCodingAgent(history_root=tmp_path)
    message = {"role": "assistant", "protocolMessageID": "M-many", "content": [
        {"type": "text", "text": "字" * 8192} for _ in range(50)
    ]}

    async def export(*args, **kwargs):
        kwargs['stream_stdout'](json.dumps({"id": AMP_SESSION, "messages": [message]}, ensure_ascii=False).encode())
        return AmpProcessResult(b"", b"", 0)

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    first = reader.read_history(HistoryQuery(session_id=AMP_SESSION, limit=1))
    assert len(first.items) == 1 and first.has_more
    rest = reader.read_history(HistoryQuery(session_id=AMP_SESSION, cursor=first.next_cursor))
    assert rest.items[0].id == f"{AMP_SESSION}:M-many:1" and rest.has_more
    assert len(rest.model_dump_json().encode()) < 262144


def test_amp_history_redacts_other_clients_access_tokens(monkeypatch, tmp_path) -> None:
    # External continuation can introduce a credential absent from this worker's environment.
    monkeypatch.delenv("AMP_API_KEY", raising=False)
    token = "sgamp_external-client_123456789"
    # Native tool payloads become JSON strings before entering the public history cache.
    payload = {f"line\n{token}": [f"line\t{token}", {"output": f"line\r{token}"}],
               "encoded": json.dumps({"output": f"line\n{token}"}), "unicode": "\ud800",
               "path": "task-abcdefghijklmnop", "count": 2, "ok": True}
    redacted = {"line\n[REDACTED]": ["line\t[REDACTED]", {"output": "line\r[REDACTED]"}],
                "encoded": json.dumps({"output": "line\n[REDACTED]"}), "unicode": "\ud800",
                "path": "task-abcdefghijklmnop", "count": 2, "ok": True}
    message = {"role": "assistant", "protocolMessageID": "M-token", "content": [
        {"type": "text", "text": f"line\n{token}"},
        {"type": "tool_use", "id": "TU-token", "name": "shell", "input": payload},
        {"type": "tool_result", "toolUseID": "TU-token", "run": {"result": payload}},
    ]}

    async def export(*args, **kwargs):
        kwargs['stream_stdout'](json.dumps({"id": AMP_SESSION, "messages": [message]}).encode())
        return AmpProcessResult(b"", b"", 0)

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    reader = AmpCodingAgent(history_root=tmp_path)
    for _ in range(2):
        page = reader.read_history(HistoryQuery(session_id=AMP_SESSION))
        assert len(page.items) == 3
        assert token not in page.model_dump_json()
        assert page.items[0].content.text == "line\n[REDACTED]"
        assert page.items[1].content.arguments is not None
        assert json.loads(page.items[1].content.arguments) == redacted
        assert json.loads(page.items[2].content.text) == redacted
