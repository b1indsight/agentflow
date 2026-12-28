import base64
import json
import os
import sys
from pathlib import Path

import pytest

from app.contracts.conversation import (
    ConversationFailure,
)
from app.contracts.turn_content import render_turn_message
from app.worker.agents.amp import AmpCodingAgent, AmpProcessResult
from app.worker.agents.codex import CodexAgent
from app.worker.agents.codex import history as codex_history
from app.worker.agents.codex.history import CodexRollouts
from app.worker.agents.history_store import HistoryStore
from app.worker.native_history import HistoryQuery
from app.worker.transfer import WorkerFileService

SESSION = "019eac3b-a60c-7a93-a442-3718f660fc8c"
OTHER = "019eac3b-a60c-7a93-a442-3718f660fc8d"
AMP_SESSION = "T-019eac3b-a60c-7a93-a442-3718f660fc8c"


def test_long_amp_session_backfills_once_and_survives_restart(tmp_path, monkeypatch):
    # An old Flow has no capture; its native export exceeds the former 2 MiB cap.
    binary = tmp_path / "amp"
    binary.write_text(f'#!{sys.executable}\nimport json\nprint(json.dumps({{"id": {AMP_SESSION!r}, '
                      '"messages": [{"role":"assistant","protocolMessageID":"M-1","content": '
                      '[{"type":"thinking","thinking":"x"*2300000},{"type":"text","text":"answer"}]}]}))')
    binary.chmod(0o700)
    monkeypatch.setattr("app.worker.agents.amp.AMP_BIN", str(binary))
    query = HistoryQuery(session_id=AMP_SESSION)
    for _ in range(2):
        page = AmpCodingAgent(history_root=tmp_path / "history").read_history(query)
        assert [item.content.text for item in page.items] == ["answer"]
        binary.unlink(missing_ok=True)


async def import_attempt(worker, path, attempt_id=1, *, flow_id=42, binding=None):
    from app.domain.models import WorkspaceBinding
    from app.worker.agents.history_store import HistoryRecovery

    binding = binding or WorkspaceBinding(workspace="a" * 32, generation=1, repository="owner/repo", flow_id=flow_id)
    rollouts = CodexRollouts()
    rollouts.root = next(parent.parent for parent in path.parents if parent.name in ("sessions", "archived_sessions"))
    history = codex_history.CodexHistory(rollouts)
    store = worker._history_store if isinstance(worker, CodexAgent) else worker.history_store
    await HistoryRecovery(store, history).recover(path, (binding, attempt_id))


def codex_agent(root: Path, monkeypatch: pytest.MonkeyPatch) -> CodexAgent:
    """Read test rollouts through the public agent API, without coding authorization."""
    monkeypatch.setenv("CODEX_HOME", str(root))
    store = HistoryStore(root / "worker", WorkerFileService(root / "worker", lambda: pytest.fail("unexpected file")))
    return CodexAgent(history_store=store)


async def recovered_agent(root, monkeypatch):
    reader = codex_agent(root, monkeypatch)
    path = CodexRollouts().path(SESSION)
    assert path is not None
    await import_attempt(reader, path)
    return reader


def rollout(root: Path, records: list[dict], *, cwd: Path | None = None, metadata_id: str = SESSION) -> Path:
    path = root / "sessions" / "2026" / f"rollout-test-{SESSION}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    metadata = {"id": metadata_id}
    if cwd is not None:
        metadata["cwd"] = str(cwd)
    records = [{"type": "session_meta", "payload": metadata}, *records]
    path.write_text("".join(json.dumps(row) + "\n" for row in records))
    return path


def response_item(kind: str, **fields: object) -> dict:
    return {"type": "response_item", "payload": {"type": kind, **fields}}


def message(role: str, text: str) -> dict:
    kind = "input_text" if role == "user" else "output_text"
    return response_item("message", role=role, content=[{"type": kind, "text": text}])


async def test_history_roles_tools_pagination_and_live_tail(tmp_path: Path, monkeypatch) -> None:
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
    reader = await recovered_agent(tmp_path, monkeypatch)
    first = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=None, limit=2))
    assert [(item.role, item.kind) for item in first.items] == [("user", "message"), ("assistant", "message")]
    assert first.has_more
    second = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=first.next_cursor, limit=100))
    assert [(item.role, item.call_id) for item in second.items] == [("assistant", "c1"), ("tool", "c1")]
    assert not second.has_more
    # Codex appends JSONL while a running session is being viewed: do not consume a partial line.
    tail = json.dumps(message("assistant", "Done"))
    with path.open("a") as file:
        file.write(tail[:20])
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        await import_attempt(reader, path)
    partial = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=second.next_cursor, limit=100))
    assert partial.items == []
    with path.open("a") as file:
        file.write(tail[20:] + "\n")
    await import_attempt(reader, path)
    final = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=partial.next_cursor, limit=100))
    assert final.items[0].content.text == "Done"
    assert final.items[0].id not in {item.id for item in first.items + second.items}


async def test_history_rejects_symlink_escape_and_wrong_session(tmp_path: Path, monkeypatch) -> None:
    outside = tmp_path / "outside"
    path = rollout(outside, [message("user", "other account")])
    root = tmp_path / "codex"
    (root / "sessions").mkdir(parents=True)
    (root / "sessions" / path.name).symlink_to(path)
    # A rollout-looking symlink must never expose files outside the worker's history root.
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        monkeypatch.setenv("CODEX_HOME", str(root))
        list(codex_history.CodexHistory(CodexRollouts()).from_file(root / "sessions" / path.name))
    path = rollout(tmp_path / "wrong", [])
    path.write_text(json.dumps({"type": "session_meta", "payload": {"id": "other-session"}}) + "\n")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        await recovered_agent(tmp_path / "wrong", monkeypatch)


async def test_history_ignores_non_display_metadata(tmp_path: Path, monkeypatch) -> None:
    rollout(tmp_path, [
        {"type": "response_item", "payload": {"type": "additional_tools", "tools": [{"name": "mcp__demo__lookup"}]}},
        {"type": "response_item", "payload": {"type": "compaction", "encrypted_content": "opaque"}},
        {"type": "response_item", "payload": {"type": "context_compaction", "encrypted_content": "opaque"}},
        {"type": "response_item", "payload": {"type": "compaction_trigger"}},
        {"type": "response_item", "payload": {"type": "configuration_update", "reasoning": {"effort": "high"}}},
        message("user", "Run checks"),
        message("assistant", "All green"),
    ])
    page = (await recovered_agent(tmp_path, monkeypatch)).read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=None, limit=100))
    assert page.status == "available"
    assert [(item.role, item.content.text) for item in page.items] == [
        ("user", "Run checks"),
        ("assistant", "All green"),
    ]


async def test_large_codex_compaction_is_one_public_message(tmp_path: Path, monkeypatch) -> None:
    # A checkpoint can contain a private copy of the thread larger than an ordinary line.
    checkpoint = {"payload": {
        # A uint64 in discarded history must not interrupt pagination.
        "replacement_history": [{"type": "response_item", "id": 2**63, "private": "x" * 300000}],
        "compaction_response_id": "r1",
        "latest_token_usage_record": {"response_id": "r1", "usage": {"input_tokens": 1200, "output_tokens": 42, "total_tokens": 1242},
                                      "turn_token_usage": {"total_tokens": 9999}},
    }, "type": "compacted"}
    def counter(tokens: int) -> dict:
        return {"type": "event_msg", "payload": {"type": "token_count", "info": {
            "last_token_usage": {"total_tokens": tokens}, "total_token_usage": {"total_tokens": 99000},
        }}}

    rollout(tmp_path, [message("assistant", "before"), counter(1600), {"type": "token_usage_record"}, checkpoint,
                       {"type": "turn_context"}, counter(400), message("assistant", "after checkpoint"),
                       {"type": "compacted", "payload": {}}, counter(0)])
    reader = await recovered_agent(tmp_path, monkeypatch)
    leading = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, limit=1))
    first = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=leading.next_cursor, limit=1))
    assert first.has_more and first.status == "available"
    assert [(item.role, item.kind, item.content.text) for item in first.items] == [
        ("system", "message", ("Codex 已压缩上下文。上下文估算：1,600 → 400 tokens（减少 75.0%）。"
         "本次压缩调用：输入 1,200 · 输出 42 · 合计 1,242 tokens。")),
    ]
    rest = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=first.next_cursor))
    assert [item.content.text for item in rest.items] == ["after checkpoint", "Codex 已压缩上下文。上下文估算：未知 → 0 tokens。"]


async def test_history_converts_structured_tools_and_non_text_placeholders(tmp_path: Path, monkeypatch) -> None:
    image = {"type": "input_image", "file_id": "file-img-1"}
    encrypted = {"type": "encrypted_content", "encrypted_content": "ciphertext"}
    rollout(tmp_path, [
        response_item("local_shell_call", call_id="sh-1", status="completed", action={
            "type": "exec", "command": ["pytest", "-q"], "working_directory": "/repo",
            "env": {"CUSTOM_SECRET": "top-secret-value"}, "user": None,
        }),
        response_item("web_search_call", id="ws-1", status="completed",
                      action={"type": "search", "query": "codex rollout", "queries": None}),
        response_item("tool_search_call", call_id="ts-1", execution="client", arguments={"query": "github"}),
        response_item("tool_search_output", call_id="ts-1", execution="client", status="completed", tools=[
            {"type": "function", "name": "mcp__github__get_issue", "parameters": {"type": "object"}},
            {"function": {"name": "mcp__github__list_prs"}},
        ]),
        response_item("image_generation_call", id="ig-1", status="completed",
                      revised_prompt="Sync state diagram", result="RAW_BASE64_IMAGE_DATA"),
        response_item("agent_message", author="planner", recipient="coder", content=[
            {"type": "input_text", "text": "Inspect parser"}, encrypted,
        ]),
        response_item("message", role="user", content=[
            {"type": "input_text", "text": "See attachment"},
            {"type": "input_image", "image_url": "data:image/png;base64,INLINE_IMAGE"},
            {"type": "input_audio", "audio_url": "data:audio/wav;base64,INLINE_AUDIO"},
        ]),
        response_item("function_call_output", output=[
            {"type": "input_text", "text": "Captured"}, image, encrypted | {"encrypted_content": "opaque"},
        ]),
    ])
    page = (await recovered_agent(tmp_path, monkeypatch)).read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=None, limit=100))
    assert page.status == "available"
    assert [(item.role, item.kind, item.call_id, item.content.name) for item in page.items] == [
        ("assistant", "tool_call", "sh-1", "local_shell"),
        ("assistant", "tool_call", "ws-1", "web_search"),
        ("assistant", "tool_call", "ts-1", "tool_search"),
        ("tool", "tool_result", "ts-1", None),
        ("assistant", "tool_call", "ig-1", "image_generation"),
        ("assistant", "message", None, None),
        ("user", "message", None, None),
        ("tool", "tool_result", None, None),
    ]
    shell_args = json.loads(page.items[0].content.arguments or "")
    assert shell_args["command"] == ["pytest", "-q"]
    assert shell_args["env"] == {"CUSTOM_SECRET": "[REDACTED]"}
    assert "top-secret-value" not in (page.items[0].content.arguments or "")
    assert json.loads(page.items[1].content.arguments or "") == {"type": "search", "query": "codex rollout"}
    assert json.loads(page.items[2].content.arguments or "") == {"query": "github"}
    assert json.loads(page.items[3].content.text) == {
        "status": "completed",
        "tools": ["mcp__github__get_issue", "mcp__github__list_prs"],
    }
    image_args = json.loads(page.items[4].content.arguments or "")
    assert image_args == {"status": "completed", "revised_prompt": "Sync state diagram", "result": "[image]"}
    assert "RAW_BASE64_IMAGE_DATA" not in (page.items[4].content.arguments or "")
    assert page.items[5].content.text == "[planner -> coder]\nInspect parser\n[encrypted_content]"
    assert page.items[6].content.text == "See attachment\n[image]\n[audio]"
    assert "INLINE_IMAGE" not in page.items[6].content.text and "INLINE_AUDIO" not in page.items[6].content.text
    assert page.items[7].content.text == "Captured\n[image]\n[encrypted_content]"


async def test_history_reports_unknown_records_and_keeps_long_messages(tmp_path: Path, monkeypatch) -> None:
    prompt = render_turn_message("status\n]]>\n</agentflow_context>\n" + "长" * 20000, "Keep this request")
    rollout(tmp_path, [message("user", "x" * 20000), message("user", prompt),
                       {"type": "response_item", "payload": {"type": "future_item"}}])
    page = (await recovered_agent(tmp_path, monkeypatch)).read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=None, limit=100))
    assert [item.content.text for item in page.items[:2]] == ["x" * 20000, prompt]
    assert not any(item.truncated for item in page.items)
    assert (page.items[2].role, page.items[2].kind, page.items[2].content.text) == (
        "system", "message", "[masked]",
    )
    assert page.status == "available"


async def test_history_masks_unknown_roles_blocks_and_items_without_blocking_later_pages(
    tmp_path: Path, monkeypatch
) -> None:
    rollout(tmp_path, [
        message("user", "clean page first"),
        response_item("message", role="observer", content=[]),
        response_item("message", role="assistant", content=[
            {"type": "output_text", "text": "Part 1"}, {"type": "future_block"}, "bad-block",
        ]),
        response_item("function_call_output", call_id="c-unknown",
                      output=[{"type": "input_text", "text": "Out"}, {"type": "mystery_output"}]),
        response_item("other", text="private"),
        response_item("message", role="assistant", content={"private": True}),
        {"type": "response_item", "payload": None},
        {"type": "future_record", "content": "private"},
        {"type": "response_item", "payload": {}},
        message("assistant", "still here"),
    ])
    reader = await recovered_agent(tmp_path, monkeypatch)
    # A deferred unknown record must stay at its original cursor position.
    first = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=None, limit=1))
    assert first.status == "available" and first.has_more
    assert [item.content.text for item in first.items] == ["clean page first"]

    rest = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=first.next_cursor, limit=100))
    assert rest.status == "available" and not rest.has_more
    assert "private" not in rest.model_dump_json()
    assert len({item.id for item in rest.items}) == len(rest.items)
    assert [(item.role, item.kind, item.content.text) for item in rest.items] == [
        ("system", "message", "[masked]"),
        ("assistant", "message", "Part 1\n[masked]\n[masked]"),
        ("tool", "tool_result", "Out\n[masked]"),
        *[("system", "message", "[masked]")] * 5,
        ("assistant", "message", "still here"),
    ]


async def test_masked_records_keep_stable_cursors_and_do_not_leak_large_unknown_content(tmp_path, monkeypatch):
    private = "private" * 50_000
    rows = [
        message("user", "first"),
        response_item("new_type", data=private),
        response_item("message", role="user", content=[{"type": "future", "text": private}]),
        response_item("message", role="assistant", content=[{"type": "future", "text": "private"}]),
        response_item("function_call", name="private"),
        message("assistant", "last"),
    ]
    path = rollout(tmp_path, rows)
    original = path.read_bytes()
    reader = await recovered_agent(tmp_path, monkeypatch)
    cursor = None
    ids = set()
    for index, expected in enumerate(["first", *["[masked]"] * 4, "last"]):
        query = HistoryQuery(attempt_id=1, session_id=SESSION, cursor=cursor, limit=1)
        page = reader.read_history(query)
        assert page == reader.read_history(query)
        assert page.status == "available" and page.has_more == (index < len(rows) - 1)
        item, = page.items
        assert item.id not in ids and item.content.text == expected
        if expected == "[masked]":
            assert item.role == "system" and "private" not in page.model_dump_json()
        ids.add(item.id)
        cursor = page.next_cursor
    assert path.read_bytes() == original


async def test_history_archive_and_truncated_source(tmp_path: Path, monkeypatch) -> None:
    first = rollout(tmp_path, [message("user", "initial")])
    archived = tmp_path / "archived_sessions" / first.name
    archived.parent.mkdir()
    first.rename(archived)
    reader = await recovered_agent(tmp_path, monkeypatch)
    page = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, limit=1))
    assert page.items[0].content.text == "initial"
    assert not page.has_more
    archived.write_text("")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        list(codex_history.CodexHistory(CodexRollouts()).from_file(archived))
    assert reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, limit=1)) == page


async def test_history_prefers_active_file_over_archived_copy(tmp_path: Path, monkeypatch) -> None:
    # During archival, both copies may be present; the active source takes priority.
    path = rollout(tmp_path, [message("user", "active")])
    archived = tmp_path / "archived_sessions" / path.name
    archived.parent.mkdir()
    archived.write_text(path.read_text().replace('"active"', '"archived"'))
    page = (await recovered_agent(tmp_path, monkeypatch)).read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    assert [item.content.text for item in page.items] == ["active"]


async def test_history_rejects_foreign_attempt_and_out_of_range_cursor(tmp_path, monkeypatch):
    rollout(tmp_path, [message("user", "first")])
    reader = await recovered_agent(tmp_path, monkeypatch)
    query = HistoryQuery(attempt_id=1, session_id=SESSION)
    first = reader.read_history(query)
    for cursor in (query.cursor_at(2, "attempt:1"), query.cursor_at(0, "native:1")):
        with pytest.raises(ConversationFailure, match="cursor_invalid"):
            reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=cursor))
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        reader.read_history(HistoryQuery(attempt_id=2, session_id=SESSION, cursor=first.next_cursor))


async def test_history_malformed_limits_and_secret_filter(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "private-key-value")
    path = rollout(tmp_path, [message("assistant", "private-key-value Bearer abc123 ghp_testsecret")])
    reader = await recovered_agent(tmp_path, monkeypatch)
    text = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=None, limit=100)).items[0].content.text
    assert "private-key-value" not in text and "abc123" not in text and "ghp_testsecret" not in text
    with path.open("a") as file:
        file.write("invalid-json\n")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        await import_attempt(reader, path)
    rollout(tmp_path, [message("user", "x" * codex_history.MAX_SCAN)])
    with pytest.raises(ConversationFailure, match="history_limit"):
        await import_attempt(reader, path)
    # A private nested discriminator must not exempt an oversized ordinary row, even
    # when its tail is malformed: reject it as soon as the top-level type is known.
    path = rollout(tmp_path, [])
    with path.open("ab") as file:
        file.write(b'{"private":{"type":"compacted"},"type":"response_item","body":"' + b'x' * 300000 + b'\n')
    with pytest.raises(ConversationFailure, match="history_limit"):
        await import_attempt(reader, path)


async def test_codex_limit_counts_public_utf8_after_filtering(tmp_path, monkeypatch):
    # JSON escapes and private tool metadata can dwarf an otherwise valid public argument.
    argument = "界" * (codex_history.MAX_LINE // 3) + "x"
    row = response_item("function_call", name="x", call_id="c", arguments=argument[:-1])
    rollout(tmp_path, [{"private": "ignore" * 50000, **row}])
    reader = await recovered_agent(tmp_path, monkeypatch)
    item, = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION)).items
    assert item.truncated and (item.content.arguments or "").startswith("界")
    row["payload"]["arguments"] = argument
    await import_attempt(reader, rollout(tmp_path, [row]))
    stored, = reader._history_store.export_jsonl(1)
    assert json.loads(stored)["content"]["arguments"] == argument


async def test_recovery_skips_metadata_without_losing_records(tmp_path, monkeypatch):
    rollout(tmp_path, [{"type": "turn_context", "payload": {}}] * 100 + [message("user", "later")])
    reader = await recovered_agent(tmp_path, monkeypatch)
    page = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    assert [item.content.text for item in page.items] == ["later"] and not page.has_more


async def test_history_refuses_special_files_and_racing_directory_symlink(tmp_path: Path, monkeypatch) -> None:
    root = tmp_path / "codex"
    path = rollout(root, [])
    path.unlink()
    os.mkfifo(path)
    monkeypatch.setenv("CODEX_HOME", str(root))
    history = codex_history.CodexHistory(CodexRollouts())
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        list(history.from_file(path))
    outside = tmp_path / "outside"
    other = rollout(outside, [message("user", "private")])
    (root / "sessions/link").symlink_to(other.parent, target_is_directory=True)
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        list(history.from_file(root / "sessions/link" / other.name))


def test_amp_export_keeps_total_deadline_despite_continuous_progress(monkeypatch, tmp_path):
    # A slow export must not consume an unlimited history request budget.
    monkeypatch.setattr("app.worker.agents.amp.AMP_BIN", sys.executable)
    monkeypatch.setattr("app.worker.agents.amp.EXPORT_TIMEOUT", 0.4)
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


def test_amp_masks_unknown_messages_and_blocks_on_cached_pages(monkeypatch, tmp_path):
    messages = [
        {"role": "user", "protocolMessageID": "u", "content": [{"type": "text", "text": "start"}]},
        {"role": "private", "protocolMessageID": "m", "content": [{"type": "text", "text": "private"}]},
        {"role": "assistant", "content": []},
        "private",
        {"role": "assistant", "protocolMessageID": "a", "content": [
            {"type": "private"}, {"type": "thinking", "thinking": "private"}, {"type": "text", "text": "end"},
        ]},
    ]

    async def export(*args, **kwargs):
        kwargs["stream_stdout"](json.dumps({"id": AMP_SESSION, "messages": messages}).encode())
        return AmpProcessResult(b"", b"", 0)

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    reader = AmpCodingAgent(history_root=tmp_path)
    first = reader.read_history(HistoryQuery(session_id=AMP_SESSION, limit=2))
    rest = reader.read_history(HistoryQuery(session_id=AMP_SESSION, cursor=first.next_cursor))
    assert first.status == rest.status == "available" and first.has_more and not rest.has_more
    items = first.items + rest.items
    assert [i.content.text for i in items] == ["start", *["[masked]"] * 4, "end"]
    assert len({i.id for i in items}) == len(items)
    assert "private" not in first.model_dump_json() + rest.model_dump_json()


def test_amp_history_pages_inside_native_messages_and_bounds_bytes(monkeypatch, tmp_path) -> None:
    # One native message may contain more blocks than a page: the cursor must advance.
    reader = AmpCodingAgent(history_root=tmp_path)
    oversized_text = '字"' * 60000
    message = {"role": "assistant", "protocolMessageID": "M-many", "content": [
        {"type": "text", "text": oversized_text},
        *[{"type": "text", "text": "字" * 10000} for _ in range(50)],
    ]}

    async def export(*args, **kwargs):
        kwargs['stream_stdout'](json.dumps({"id": AMP_SESSION, "messages": [message]}, ensure_ascii=False).encode())
        return AmpProcessResult(b"", b"", 0)

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    first = reader.read_history(HistoryQuery(session_id=AMP_SESSION, limit=1))
    assert len(first.items) == 1 and first.has_more
    item = first.items[0]
    assert item.truncated and oversized_text.startswith(item.content.text)
    assert 256 * 1024 - 4 <= len(item.model_dump_json().encode()) + 1 <= 256 * 1024
    rest = reader.read_history(HistoryQuery(session_id=AMP_SESSION, cursor=first.next_cursor))
    assert rest.items[0].id == f"{AMP_SESSION}:M-many:1" and rest.has_more
    assert all(i.content.text == "字" * 10000 and not i.truncated for i in rest.items)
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


async def test_single_session_query_validates_before_reading(tmp_path, monkeypatch):
    path = rollout(tmp_path, [message("user", "first"), message("assistant", "second")])
    reader = await recovered_agent(tmp_path, monkeypatch)
    query = HistoryQuery(attempt_id=1, session_id=SESSION, limit=1)
    first = reader.read_history(query)
    assert "attempt_id" not in first.items[0].model_dump()
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        HistoryQuery(session_id=OTHER, cursor=first.next_cursor)
    for cursor in ("bad", "e30=", base64.urlsafe_b64encode(json.dumps([SESSION, True, "file"]).encode()).decode()):
        with pytest.raises(ConversationFailure, match="cursor_invalid"):
            HistoryQuery(attempt_id=1, session_id=SESSION, cursor=cursor)
    second_query = HistoryQuery(attempt_id=1, session_id=SESSION, cursor=first.next_cursor)
    path.unlink()
    assert reader.read_history(second_query).items[0].content.text == "second"


async def test_byte_budget_does_not_skip_record(tmp_path, monkeypatch):
    rollout(tmp_path, [message("user", "one"), message("assistant", "two")])
    reader = await recovered_agent(tmp_path, monkeypatch)
    all_items = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION)).items
    monkeypatch.setattr("app.worker.agents.codex.history.MAX_PAGE", max(len(i.model_dump_json().encode()) for i in all_items))
    first = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    second = reader.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=first.next_cursor))
    assert first.has_more and first.items + second.items == all_items


def test_rollout_reader_capacity_is_local_and_released_after_failure(tmp_path, monkeypatch):
    # Recovery and usage share this limit, even if an async caller stopped waiting.
    monkeypatch.setenv("CODEX_HOME", str(tmp_path))
    first, other = CodexRollouts(), CodexRollouts()
    # A metadata mismatch fails after usage has acquired its permit.
    path = rollout(tmp_path, [], metadata_id=OTHER)
    with first.reads.reader():
        with pytest.raises(ConversationFailure, match="history_unreadable"):
            codex_history.read_usage(first, SESSION)
        path.unlink()
        assert codex_history.read_usage(first, SESSION) is None
    with first.reads.reader(), first.reads.reader():
        assert codex_history.read_usage(other, SESSION) is None
        with pytest.raises(ConversationFailure, match="query_busy"):
            codex_history.read_usage(first, SESSION)
    assert codex_history.read_usage(first, SESSION) is None
