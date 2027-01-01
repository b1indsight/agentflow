"""Antigravity CLI compact transcript fixtures for live and existing conversations."""

import json
import sqlite3
from pathlib import Path

import pytest

from app.contracts.conversation import ConversationFailure
from app.contracts.conversation import HistoryQuery as AttemptQuery
from app.contracts.files import FileFailure
from app.worker.agents.agy import history as agy_history
from app.worker.native_history import HistoryQuery
from app.worker.runtime import WorkerRuntime
from app.worker.state.sessions import bind_session
from tests.worker_fixtures import worker_settings

UUID = "055a398f-db14-4c5f-abbb-1bf03f8120a7"
SESSION = f"agy-{UUID}"


@pytest.fixture
def transcript(tmp_path, monkeypatch):
    monkeypatch.delenv("ANTIGRAVITY_APP_DATA_DIR", raising=False)
    monkeypatch.setenv("ANTIGRAVITY_GEMINI_DIR", str(tmp_path))
    path = tmp_path / "antigravity-cli" / "brain" / UUID / ".system_generated/logs/transcript.jsonl"
    path.parent.mkdir(parents=True)
    return path


def page(cursor=None, limit=100):
    return agy_history.read_agy_history(HistoryQuery(session_id=SESSION, cursor=cursor, limit=limit))


def test_coding_reply_unwraps_only_assistant_results(transcript):
    text = "已完成 [报告](report.md)"
    raw = json.dumps({"summary": text, "addressed": [], "deferred": [], "finish": {"message": text}})
    ordinary = json.dumps({"summary": text})
    transcript.write_text("".join(json.dumps({"type": kind, "content": body}) + "\n" for kind, body in [
        ("USER_INPUT", raw), ("PLANNER_RESPONSE", ordinary), ("PLANNER_RESPONSE", raw),
    ]))
    assert [item.content.text for item in page().items] == [raw, ordinary, text]


@pytest.mark.parametrize("compact", [False, True])
def test_finish_summary_is_also_an_assistant_message(transcript, compact):
    # agy can finish a turn without emitting a separate assistant reply.
    summary = '原因：\n保留 "old_view"。'
    args = {"summary": json.dumps(summary) if compact else summary}
    row = {"type": "PLANNER_RESPONSE", "tool_calls": [{"name": "finish", "args": args}]}
    path = transcript if compact else transcript.with_name("transcript_full.jsonl")
    path.write_text(json.dumps(row) + "\n")
    first = page(limit=1)
    assert first.items[0].content.name == "finish" and first.has_more
    offset, anchor = HistoryQuery(session_id=SESSION, cursor=first.next_cursor).position
    assert offset == 0 and anchor.endswith(":1")
    second = page(first.next_cursor, limit=1)
    assert not second.has_more
    reply, = second.items
    assert (reply.role, reply.kind, reply.content.text) == ("assistant", "message", summary)
    offset, anchor = HistoryQuery(session_id=SESSION, cursor=second.next_cursor).position
    assert offset == path.stat().st_size and anchor.endswith(":0")

    # The next turn can start writing after we consumed the final part of the planner step.
    with path.open("ab") as writer:
        writer.write(b'{"type":"USER_INPUT","content":"next"}')
        writer.flush()
        waiting = page(second.next_cursor)
        assert not waiting.items and not waiting.has_more and waiting.next_cursor == second.next_cursor
        writer.write(b"\n")
    resumed = page(waiting.next_cursor)
    assert [item.content.text for item in resumed.items] == ["next"]
    assert not resumed.has_more and not page(resumed.next_cursor).items


@pytest.mark.parametrize("compact", [False, True])
def test_null_finish_summary_has_no_reply(transcript, compact):
    # JSON null and the literal string "null" are different tool arguments.
    path = transcript if compact else transcript.with_name("transcript_full.jsonl")
    with path.open("w") as file:
        for value in (None, "null"):
            args = {"summary": json.dumps(value) if compact else value}
            call = {"name": "finish", "args": args}
            file.write(json.dumps({"type": "PLANNER_RESPONSE", "tool_calls": [call]}) + "\n")
    assert [(i.kind, i.content.text) for i in page().items] == [
        ("tool_call", ""), ("tool_call", ""), ("message", "null"),
    ]


def test_full_transcript_preferred_over_clipped_preview(transcript):
    row = {"type": "PLANNER_RESPONSE", "content": "complete answer"}
    transcript.write_text(json.dumps(dict(row, content="<truncated 15 bytes>", truncated_fields=["content"])) + "\n")
    transcript.with_name("transcript_full.jsonl").write_text(json.dumps(row) + "\n")
    item, = page().items
    assert item.content.text == "complete answer" and not item.truncated


def test_page_through_public_messages_and_parallel_calls(transcript, monkeypatch):
    # One planner step can produce several display items spanning page boundaries.
    monkeypatch.setenv("GEMINI_API_KEY", "private-token")
    rows = [
        {"type": "CONVERSATION_HISTORY", "source": "SYSTEM", "content": "hidden summary"},
        {"type": "USER_INPUT", "source": "USER_EXPLICIT",
         "content": "<USER_REQUEST>Check it</USER_REQUEST>\n<ADDITIONAL_METADATA>hidden</ADDITIONAL_METADATA>"},
        {"type": "PLANNER_RESPONSE", "source": "MODEL", "step_index": 2, "thinking": "hidden reasoning",
         "content": "Checking", "created_at": "2026-11-29T12:00:00Z", "tool_calls": [
             {"name": "run_command", "args": {"cmd": "use private-token"}},
             {"name": "view_file", "args": {"path": "README.md"}},
         ]},
        {"type": "RUN_COMMAND", "source": "MODEL", "step_index": 3, "content": "output",
         "truncated_fields": ["content"]},
        {"type": "GENERIC", "source": "MODEL", "step_index": 4, "status": "ERROR", "error": "file missing"},
    ]
    transcript.write_text("".join(json.dumps(row) + "\n" for row in rows))
    complete = page()
    assert [(i.role, i.kind) for i in complete.items] == [
        ("user", "message"), ("assistant", "message"), ("assistant", "tool_call"), ("assistant", "tool_call"),
        ("tool", "tool_result"), ("tool", "tool_result"),
    ]
    user, assistant, cmd, view, output, error = complete.items
    assert user.content.text == "Check it"
    assert assistant.timestamp == "2026-11-29T12:00:00Z"
    assert cmd.content.name == "run_command" and json.loads(cmd.content.arguments) == {"cmd": "use [REDACTED]"}
    assert cmd.call_id == output.call_id and view.call_id == error.call_id and cmd.call_id != view.call_id
    assert output.truncated and error.content.text == "file missing"
    assert "hidden" not in complete.model_dump_json()
    cursor = None
    for index, item in enumerate(complete.items):
        segment = page(cursor, limit=1)
        assert segment.items == [item] and segment.has_more == (index < len(complete.items) - 1)
        cursor = segment.next_cursor
    assert not page(cursor).items


def test_cursor_survives_append_and_rejects_replacement(transcript):
    # A resume can start writing before its last line becomes readable.
    assert page().status == "not_found"
    transcript.write_bytes(b'{"type":"USER_INPUT","content":"first"}\n{"type":"PLANNER_RESPONSE"')
    first = page()
    assert not first.has_more and len(first.items) == 1
    with transcript.open("ab") as writer:
        writer.write(b',"content":"second"}\n')
    assert [i.content.text for i in page(first.next_cursor).items] == ["second"]
    transcript.rename(transcript.with_suffix(".old"))
    transcript.write_bytes(transcript.with_suffix(".old").read_bytes())
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        page(first.next_cursor)


def test_edit_to_partly_consumed_step_invalidates_cursor(transcript):
    row = {"type": "PLANNER_RESPONSE", "content": "answer", "tool_calls": [{"name": "view_file"}]}
    transcript.write_text(json.dumps(row) + "\n")
    first = page(limit=1)
    assert first.has_more
    transcript.write_text(json.dumps(dict(row, content="edited")) + "\n")
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        page(first.next_cursor)


def test_rejects_symlinks_and_invalid_or_oversized_records(transcript, tmp_path):
    # A worker with access to other files must stay within this session's log.
    outside = tmp_path / "other.jsonl"
    outside.write_text('{"type":"USER_INPUT","content":"another session"}\n')
    transcript.symlink_to(outside)
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        page()
    transcript.unlink()
    transcript.write_text("invalid json\n")
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        page()
    transcript.write_bytes(b"x" * (agy_history.MAX_LINE + 1))
    with pytest.raises(ConversationFailure, match="history_limit"):
        page()


def test_scan_budget_advances_past_unknown_steps(transcript, monkeypatch):
    # Polling a new CLI's unrecognized step must neither expose its payload nor hide later replies.
    unknown = b'{"source":"MODEL","type":"NEW_STEP","content":"private"}\n'
    transcript.write_bytes(unknown + b'{"type":"PLANNER_RESPONSE","content":"done"}\n')
    monkeypatch.setattr(agy_history, "MAX_SCAN", len(unknown))
    first = page()
    assert first.status == "available" and first.has_more
    assert [(i.role, i.content.text) for i in first.items] == [("system", "[masked]")]
    assert "private" not in first.model_dump_json()
    second = page(first.next_cursor)
    assert [i.content.text for i in second.items] == ["done"] and not second.has_more


def test_unknown_step_and_call_do_not_hide_known_siblings(transcript):
    rows = [None, {"type": "PLANNER_RESPONSE", "content": "start", "tool_calls": [
        {"private": True}, {"name": "view_file", "args": {}},
    ]}, {"type": "PLANNER_RESPONSE", "content": "done"}]
    transcript.write_text("".join(json.dumps(row) + "\n" for row in rows))
    first = page(limit=3)
    assert [i.content.text for i in first.items] == ["[masked]", "start", "[masked]"]
    second = page(first.next_cursor)
    call, reply = second.items
    assert call.content.name == "view_file" and reply.content.text == "done"
    assert not second.has_more


async def test_register_and_read_links_from_primary_workspace(tmp_path, monkeypatch):
    # agy saves --add-dir MCP and image directories after the checkout. A history link
    # must still open the checkout file after a worker restart or a newer conversation.
    monkeypatch.setenv("ANTIGRAVITY_APP_DATA_DIR", str(tmp_path))
    checkout = tmp_path / "project with spaces"
    checkout.mkdir()
    (checkout / "report").write_text("report")
    (tmp_path / "report").write_text("unrelated")
    (checkout / "escape").symlink_to(tmp_path / "report")
    with sqlite3.connect(tmp_path / "conversation_summaries.db") as conn:
        conn.execute("CREATE TABLE conversation_summaries (conversation_id TEXT, workspace_uris TEXT)")
        conn.execute("INSERT INTO conversation_summaries VALUES (?,?)",
                     (UUID, json.dumps([checkout.as_uri(), tmp_path.as_uri()])))
    worker = WorkerRuntime(worker_settings(tmp_path))
    files = worker.files
    agent = worker._agents["agy"]
    relative = await agent.register_file(Path("report"), files, session_id=SESSION)
    assert await files.register_console(checkout / "report", "agy") == relative
    owner, _ = files._lookup(relative)
    assert owner == "agy" and await WorkerRuntime(worker_settings(tmp_path)).files.read(relative) == b"report"
    with pytest.raises(FileFailure):
        await agent.register_file(Path("escape"), files, session_id=SESSION)
    with pytest.raises(FileFailure):
        await agent.register_file(Path("report"), files, session_id=SESSION.replace("055a", "155a"))

    # Even absolute paths in prose must resolve against the original primary directory.
    (checkout / "docs").mkdir()
    (checkout / "docs/report.md").write_text("inside")
    outside = tmp_path / "report"
    transcript = tmp_path / "brain" / UUID / ".system_generated/logs/transcript.jsonl"
    transcript.parent.mkdir(parents=True)
    transcript.write_text(json.dumps({"type": "USER_INPUT", "content": f"docs/report.md {outside}"}) + "\n")
    bind_session(worker.settings.worker_root, 1, SESSION)
    link = "/api/files/" + "a" * 32

    async def publish(register):
        assert await files.read(await register()) == b"inside"
        return link

    monkeypatch.setattr(worker.transport, "register_file", publish)
    result = await worker.read_history(AttemptQuery(attempt_id=1))
    assert result.items[0].content.text == f"[report.md]({link}#name=report.md) {outside}"
