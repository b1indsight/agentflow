"""End-to-end worker history conversion, indexing and generation-bound attachments."""

import asyncio
import base64
import hashlib
import sqlite3
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from app.contracts.conversation import (
    ConversationFailure,
    ConversationItem,
    HistoryItem,
    HistoryQuery,
)
from app.contracts.files import FileFailure
from app.controler.console.sync import ConsoleSynchronizer
from app.domain.models import CodingExecutionContext
from app.worker.agents.codex import CodexAgent
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_links import publish_recorded_page
from app.worker.agents.recording import HistoryRecorder, recorded_page
from app.worker.state.database import transaction
from app.worker.state.history import Attachment, HistoryStore
from app.worker.transfer import InlineMedia, WorkerFileService
from tests.test_conversation_history import SESSION, message, rollout
from tests.test_worker_workspaces import acquire, seeded_pool


@pytest.fixture
async def recording(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    root, _, _, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 42)
    files = WorkerFileService(root, lambda: pool)
    history = CodexHistory(CodexRollouts())
    return CodexHistoryConverter(history, ("known-secret",)), HistoryRecorder(HistoryStore(root), files), binding, pool


def event(item):
    return {"method": "item/completed", "params": {"threadId": SESSION, "turnId": "t", "item": item}}


async def test_attempt_paging_and_replay(recording):
    # A resumed conversation retains earlier attempt ownership when the summary repeats a call.
    converter, recorder, binding, _ = recording
    store = recorder.store
    call = event({"id": "cmd", "type": "commandExecution", "command": "echo known-secret",
                  "aggregatedOutput": "known-secret [private](./private)"})
    await recorder.append(SESSION, converter.convert(SESSION, call), binding=binding, attempt_id=101)
    await recorder.append(SESSION, converter.convert(SESSION, call), binding=binding, attempt_id=102)
    for item in [{"type": "reasoning", "text": "hidden"}, {"type": "agentMessage", "id": "m", "text": "ok"}]:
        await recorder.append(SESSION, converter.convert(SESSION, event(item)), binding=binding, attempt_id=102)
    one, two, three = store.page(SESSION, 0, 10)
    assert [one[0], two[0], three[0]] == [1, 2, 3]
    assert (one[1].kind, two[1].kind) == ("tool_call", "tool_result")
    assert one[1].call_id == two[1].call_id == "cmd"
    assert store.page_attempt(42, 101, SESSION, 1, 1) == [two]
    assert store.page_attempt(42, 102, SESSION, 0, 10) == [three]
    assert store.page_attempt(43, 102, SESSION, 0, 10) == []
    assert b"known-secret" not in b"".join(store.export_jsonl(SESSION))


async def test_rollout_media_replay_restart_and_rollback(recording, tmp_path):
    # Shared media must survive replay and a failed transaction must leave no partial history.
    converter, recorder, binding, pool = recording
    root = recorder.store.root
    image = b"\x89PNG\r\n\x1a\n" + bytes(128)
    sound = bytes.fromhex("fffb9000") + bytes(413)
    row = message("user", "look")
    row["payload"]["content"].append({"type": "input_image", "image_url":
                                      "data:image/png;base64," + base64.b64encode(image).decode()})
    audio = message("user", "listen")
    audio["payload"]["content"].append({"type": "input_audio", "audio_url":
                                        "data:audio/mpeg;base64," + base64.b64encode(sound).decode()})
    path = rollout(tmp_path / "codex", [row, row, audio])
    with path.open("ab") as stream:
        stream.write(b'{"type":')

    async def ingest():
        await recorder.append(SESSION, converter.convert(SESSION, path), binding=binding, attempt_id=1)

    with transaction(root, write=True) as db:
        db.execute("""CREATE TRIGGER fail BEFORE INSERT ON history_attachments WHEN NEW.seq=2
                      BEGIN SELECT RAISE(ABORT, 'interrupted'); END""")
    with pytest.raises(sqlite3.IntegrityError, match="interrupted"):
        await ingest()
    with transaction(root, write=True) as db:
        for table in ("history_items", "history_attachments"):
            assert not db.execute(f"SELECT 1 FROM {table}").fetchall()
        db.execute("DROP TRIGGER fail")
    await ingest()
    await ingest()
    with transaction(root) as db:
        handles = [r[0] for r in db.execute("SELECT handle FROM history_attachments ORDER BY seq")]
    directory = pool.history_media(binding)
    assert len(list(directory.iterdir())) == 2
    files = WorkerFileService(root, lambda: pool)
    assert [await files.read(handle) for handle in handles] == [image, image, sound]
    with pytest.raises(FileFailure):
        await files.register(next(directory.iterdir()), "codex")
    successor = await acquire(pool, 43, previous=binding)
    assert not directory.exists()
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.read(handles[0])
    other = "119eac3b-a60c-7a93-a442-3718f660fc8c"
    live = event({"type": "userMessage", "content": row["payload"]["content"]})
    live["params"]["threadId"] = other
    await recorder.append(other, converter.convert(other, live), binding=successor, attempt_id=2)
    assert next(pool.history_media(successor).iterdir()).read_bytes() == image
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.read(handles[0])
    lines = list(HistoryStore(root).export_jsonl(SESSION))
    assert len(lines) == 3 and all(line.endswith(b"\n") and b"base64" not in line for line in lines)
    assert all("attachment:0" in HistoryItem.model_validate_json(line).content.text for line in lines)


async def test_import_and_live_projection_and_offline_export(recording, tmp_path):
    # Import and offline export need only a local file handle.
    converter, recorder, binding, pool = recording
    body = "see [report](report.txt)"
    ((await pool.get(binding)).path / "report.txt").write_text("v1")
    path = rollout(tmp_path / "codex", [message("assistant", body)])
    live = event({"id": "m", "type": "agentMessage", "text": body})
    assert next(converter.convert(SESSION, path)).content == next(converter.convert(SESSION, live)).content
    await recorder.append(SESSION, converter.convert(SESSION, path), binding=binding, attempt_id=2)
    assert recorder.store.page(SESSION, 0, 1)[0][1].content.text == "see [report](attachment:0)"
    with pytest.raises(ValueError, match="cannot mix"):
        await recorder.append(SESSION, converter.convert(SESSION, live), binding=binding, attempt_id=2)


def test_live_and_import_share_visibility_and_credentials(recording, tmp_path):
    # Imported sessions may contain credentials no longer present in the worker environment.
    converter, *_ = recording
    rows = [message("assistant", "known-secret"), message("assistant", "private"),
            {"type": "response_item", "payload": {"type": "configuration_update"}}]
    rows[1]["payload"]["channel"] = "analysis"
    path = rollout(tmp_path / "codex", rows)
    live = [{"type": "agentMessage", "text": "known-secret"},
            {"type": "agentMessage", "text": "private", "channel": "analysis"},
            {"type": "configuration_update"}]
    projected = [item.content.text for raw in live for item in converter.convert(SESSION, event(raw))]
    imported = [item.content.text for item in converter.convert(SESSION, path)]
    assert projected == imported and len(imported) == 1
    assert "known-secret" not in imported[0]
    tool = {"type": "function_call", "call_id": "known-secret", "name": "known-secret", "arguments": "known-secret"}
    source = rollout(tmp_path / "codex", [{"type": "response_item", "payload": tool}])
    assert "known-secret" not in next(converter.convert(SESSION, source)).model_dump_json()


def test_live_tool_blocks_errors_and_completion_time(recording):
    # Dynamic tools use camel-case input blocks and MCP failures carry a separate error object.
    converter, *_ = recording
    _, result = converter.convert(SESSION, event({
        "type": "dynamicToolCall", "id": "a", "completedAtMs": 1234,
        "contentItems": [{"type": "inputText", "text": "ok"}],
    }))
    assert result.content.text == "ok" and result.timestamp == "1970-01-01T00:00:01.234Z"
    image = base64.b64encode(b"\x89PNG\r\n\x1a\n" + bytes(128)).decode()
    sound = base64.b64encode(bytes.fromhex("fffb9000") + bytes(413)).decode()
    _, media = converter.convert(SESSION, event({
        "type": "dynamicToolCall", "id": "media",
        "contentItems": [{"type": "inputImage", "imageUrl": f"data:image/png;base64,{image}"},
                         {"type": "inputAudio", "audioUrl": f"data:audio/mpeg;base64,{sound}"}],
    }))
    assert [Path(path.name).suffix for path in media.file_spans.values()] == [".png", ".mp3"]
    _, error = converter.convert(SESSION, event({
        "type": "mcpToolCall", "id": "b", "status": "failed", "error": {"message": "bad known-secret"},
    }))
    assert "bad" in error.content.text and "known-secret" not in error.content.text


def test_suspended_import_does_not_exhaust_history_readers(recording, tmp_path):
    # Two imports can wait for network responses while the console reads a third page.
    from app.contracts.conversation import HistoryQuery

    converter, *_ = recording
    path = rollout(tmp_path / "codex", [message("assistant", "kept")])
    first, second = (converter.convert(SESSION, path) for _ in range(2))
    next(first)
    next(second)
    assert converter.history.query(HistoryQuery(session_id=SESSION)).items[0].content.text == "kept"


async def test_import_and_download_cannot_read_reassigned_checkout(recording, tmp_path):
    # An old rollout and its successor can name the same file in the same slot.
    converter, recorder, binding, pool = recording
    workspace = await pool.get(binding)
    report = workspace.path / "report.txt"
    report.write_bytes(b"original")
    handle = await recorder.files.register_history(report, binding)
    successor = await acquire(pool, 43, previous=binding)
    checkout = (await pool.get(successor)).path
    (checkout / "report.txt").write_bytes(b"successor")
    body = "see [report](report.txt)"
    source = rollout(tmp_path / "codex", [message("assistant", body)])
    await recorder.append(SESSION, converter.convert(SESSION, source), binding=binding, attempt_id=1)
    assert recorder.store.page(SESSION, 0, 1)[0][1].content.text == body
    with pytest.raises(FileFailure, match="file_not_found"):
        await recorder.files.read(handle)


async def test_link_budget_is_per_item_and_distinct_files_retain_identity(recording):
    # One database batch has more than 16 distinct destinations but each item is within budget.
    converter, recorder, binding, pool = recording
    checkout = (await pool.get(binding)).path
    messages = []
    for start in (0, 10):
        names = [f"report{i}.txt" for i in range(start, start + 10)]
        for name in names:
            (checkout / name).write_text("same bytes")
        body = " ".join(f"[report]({name})" for name in names)
        messages.extend(converter.convert(SESSION, event({"type": "agentMessage", "text": body})))
    await recorder.append(SESSION, messages, binding=binding, attempt_id=1)
    with transaction(recorder.store.root) as db:
        records = db.execute("SELECT name,handle FROM history_attachments ORDER BY seq,position").fetchall()
    assert [row[0] for row in records] == [f"report{i}.txt" for i in range(20)]
    assert len({row[1] for row in records}) == 20


async def test_recording_failure_does_not_expose_an_empty_or_native_page(recording):
    _, recorder, binding, _ = recording
    observed = []
    context = CodingExecutionContext(history_owner=(binding, 1), on_session_started=observed.append)
    with transaction(recorder.store.root, write=True) as db:
        db.execute("""CREATE TRIGGER interrupt_history BEFORE INSERT ON history_items
                      BEGIN SELECT RAISE(ABORT, 'interrupted'); END""")
    async with CodexAgent(recorder=recorder)._recording(context, ()) as send:
        send(SESSION, None)
        send(SESSION, event({"type": "agentMessage", "text": "lost"}))
    assert observed == [SESSION]
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        recorded_page(HistoryStore(recorder.store.root), HistoryQuery(session_id=SESSION))


async def test_cancel_during_drain_waits_for_queued_records(recording, monkeypatch):
    # Shutdown may arrive between the last RPC notification and its slow database commit.
    _, recorder, binding, _ = recording
    started, release = asyncio.Event(), asyncio.Event()
    agent = CodexAgent(recorder=recorder)
    original = HistoryRecorder.append

    async def slow(self, *args, **kwargs):
        started.set()
        await release.wait()
        await original(self, *args, **kwargs)

    monkeypatch.setattr(HistoryRecorder, "append", slow)

    async def run():
        context = CodingExecutionContext(history_owner=(binding, 1))
        async with agent._recording(context, ()) as send:
            send(SESSION, event({"type": "agentMessage", "text": "last"}))

    task = asyncio.create_task(run())
    await started.wait()
    task.cancel()
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert recorder.store.page(SESSION, 0, 1)[0][1].content.text == "last"


async def test_partial_idless_summary_does_not_replace_an_unseen_message(recording):
    # Only B arrived live. The summary must backfill A and retain two identical occurrences of B.
    converter, recorder, binding, _ = recording
    a = {"type": "agentMessage", "text": "A"}
    b = {"type": "agentMessage", "text": "B"}
    summary = {"method": "turn/completed", "params": {"threadId": SESSION,
               "turn": {"id": "t", "items": [a, b, b]}}}
    for source in (event(b), summary, summary):
        await recorder.append(SESSION, converter.convert(SESSION, source), binding=binding, attempt_id=1)
    assert [row.content.text for _, row in recorder.store.page(SESSION, 0, 10)] == ["B", "A", "B"]


def test_private_timestamp_on_non_response_rows(recording, tmp_path):
    # These records bypass response projection and used to persist the raw credential.
    converter, *_ = recording
    source = rollout(tmp_path / "codex", [{"type": kind, "timestamp": "known-secret"}
                                         for kind in ("compacted", "unknown")])
    rows = list(converter.convert(SESSION, source))
    assert len(rows) == 2 and all("known-secret" not in row.model_dump_json() for row in rows)


async def test_bare_paths_are_literal_and_access_is_recorded(recording):
    # URL semantics would select an unrelated neighbor or strip part of the filename.
    converter, recorder, binding, pool = recording
    workspace = (await pool.get(binding)).path
    names = ["report#draft.md", "file?1", "x%20y", ".coverage"]
    for name in [*names, "report", "file", "x y"]:
        (workspace / name).write_text(name)
    body = "\r\n".join("./" + name for name in names)
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": body}))
    await recorder.append(SESSION, items, binding=binding, attempt_id=2)
    with transaction(recorder.store.root) as db:
        handles = db.execute("SELECT handle FROM history_attachments ORDER BY position").fetchall()
        accesses = db.execute("SELECT key FROM kv WHERE key GLOB 'access/*/.coverage'").fetchall()
    assert [await recorder.files.read(row[0]) for row in handles] == [name.encode() for name in names]
    assert len(accesses) == 1


async def test_publication_after_restart_scopes_markers_and_deduplicates_handles(recording):
    converter, recorder, binding, pool = recording
    recorder.store.start_session(SESSION)
    ((await pool.get(binding)).path / "report").write_text("ok")
    messages = ["[fake](attachment:0) [real](report)", "./report", "[fake](attachment:0)"]
    for i, text in enumerate(messages):
        items = converter.convert(SESSION, event({"type": "agentMessage", "id": str(i), "text": text}))
        await recorder.append(SESSION, items, binding=binding, attempt_id=1)
    recorder.store.finish_turn(SESSION)
    store = HistoryStore(recorder.store.root)
    before = list(store.export_jsonl(SESSION))
    assert b"[real](attachment:1)" in before[0]
    page, refs = recorded_page(store, HistoryQuery(session_id=SESSION))
    publish = AsyncMock(return_value="/api/files/report")
    linked = await publish_recorded_page(page, refs, publish, deadline=asyncio.get_running_loop().time() + 3)
    publish.assert_awaited_once_with(refs[0][0].handle)
    assert [item.content.text for item in linked.items] == [
        "[fake](attachment:0) [real](/api/files/report#name=report)",
        "[report](/api/files/report#name=report)", messages[2],
    ]
    assert list(store.export_jsonl(SESSION)) == before


async def test_aliases_keep_display_metadata_but_publish_one_handle(recording, monkeypatch):
    converter, recorder, binding, pool = recording
    recorder.store.start_session(SESSION)
    workspace = (await pool.get(binding)).path
    (workspace / "report.txt").write_text("ok")
    (workspace / "alias.html").symlink_to("report.txt")
    body = "[text](report.txt) [html](alias.html) [again](report.txt)"
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": body}))
    await recorder.append(SESSION, items, binding=binding, attempt_id=1)

    page, refs = recorded_page(recorder.store, HistoryQuery(session_id=SESSION))
    assert [(ref.name, ref.media_type) for ref in refs[0]] == [
        ("report.txt", "text/plain"), ("alias.html", "text/html"),
    ]
    monkeypatch.setenv("AGENTFLOW_PUSH_TOKEN", "alias.html")
    masked, attachments = recorded_page(recorder.store, HistoryQuery(session_id=SESSION))
    safe = await publish_recorded_page(masked, attachments, AsyncMock(return_value="/api/files/report"),
                                       deadline=asyncio.get_running_loop().time() + 3)
    assert "alias.html" not in safe.items[0].content.text
    assert refs[0][0].handle == refs[0][1].handle
    publish = AsyncMock(return_value="/api/files/report")
    linked = await publish_recorded_page(page, refs, publish, deadline=asyncio.get_running_loop().time() + 3)
    publish.assert_awaited_once_with(refs[0][0].handle)
    assert linked.items[0].content.text == (
        "[text](/api/files/report#name=report.txt) [html](/api/files/report#name=alias.html) "
        "[again](/api/files/report#name=report.txt)"
    )


async def test_recorded_page_keeps_legacy_links_and_respects_page_boundary(recording):
    converter, recorder, binding, pool = recording
    recorder.store.start_session(SESSION)
    legacy = "/api/files/" + "a" * 32 + "#name=report"
    body = f"[report]({legacy})"
    first = next(converter.convert(SESSION, event({"type": "agentMessage", "id": "old", "text": body})))
    store = recorder.store
    store.append(SESSION, [(first, [Attachment("old", "report", "text/plain", legacy)])],
                 flow_id=binding.flow_id, attempt_id=1)
    ((await pool.get(binding)).path / "report").write_text("ok")
    items = converter.convert(SESSION, event({"type": "agentMessage", "id": "new", "text": "./report"}))
    await recorder.append(SESSION, items, binding=binding, attempt_id=2)
    query = HistoryQuery(session_id=SESSION, limit=1)
    page, refs = recorded_page(store, query)
    publish = AsyncMock()
    linked = await publish_recorded_page(page, refs, publish, deadline=asyncio.get_running_loop().time() + 3)
    publish.assert_not_called()
    assert linked.items[0].content.text == body and linked.has_more
    second, refs = recorded_page(store, HistoryQuery(session_id=SESSION, cursor=linked.next_cursor))
    assert not second.has_more and refs[0][0].link == "attachment:0"


async def test_access_log_failure_keeps_text(recording, monkeypatch):
    converter, recorder, binding, pool = recording
    ((await pool.get(binding)).path / ".coverage").write_text("ok")

    def unavailable(*args):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr("app.worker.transfer.record_access", unavailable)
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": "./.coverage"}))
    await recorder.append(SESSION, items, binding=binding, attempt_id=2)
    assert recorder.store.page(SESSION, 0, 1)[0][1].content.text == "./.coverage"


async def test_repeated_links_share_attachment_and_keep_every_label(recording):
    converter, recorder, binding, pool = recording
    ((await pool.get(binding)).path / "report").write_text("ok")
    body = " ".join(f"[报告 {i}](report)" for i in range(500))
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": body}))
    await recorder.append(SESSION, items, binding=binding, attempt_id=1)
    text = recorder.store.page(SESSION, 0, 1)[0][1].content.text
    assert text == body.replace("(report)", "(attachment:0)")
    with transaction(recorder.store.root) as db:
        assert db.execute("SELECT count(*) FROM history_attachments").fetchone()[0] == 1


async def test_media_directory_replaced_after_validation(recording, tmp_path, monkeypatch):
    _, recorder, binding, pool = recording
    outside = tmp_path / "outside"
    outside.mkdir()
    original = pool.history_media

    def swapped(owner):
        directory = original(owner)
        directory.parent.parent.mkdir(parents=True, exist_ok=True)
        directory.parent.symlink_to(outside, target_is_directory=True)
        return directory

    monkeypatch.setattr(pool, "history_media", swapped)
    data = b"private media"
    media = InlineMedia(hashlib.sha256(data).hexdigest() + ".png", data)
    with pytest.raises(FileFailure):
        await recorder.files.register_history(media, binding)
    assert not list(outside.iterdir())


@pytest.mark.parametrize("live", [True, False])
async def test_generated_image_uses_generation_artifacts(recording, tmp_path, live):
    converter, recorder, binding, pool = recording
    image = b"\x89PNG\r\n\x1a\n" + bytes(128)
    result = base64.b64encode(image).decode()
    if live:
        source = event({"type": "imageGeneration", "id": "img", "result": result})
    else:
        source = rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
            "type": "image_generation_call", "id": "img", "result": result,
        }}])
    await recorder.append(SESSION, converter.convert(SESSION, source), binding=binding, attempt_id=1)
    with transaction(recorder.store.root) as db:
        handle, = db.execute("SELECT handle FROM history_attachments").fetchone()
    assert await recorder.files.read(handle) == image
    directory = recorder.store.root / "artifacts" / binding.workspace / str(binding.generation)
    assert directory == pool.history_media(binding)
    assert [path.read_bytes() for path in directory.iterdir()] == [image]
    raw = b"".join(recorder.store.export_jsonl(SESSION))
    assert b"attachment:0" in raw and result.encode() not in raw


async def test_interrupted_turn_is_unavailable_after_restart_and_drain(recording):
    _, recorder, binding, _ = recording
    agent = CodexAgent(recorder=recorder)
    context = CodingExecutionContext(history_owner=(binding, 1))
    query = HistoryQuery(session_id=SESSION)
    async with agent._recording(context, ()) as send:
        send(SESSION, None)
        send(SESSION, event({"type": "agentMessage", "text": "partial"}))
    assert recorder.store.page(SESSION, 0, 1)
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        recorded_page(HistoryStore(recorder.store.root), query)


async def test_recorded_order(recording):
    _, recorder, binding, _ = recording
    agent = CodexAgent(recorder=recorder)
    for attempt in (1, 2):
        context = CodingExecutionContext(history_owner=(binding, attempt))
        async with agent._recording(context, (), resume=attempt == 2) as send:
            send(SESSION, None)
            with pytest.raises(ConversationFailure, match="history_unavailable"):
                recorded_page(HistoryStore(recorder.store.root), HistoryQuery(session_id=SESSION))
            for i in range(6):
                send(SESSION, event({"type": "agentMessage", "id": f"{attempt}-{i}", "text": str(i)}))
            send(SESSION, {"method": "turn/completed", "params": {"threadId": SESSION,
                           "turn": {"id": "t", "status": "completed", "items": []}}})
    page, _ = recorded_page(HistoryStore(recorder.store.root), HistoryQuery(session_id=SESSION))
    assert len(page.items) == 12 and all(item.timestamp for item in page.items)
    assert page.items[6].timestamp >= page.items[5].timestamp
    observations = []
    for item in page.items:
        item.timestamp = page.items[0].timestamp
        attributed = ConversationItem(**item.model_dump(), attempt_id=1, session_id=SESSION, session_generation=0)
        observations.append(ConsoleSynchronizer._worker(attributed, Mock()))
    assert sorted(observations, key=lambda row: (row.occurred_at, row.key)) == observations
