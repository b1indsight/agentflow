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
    HistoryItem,
    HistoryQuery,
    SessionHistory,
)
from app.contracts.files import FileFailure
from app.controler.console.sync import ConsoleSynchronizer
from app.domain.models import CodingExecutionContext, CodingExecutionResult, SessionBusy
from app.worker.agents.codex import CodexAgent
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_links import publish_recorded_page
from app.worker.agents.history_store import HistoryStore
from app.worker.agents.recording import (
    HistoryOwner,
    HistoryRecovery,
    recorded_page,
)
from app.worker.state.database import transaction
from app.worker.transfer import InlineMedia, WorkerFileService
from tests.test_conversation_history import OTHER, SESSION, message, rollout
from tests.test_worker_workspaces import acquire, seeded_pool


@pytest.fixture
async def recording(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    root, _, _, pool = seeded_pool(tmp_path)
    binding = await acquire(pool, 42)
    files = WorkerFileService(root, lambda: pool)
    history = CodexHistory(CodexRollouts())
    return CodexHistoryConverter(history, ("known-secret",)), HistoryStore(root, files), binding, pool


def event(item):
    return {"method": "item/completed", "params": {"threadId": SESSION, "turnId": "t", "item": item}}


async def test_attempt_paging_and_replay(recording):
    # A resumed conversation retains earlier attempt ownership when the summary repeats a call.
    converter, store, binding, _ = recording
    call = event({"id": "cmd", "type": "commandExecution", "command": "echo known-secret",
                  "aggregatedOutput": "known-secret [private](./private)"})
    async with store.recording(SESSION, binding, 101) as writer:
        await writer.append(converter.convert(SESSION, call))
    async with store.recording(SESSION, binding, 102) as writer:
        await writer.append(converter.convert(SESSION, call))
    for item in [{"type": "reasoning", "text": "hidden"}, {"type": "agentMessage", "id": "m", "text": "ok"}]:
        async with store.recording(SESSION, binding, 102) as writer:
            await writer.append(converter.convert(SESSION, event(item)))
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
    converter, store, binding, pool = recording
    root = store.root
    image = b"\x89PNG\r\n\x1a\n" + bytes(128)
    sound = bytes.fromhex("fffb9000") + bytes(413)
    row = message("user", "look")
    row["payload"]["content"].append({"type": "input_image", "image_url":
                                      "data:image/png;base64," + base64.b64encode(image).decode()})
    audio = message("user", "listen")
    audio["payload"]["content"].append({"type": "input_audio", "audio_url":
                                        "data:audio/mpeg;base64," + base64.b64encode(sound).decode()})
    path = rollout(tmp_path / "codex", [row, row, audio])

    async def ingest():
        await HistoryRecovery(store, converter).recover(SESSION, path, [HistoryOwner(binding, 1)])

    await ingest()
    before = recorded_page(store, HistoryQuery(session_id=SESSION))
    with transaction(root, write=True) as db:
        db.execute("""CREATE TRIGGER fail BEFORE INSERT ON history_attachments WHEN NEW.seq=2
                      BEGIN SELECT RAISE(ABORT, 'interrupted'); END""")
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        await ingest()
    with transaction(root, write=True) as db:
        db.execute("DROP TRIGGER fail")
    assert recorded_page(store, HistoryQuery(session_id=SESSION)) == before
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
    async with store.recording(other, successor, 2) as writer:
        await writer.append(converter.convert(other, live))
    assert next(pool.history_media(successor).iterdir()).read_bytes() == image
    with pytest.raises(FileFailure, match="file_not_found"):
        await files.read(handles[0])
    lines = list(HistoryStore(root, files).export_jsonl(SESSION))
    assert len(lines) == 3 and all(line.endswith(b"\n") and b"base64" not in line for line in lines)
    assert all("attachment:0" in HistoryItem.model_validate_json(line).content.text for line in lines)


async def test_import_and_live_projection_and_offline_export(recording, tmp_path):
    # Import and offline export need only a local file handle.
    converter, store, binding, pool = recording
    body = "see [report](report.txt)"
    ((await pool.get(binding)).path / "report.txt").write_text("v1")
    path = rollout(tmp_path / "codex", [message("assistant", body)])
    live = event({"id": "m", "type": "agentMessage", "text": body})
    assert next(converter.convert(SESSION, path)).content == next(converter.convert(SESSION, live)).content
    with pytest.raises(ValueError, match="rebuild"):
        async with store.recording(SESSION, binding, 2) as writer:
            await writer.append(list(converter.convert(SESSION, path)))
    await HistoryRecovery(store, converter).recover(SESSION, path, [HistoryOwner(binding, 2)])
    assert store.page(SESSION, 0, 1)[0][1].content.text == "see [report](attachment:0)"
    async with store.recording(SESSION, binding, 2) as writer:
        await writer.append(converter.convert(SESSION, live))
    assert len(store.page(SESSION, 0, 10)) == 2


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
    for key in ("known-secret", "x" * 257):
        pair = converter.convert(SESSION, event({
            "type": "imageGeneration", "id": key, "result": "private", "revisedPrompt": "private",
        }))
        assert [(item.content.text, item.call_id, item.content.arguments) for item in pair] == [
            ("tool_call", None, None), ("tool_result", None, None),
        ]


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
    converter, store, binding, pool = recording
    workspace = await pool.get(binding)
    report = workspace.path / "report.txt"
    report.write_bytes(b"original")
    handle = await store.files.register_history(report, binding)
    successor = await acquire(pool, 43, previous=binding)
    checkout = (await pool.get(successor)).path
    (checkout / "report.txt").write_bytes(b"successor")
    body = "see [report](report.txt)"
    source = rollout(tmp_path / "codex", [message("assistant", body)])
    await HistoryRecovery(store, converter).recover(SESSION, source, [HistoryOwner(binding, 1)])
    assert store.page(SESSION, 0, 1)[0][1].content.text == body
    with pytest.raises(FileFailure, match="file_not_found"):
        await store.files.read(handle)


async def test_link_budget_is_per_item_and_distinct_files_retain_identity(recording):
    # One database batch has more than 16 distinct destinations but each item is within budget.
    converter, store, binding, pool = recording
    checkout = (await pool.get(binding)).path
    messages = []
    for start in (0, 10):
        names = [f"report{i}.txt" for i in range(start, start + 10)]
        for name in names:
            (checkout / name).write_text("same bytes")
        body = " ".join(f"[report]({name})" for name in names)
        messages.extend(converter.convert(SESSION, event({"type": "agentMessage", "text": body})))
    async with store.recording(SESSION, binding, 1) as writer:
        await writer.append(messages)
    with transaction(store.root) as db:
        records = db.execute("SELECT name,handle FROM history_attachments ORDER BY seq,position").fetchall()
    assert [row[0] for row in records] == [f"report{i}.txt" for i in range(20)]
    assert len({row[1] for row in records}) == 20


async def test_recording_failure_keeps_committed_prefix(recording):
    _, store, binding, _ = recording
    observed = []
    context = CodingExecutionContext(history_owner=(binding, 1), on_session_started=observed.append)
    with transaction(store.root, write=True) as db:
        db.execute("""CREATE TRIGGER interrupt_history BEFORE INSERT ON history_items
                      BEGIN SELECT RAISE(ABORT, 'interrupted'); END""")
    async with CodexAgent(history_store=store)._recording(context, ()) as (started, send):
        await started(SESSION)
        send(event({"type": "agentMessage", "text": "lost"}))
    assert observed == [SESSION]
    page, _ = recorded_page(HistoryStore(store.root, store.files), HistoryQuery(session_id=SESSION))
    assert page.status == "available" and page.items == []


async def test_cancel_during_drain_waits_for_queued_records(recording, monkeypatch):
    # Shutdown may arrive between the last RPC notification and its slow database commit.
    _, store, binding, _ = recording
    started, release = asyncio.Event(), asyncio.Event()
    agent = CodexAgent(history_store=store)
    original = HistoryStore.append

    async def slow(self, *args, **kwargs):
        started.set()
        await release.wait()
        await original(self, *args, **kwargs)

    monkeypatch.setattr(HistoryStore, "append", slow)

    async def run():
        context = CodingExecutionContext(history_owner=(binding, 1))
        async with agent._recording(context, ()) as (report, send):
            await report(SESSION)
            send(event({"type": "agentMessage", "text": "last"}))

    task = asyncio.create_task(run())
    await started.wait()
    task.cancel()
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert store.page(SESSION, 0, 1)[0][1].content.text == "last"


async def test_partial_idless_summary_does_not_replace_an_unseen_message(recording):
    # Only B arrived live. The summary must backfill A and retain two identical occurrences of B.
    converter, store, binding, _ = recording
    a = {"type": "agentMessage", "text": "A"}
    b = {"type": "agentMessage", "text": "B"}
    summary = {"method": "turn/completed", "params": {"threadId": SESSION,
               "turn": {"id": "t", "items": [a, b, b]}}}
    for source in (event(b), summary, summary):
        async with store.recording(SESSION, binding, 1) as writer:
            await writer.append(converter.convert(SESSION, source))
    assert [row.content.text for _, row in store.page(SESSION, 0, 10)] == ["B", "A", "B"]


def test_private_timestamp_on_non_response_rows(recording, tmp_path):
    # These records bypass response projection and used to persist the raw credential.
    converter, *_ = recording
    source = rollout(tmp_path / "codex", [{"type": kind, "timestamp": "known-secret"}
                                         for kind in ("compacted", "unknown")])
    rows = list(converter.convert(SESSION, source))
    assert len(rows) == 2 and all("known-secret" not in row.model_dump_json() for row in rows)


async def test_bare_paths_are_literal_and_access_is_recorded(recording):
    # URL semantics would select an unrelated neighbor or strip part of the filename.
    converter, store, binding, pool = recording
    workspace = (await pool.get(binding)).path
    names = ["report#draft.md", "file?1", "x%20y", ".coverage"]
    for name in [*names, "report", "file", "x y"]:
        (workspace / name).write_text(name)
    body = "\r\n".join("./" + name for name in names)
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": body}))
    async with store.recording(SESSION, binding, 2) as writer:
        await writer.append(items)
    with transaction(store.root) as db:
        handles = db.execute("SELECT handle FROM history_attachments ORDER BY position").fetchall()
        accesses = db.execute("SELECT key FROM kv WHERE key GLOB 'access/*/.coverage'").fetchall()
    assert [await store.files.read(row[0]) for row in handles] == [name.encode() for name in names]
    assert len(accesses) == 1


async def test_publication_after_restart_scopes_markers_and_deduplicates_handles(recording):
    converter, store, binding, pool = recording
    async with store.recording(SESSION, binding, 1, new=True):
        pass
    ((await pool.get(binding)).path / "report").write_text("ok")
    messages = ["[fake](attachment:0) [real](report)", "./report", "[fake](attachment:0)"]
    for i, text in enumerate(messages):
        items = converter.convert(SESSION, event({"type": "agentMessage", "id": str(i), "text": text}))
        async with store.recording(SESSION, binding, 1) as writer:
            await writer.append(items)
    store = HistoryStore(store.root, store.files)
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
    converter, store, binding, pool = recording
    async with store.recording(SESSION, binding, 1, new=True):
        pass
    workspace = (await pool.get(binding)).path
    (workspace / "report.txt").write_text("ok")
    (workspace / "alias.html").symlink_to("report.txt")
    body = "[text](report.txt) [html](alias.html) [again](report.txt)"
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": body}))
    async with store.recording(SESSION, binding, 1) as writer:
        await writer.append(items)

    page, refs = recorded_page(store, HistoryQuery(session_id=SESSION))
    assert [(ref.name, ref.media_type) for ref in refs[0]] == [
        ("report.txt", "text/plain"), ("alias.html", "text/html"),
    ]
    monkeypatch.setenv("AGENTFLOW_PUSH_TOKEN", "alias.html")
    masked, attachments = recorded_page(store, HistoryQuery(session_id=SESSION))
    safe = await publish_recorded_page(masked, attachments, AsyncMock(return_value="/api/files/report"),
                                       deadline=asyncio.get_running_loop().time() + 3)
    assert "alias.html" not in safe.items[0].content.text
    fallback, attachments = recorded_page(store, HistoryQuery(session_id=SESSION))
    fallback.items[0].kind = "tool_result"
    failed = AsyncMock(side_effect=FileFailure("query_timeout"))
    await publish_recorded_page(fallback, attachments, failed, deadline=asyncio.get_running_loop().time() + 3)
    assert "[REDACTED]" in fallback.items[0].content.text and "alias.html" not in fallback.items[0].content.text
    assert refs[0][0].handle == refs[0][1].handle
    publish = AsyncMock(return_value="/api/files/report")
    linked = await publish_recorded_page(page, refs, publish, deadline=asyncio.get_running_loop().time() + 3)
    publish.assert_awaited_once_with(refs[0][0].handle)
    assert linked.items[0].content.text == (
        "[text](/api/files/report#name=report.txt) [html](/api/files/report#name=alias.html) "
        "[again](/api/files/report#name=report.txt)"
    )


async def test_recorded_page_keeps_legacy_links_and_respects_page_boundary(recording):
    converter, store, binding, pool = recording
    async with store.recording(SESSION, binding, 1, new=True):
        pass
    legacy = "/api/files/" + "a" * 32 + "#name=report"
    body = f"[report]({legacy})"
    first = next(converter.convert(SESSION, event({"type": "agentMessage", "id": "old", "text": body})))
    async with store.recording(SESSION, binding, 1) as writer:
        await writer.append([first])
    with transaction(store.root, write=True) as db:
        db.execute("INSERT INTO history_attachments VALUES (?,1,0,'report','text/plain','old',?)", (SESSION, legacy))
    ((await pool.get(binding)).path / "report").write_text("ok")
    items = converter.convert(SESSION, event({"type": "agentMessage", "id": "new", "text": "./report"}))
    async with store.recording(SESSION, binding, 2) as writer:
        await writer.append(items)
    query = HistoryQuery(session_id=SESSION, limit=1)
    page, refs = recorded_page(store, query)
    publish = AsyncMock()
    linked = await publish_recorded_page(page, refs, publish, deadline=asyncio.get_running_loop().time() + 3)
    publish.assert_not_called()
    assert linked.items[0].content.text == body and linked.has_more
    second, refs = recorded_page(store, HistoryQuery(session_id=SESSION, cursor=linked.next_cursor))
    assert not second.has_more and refs[0][0].link == "attachment:0"


async def test_access_log_failure_keeps_text(recording, monkeypatch):
    converter, store, binding, pool = recording
    ((await pool.get(binding)).path / ".coverage").write_text("ok")

    def unavailable(*args):
        raise sqlite3.OperationalError("database is locked")

    monkeypatch.setattr("app.worker.transfer.record_access", unavailable)
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": "./.coverage"}))
    async with store.recording(SESSION, binding, 2) as writer:
        await writer.append(items)
    assert store.page(SESSION, 0, 1)[0][1].content.text == "./.coverage"


async def test_repeated_links_share_attachment_and_keep_every_label(recording):
    converter, store, binding, pool = recording
    ((await pool.get(binding)).path / "report").write_text("ok")
    body = " ".join(f"[报告 {i}](report)" for i in range(500))
    items = converter.convert(SESSION, event({"type": "agentMessage", "text": body}))
    async with store.recording(SESSION, binding, 1) as writer:
        await writer.append(items)
    text = store.page(SESSION, 0, 1)[0][1].content.text
    assert text == body.replace("(report)", "(attachment:0)")
    with transaction(store.root) as db:
        assert db.execute("SELECT count(*) FROM history_attachments").fetchone()[0] == 1


async def test_media_directory_replaced_after_validation(recording, tmp_path, monkeypatch):
    _, store, binding, pool = recording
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
        await store.files.register_history(media, binding)
    assert not list(outside.iterdir())


@pytest.mark.parametrize("live", [True, False])
async def test_generated_image_uses_generation_artifacts(recording, tmp_path, live):
    converter, store, binding, pool = recording
    image = b"\x89PNG\r\n\x1a\n" + bytes(128)
    result = base64.b64encode(image).decode()
    if live:
        source = event({"type": "imageGeneration", "id": "img", "result": result})
    else:
        source = rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
            "type": "image_generation_call", "id": "img", "result": result,
        }}])
    if live:
        async with store.recording(SESSION, binding, 1) as writer:
            await writer.append(converter.convert(SESSION, source))
    else:
        await HistoryRecovery(store, converter).recover(SESSION, source, [HistoryOwner(binding, 1)])
    with transaction(store.root) as db:
        handle, = db.execute("SELECT handle FROM history_attachments").fetchone()
    assert await store.files.read(handle) == image
    directory = store.root / "artifacts" / binding.workspace / str(binding.generation)
    assert directory == pool.history_media(binding)
    assert [path.read_bytes() for path in directory.iterdir()] == [image]
    raw = b"".join(store.export_jsonl(SESSION))
    assert b"attachment:0" in raw and result.encode() not in raw


async def test_interrupted_turn_keeps_committed_history_after_restart(recording):
    _, store, binding, _ = recording
    agent = CodexAgent(history_store=store)
    context = CodingExecutionContext(history_owner=(binding, 1))
    query = HistoryQuery(session_id=SESSION)
    async with agent._recording(context, ()) as (started, send):
        await started(SESSION)
        send(event({"type": "agentMessage", "text": "partial"}))
    assert store.page(SESSION, 0, 1)
    page, _ = recorded_page(HistoryStore(store.root, store.files), query)
    assert [item.content.text for item in page.items] == ["partial"]
    with transaction(store.root, write=True) as db:
        marker = f"history/recorded/{SESSION}"
        assert not db.execute("SELECT 1 FROM kv WHERE key=?", (marker + "/active",)).fetchone()
        # Existing roots can have stale failure and interruption metadata from the earlier format.
        db.execute("UPDATE kv SET value='failed' WHERE key=?", (marker,))
        db.execute("INSERT INTO kv VALUES (?, 'stale')", (marker + "/active",))
    assert recorded_page(HistoryStore(store.root, store.files), query)[0] == page


async def test_recorded_order(recording):
    _, store, binding, _ = recording
    agent = CodexAgent(history_store=store)
    for attempt in (1, 2):
        context = CodingExecutionContext(history_owner=(binding, attempt))
        async with agent._recording(context, (), session_id=SESSION if attempt == 2 else None) as (started, send):
            await started(SESSION)
            assert recorded_page(HistoryStore(store.root, store.files), HistoryQuery(session_id=SESSION))
            for i in range(6):
                send(event({"type": "agentMessage", "id": f"{attempt}-{i}", "text": str(i)}))
            send({"method": "turn/completed", "params": {
                "threadId": SESSION, "turn": {"id": "t", "status": "completed", "items": []},
            }})
    page, _ = recorded_page(HistoryStore(store.root, store.files), HistoryQuery(session_id=SESSION))
    assert len(page.items) == 12 and all(item.timestamp for item in page.items)
    assert page.items[6].timestamp >= page.items[5].timestamp
    session = SessionHistory(
        attempt_id=1, session_id=SESSION, session_generation=0, status="available",
        starts_at_beginning=True, reached_end=True,
    )
    observations = []
    for item in page.items:
        item.timestamp = page.items[0].timestamp
        observations.append(ConsoleSynchronizer._worker(item, session, Mock()))
    assert sorted(observations, key=lambda row: (row.occurred_at, row.key)) == observations
    assert observations[0].key == f"worker:1:0:{SESSION}:recorded:0000000000000000001"
    assert observations[0].metadata["record_id"] == f"{SESSION}:recorded:1"


async def test_resume_needs_no_marker_write(recording):
    # A resume does not acquire or update any recording marker.
    _, store, binding, _ = recording
    async with store.recording(SESSION, binding, 1, new=True):
        pass
    context = CodingExecutionContext(history_owner=(binding, 2))
    with transaction(store.root, write=True) as db:
        db.execute("""CREATE TRIGGER reject_guard BEFORE INSERT ON kv
                      BEGIN SELECT RAISE(ABORT, 'disk full'); END""")
    async with CodexAgent(history_store=store)._recording(context, (), session_id=SESSION) as (started, _):
        await started(SESSION)
    assert recorded_page(store, HistoryQuery(session_id=SESSION)) is not None


async def test_cancel_new_session_waiting_for_sqlite_lock(recording, monkeypatch):
    # Cancellation during the initial source write must not submit a turn.
    _, store, binding, _ = recording
    observed = []
    context = CodingExecutionContext(history_owner=(binding, 2), on_session_started=observed.append)
    started = asyncio.Event()
    loop = asyncio.get_running_loop()
    original = HistoryStore._start_session

    def start(*args, **kwargs):
        loop.call_soon_threadsafe(started.set)
        return original(*args, **kwargs)

    monkeypatch.setattr(HistoryStore, "_start_session", start)
    async with CodexAgent(history_store=store)._recording(context, ()) as (report, _):
        with transaction(store.root, write=True):
            task = asyncio.create_task(report(SESSION))
            await started.wait()
            assert not task.done() and not observed
            task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert not observed


async def test_recovery_blocks_resume_and_discards_unfinished_batches(recording, tmp_path, monkeypatch):
    # A legacy resume must not cross the switch from rollout to SQLite.
    converter, store, binding, _ = recording
    path = rollout(tmp_path / "codex", [message("assistant", "old")])
    agent = CodexAgent(trusted_host=True, history_store=store)
    server = AsyncMock(return_value=CodingExecutionResult(SESSION, "ok", 0))
    monkeypatch.setattr("app.worker.agents.codex.run_app_server", server)
    recovery = HistoryRecovery(store, converter)
    owners = [HistoryOwner(binding, 2, 1), HistoryOwner(binding, 3)]
    context = CodingExecutionContext(history_owner=(binding, 1))
    async with store.recording(SESSION, binding, 1):
        with pytest.raises(SessionBusy):
            await agent.resume(SESSION, "task", cwd=tmp_path, model="custom", context=context)
        server.assert_not_awaited()

    async def resume(*args, **kwargs):
        with pytest.raises(ConversationFailure, match="query_busy"):
            await recovery.recover(SESSION, path, owners)
        return CodingExecutionResult(SESSION, "ok", 0)

    server.side_effect = resume
    assert (await agent.resume(SESSION, "task", cwd=tmp_path, model="custom", context=context)).exit_code == 0
    with pytest.raises(ConversationFailure):
        await recovery.recover(SESSION, path, owners)
    assert not store.page(SESSION, 0, 1)
    path = rollout(tmp_path / "codex", [message("assistant", "fresh"), message("user", "second")])
    await recovery.recover(SESSION, path, owners)
    assert [item.content.text for _, item in store.page(SESSION, 0, 2)] == ["fresh", "second"]
    assert [seq for seq, _ in store.page_attempt(42, 3, SESSION, 0, 2)] == [2]
    assert (await agent.resume(SESSION, "task", cwd=tmp_path, model="custom", context=context)).exit_code == 0


async def test_rebuild_replaces_only_the_damaged_session(recording, tmp_path):
    # A complete trusted rollout must replace even a nonempty, incorrectly recorded turn.
    converter, store, binding, _ = recording
    for sid in (SESSION, OTHER):
        rows = [HistoryItem(id=f"live:{i}", role="assistant", kind="message", content={"text": text})
                for i, text in enumerate(("first", "wrong"))]
        async with store.recording(sid, binding, 101, new=True) as writer:
            await writer.append(rows)
    other = list(store.export_jsonl(OTHER))
    path = rollout(tmp_path / "codex", [message("assistant", text) for text in ("first", "second")])
    old = recorded_page(store, HistoryQuery(session_id=SESSION, limit=1))[0].next_cursor
    recovery = HistoryRecovery(store, converter)
    owners = [HistoryOwner(binding, 101)]
    await recovery.recover(SESSION, path, owners)
    assert [item.content.text for _, item in store.page(SESSION, 0, 10)] == ["first", "second"]
    assert list(store.export_jsonl(OTHER)) == other
    assert store.page(SESSION, 0, 1)[0][1].id == "file:84"
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        recorded_page(store, HistoryQuery(session_id=SESSION, cursor=old))

    before = list(store.export_jsonl(SESSION))
    # A caller must not be able to publish the first row alone, even with the right owner.
    assert not hasattr(store, "rebuild")
    with pytest.raises(ConversationFailure):
        await recovery.recover(SESSION, path, [HistoryOwner(binding, 101, count=1)])
    assert list(store.export_jsonl(SESSION)) == before
    with pytest.raises(ConversationFailure):
        await recovery.recover(SESSION, path, [HistoryOwner(binding, 102)])
    assert list(store.export_jsonl(SESSION)) == before
    for records, sid in (([], SESSION), ([message("assistant", "unrelated")], OTHER)):
        path = rollout(tmp_path / "codex", records, metadata_id=sid)
        with pytest.raises(ConversationFailure):
            await recovery.recover(SESSION, path, owners)
        assert list(store.export_jsonl(SESSION)) == before
    for bad in (b'{"type":', b'broken\n'):
        path = rollout(tmp_path / "codex", [message("assistant", "partial")] * 105)
        with path.open("ab") as stream:
            stream.write(bad)
        with pytest.raises(ConversationFailure):
            await recovery.recover(SESSION, path, owners)
        assert list(store.export_jsonl(SESSION)) == before


async def test_replacement_or_cancellation_during_rebuild(recording, tmp_path, monkeypatch):
    # A replacement can arrive while a page is being linked, even after its last line was read.
    converter, store, binding, _ = recording
    path = rollout(tmp_path / "codex", [message("assistant", "new")])
    recovery = HistoryRecovery(store, converter)
    original = HistoryStore.link_batch
    started = asyncio.Event()
    release = asyncio.Event()

    async def pause(*args):
        started.set()
        await release.wait()
        return await original(*args)

    monkeypatch.setattr(HistoryStore, "link_batch", pause)
    for cancel in (True, False):
        started.clear()
        task = asyncio.create_task(recovery.recover(SESSION, path, [HistoryOwner(binding, 1)]))
        await asyncio.wait_for(started.wait(), 5)
        assert recorded_page(store, HistoryQuery(session_id=SESSION)) is None
        if cancel:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        else:
            copy = path.with_name("copy.jsonl")
            copy.write_bytes(path.read_bytes())
            copy.replace(path)
            release.set()
            with pytest.raises(ConversationFailure):
                await task
        assert recorded_page(store, HistoryQuery(session_id=SESSION)) is None
        assert not store.page(SESSION, 0, 1)


async def test_attempt_writer_excludes_rebuild_between_batches(recording, tmp_path):
    # A second caller must not replace acknowledged records while the turn is still running.
    converter, store, binding, _ = recording
    path = rollout(tmp_path / "codex", [message("assistant", "replacement")])
    recovery = HistoryRecovery(store, converter)
    with pytest.raises(RuntimeError, match="closed"):
        await store.append([])
    async with store.recording(SESSION, binding, 101) as writer:
        assert type(writer) is HistoryStore
        await writer.append(converter.convert(SESSION, event({"type": "agentMessage", "text": "first"})))
        with pytest.raises(ConversationFailure, match="query_busy"):
            await recovery.recover(SESSION, path, [HistoryOwner(binding, 101)])
        peer = HistoryStore(store.root, store.files)
        with pytest.raises(ConversationFailure, match="query_busy"):
            async with peer.recording(SESSION, binding, 102):
                pytest.fail("concurrent recording started")
        async with store.recording(OTHER, binding, 102) as other:
            await other.append([HistoryItem(id="live:other", role="assistant", kind="message", content={"text": "ok"})])
        assert peer.page_attempt(42, 102, OTHER, 0, 1)
        await writer.append(converter.convert(SESSION, event({"type": "agentMessage", "text": "last"})))
    with pytest.raises(RuntimeError, match="closed"):
        await writer.append([])
    assert [row.content.text for _, row in store.page_attempt(42, 101, SESSION, 0, 10)] == ["first", "last"]
    await recovery.recover(SESSION, path, [HistoryOwner(binding, 101)])
