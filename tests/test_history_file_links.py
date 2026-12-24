"""Outbound history rewrites destinations without changing native history or its cursors."""

import asyncio
import base64
import io
import json
import wave
from unittest.mock import AsyncMock
from urllib.parse import quote

import pytest
from pydantic import SecretStr

from app.contracts.conversation import ConversationFailure, HistoryItem, HistoryPage, HistoryQuery
from app.contracts.files import FileFailure
from app.contracts.input_images import image_ref
from app.contracts.turn_content import render_turn_message
from app.domain.models import WorkspaceBinding
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from app.worker.agents.amp import AmpCodingAgent, AmpProcessResult
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_store import HistoryRecovery, HistoryStore
from app.worker.config import WorkerSettings
from app.worker.runtime import WorkerRuntime
from app.worker.state.database import transaction
from tests.flow_fixtures import PNG_IMAGE
from tests.test_conversation_history import (
    AMP_SESSION,
    SESSION,
    import_attempt,
    message,
    response_item,
    rollout,
)
from tests.test_file_links import connected_files
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_worker_workspaces import acquire, managed_seed
from tests.test_workspace_dispatch import wait_until

LINK = "/api/files/" + "a" * 32


@pytest.fixture
def worker(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    return WorkerRuntime(WorkerSettings(
        worker_id="worker-1", worker_token=SecretStr("worker-secret"),
        serve_ws_url="wss://unused", worker_root=tmp_path / "worker",
        trusted_host_execution=False,
    ))


@pytest.mark.parametrize("kind,signature", [
    ("png", b"\x89PNG\r\n\x1a\n"), ("jpeg", b"\xff\xd8\xff"), ("webp", b"RIFF0000WEBP"),
])
async def test_user_images_and_duplicate_events_do_not_block_history(worker, tmp_path, monkeypatch, kind, signature):
    data = signature + bytes(230_000)
    url = f"data:image/{kind};base64," + base64.b64encode(data).decode()
    event = {"type": "event_msg", "payload": {"type": "user_message", "message": "See", "images": [url]}}
    item = message("user", "See [notes](notes.txt)")
    item["payload"]["content"].append({"type": "input_image", "image_url": url})
    path = rollout(tmp_path / "codex", [event, item, message("assistant", "after")])
    original = path.read_bytes()

    async def register(self, source):
        if source.name != "notes.txt":
            assert source.data == data
        return source.name

    monkeypatch.setattr(HistoryStore, "register_files", register)
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    await import_attempt(worker, path)
    page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, limit=1))
    result, = page.items
    assert result.role == "user" and page.has_more
    assert f"[notes]({LINK}#name=notes.txt)" in result.content.text
    assert f"![输入图片]({LINK}#name=" in result.content.text
    assert result.content.text.endswith(f".{kind})") and "base64" not in page.model_dump_json()
    tail = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=page.next_cursor))
    assert [item.content.text for item in tail.items] == ["after"] and path.read_bytes() == original


async def test_audio_history_survives_large_private_fields(server_runtime, tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    # Inline recordings and ignored metadata used to strand the cursor before the text after them.
    stream = io.BytesIO()
    with wave.open(stream, "wb") as audio:
        audio.setparams((1, 2, 16000, 0, "NONE", ""))
        audio.writeframes(bytes(2 * 1024 * 1024 - 44))
    data = stream.getvalue()
    block = {"type": "input_audio", "audio_url": "data:audio/wav;base64," + base64.b64encode(data).decode()}
    row = message("user", "listen")
    row["payload"]["content"].extend([block, {"type": "input_text", "text": "end"}])
    path = rollout(tmp_path / "codex", [{"private": "x" * 400000, **row}, message("assistant", "after")])
    original = path.read_bytes()
    query = HistoryQuery(attempt_id=1, session_id=SESSION, limit=1)
    root, _ = managed_seed(tmp_path)
    async with connected_files(server_runtime, root) as (worker, _, http, _frames):
        await import_attempt(worker, path, binding=await acquire(worker.workspaces, 42))
        page = await worker.read_history(query)
        first, link, last = page.items[0].content.text.splitlines()
        assert (first, last) == ("listen", "end")
        assert link.startswith("[音频](/api/files/") and link.endswith(".wav)")
        url = link.removeprefix("[音频](").split("#")[0]
        assert (await http.get(url)).content == data
        assert (await http.get(url, headers={"cf-access-jwt-assertion": "invalid"})).status_code == 401
        assert await worker.read_history(query) == page
        tail = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=page.next_cursor))
        assert tail.items[0].content.text == "after" and path.read_bytes() == original
        saved, = root.rglob("*.wav")
        with saved.open("ab") as file:
            file.write(b"x")
        assert (await http.get(url)).status_code == 413
    assert "/api/files/" not in (await worker.read_history(query)).items[0].content.text


async def test_tool_audio_mixed_with_images_and_invalid_recordings(worker, tmp_path, monkeypatch):
    # A tool can return multiple media types. Only validated files should become links.
    mp3 = bytes.fromhex("fffb9000") + bytes(413)
    def audio(data):
        return {"type": "input_audio", "audio_url": "data:audio/mpeg;base64," + base64.b64encode(data).decode()}

    image = b"\x89PNG\r\n\x1a\n" + bytes(1024 * 1024)
    output = [audio(mp3[:4]), audio(mp3), {"type": "input_text", "text": "next"},
              {"type": "input_image", "image_url": "data:image/png;base64," + base64.b64encode(image).decode()},
              audio(mp3.ljust(2 * 1024 * 1024 + 1, b"\0"))]
    path = rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
        "type": "function_call_output", "call_id": "audio", "output": output,
    }}])
    register = AsyncMock(side_effect=lambda media: media.name)
    monkeypatch.setattr(HistoryStore, "register_files", register)
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    await import_attempt(worker, path)
    item, = (await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))).items
    assert item.call_id == "audio" and item.kind == "tool_result"
    bad, sound, text, picture, large = item.content.text.splitlines()
    assert bad == large == "[audio]" and text == "next"
    assert sound.startswith(LINK) and sound.endswith(".mp3") and picture.endswith(".png")
    assert {call.args[0].data for call in register.await_args_list} == {image, mp3}


async def test_composer_image_and_bad_attachment_preserve_history_limits(worker, tmp_path):
    url = "data:image/jpeg;base64," + base64.b64encode(b"\xff\xd8\xff" + bytes(900_000)).decode()
    item = message("user", image_ref(url))
    item["payload"]["content"].insert(0, {"type": "input_image", "image_url": url})
    bad = message("user", "still readable")
    bad["payload"]["content"].append({"type": "input_image", "image_url": "data:image/png;base64," + "!" * 300_000})
    await import_attempt(worker, rollout(tmp_path / "codex", [item, bad, message("assistant", "after")]))
    query = HistoryQuery(attempt_id=1, session_id=SESSION)
    page = await worker.read_history(query)
    assert [i.content.text for i in page.items] == ["[image]\n" + image_ref(url), "still readable\n[image]", "after"]
    item["payload"]["content"].append({"type": "input_text", "text": "x" * 300_000})
    with pytest.raises(ConversationFailure, match="history_limit"):
        await import_attempt(worker, rollout(tmp_path / "codex", [item]))


async def test_oversized_tool_screenshots_use_local_file_registration(worker, tmp_path, monkeypatch):
    # Three screenshots in one tool result used to strand the cursor before the next message.
    images = [b"\x89PNG\r\n\x1a\n" + bytes([i]) * 70_000 for i in range(3)]
    # Repeated sightings occupy spans in the text but only one file slot.
    sequence = [images[0]] * 16 + images[1:]
    output = [{"type": "input_text", "text": "[untrusted](file:///private/log)"},
              *({"type": "input_image", "image_url": "data:image/png;base64," + base64.b64encode(data).decode()}
                for data in sequence)]
    path = rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
        "type": "custom_tool_call_output", "call_id": "capture", "output": output,
    }}, message("assistant", "after screenshots")])
    original = path.read_bytes()
    registered = {}

    media = {}
    async def register(self, source):
        media[source.name] = source.data
        return source.name

    async def publish(handle):
        registered[handle] = media[handle]
        return "/api/files/" + handle

    monkeypatch.setattr(HistoryStore, "register_files", register)
    monkeypatch.setattr(worker, "publish_files", publish)
    await import_attempt(worker, path)
    query = HistoryQuery(attempt_id=1, session_id=SESSION, limit=1)
    masked = await worker.read_history(query.model_copy(update={"read_only": True}))
    assert not registered and "capture" not in masked.model_dump_json() and "private" not in masked.model_dump_json()
    assert not list(worker.settings.worker_root.rglob("*.png"))
    first = await worker.read_history(query)
    result, = first.items
    assert result.call_id == "capture" and result.kind == "tool_result"
    label, *links = result.content.text.splitlines()
    assert label == "[untrusted](file:///private/log)"
    assert [registered[url.removeprefix("/api/files/").split("#")[0]] for url in links] == sequence
    assert len(registered) == 3 and len(first.model_dump_json()) < 4096
    assert await worker.read_history(query) == first
    tail = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=first.next_cursor))
    assert [item.content.text for item in tail.items] == ["after screenshots"]
    assert not tail.has_more and path.read_bytes() == original


async def test_only_message_markdown_destinations_are_registered(worker, tmp_path, monkeypatch):
    # One target occurs in prose, code, a label, and real inline/reference/image links.
    # Replacing strings globally would expose the code-only files and corrupt the other text.
    target = tmp_path / ".amp/in/artifacts/报告 (100%).md"
    escaped = str(target).replace(" ", "%20").replace("(", r"\(").replace(")", r"\)")
    uri = target.as_uri()
    text = (
        f"裸路径 {target}\r\n\r\n"
        f"[{target}]({escaped} \"报告标题\")\r\n\r\n"
        f"![图片](<{uri}> '原题')\r\n\r\n"
        f"> - [引用][报告]\r\n>\r\n> [报告]:\r\n>   <{uri}> \"标题\"\r\n\r\n"
        f"Unicode 分隔\u2028仍在同一行 [文件](<{uri}>)\r\n\r\n"
        "`[代码](/tmp/code)`\r\n\r\n```md\r\n[围栏](/tmp/fence)\r\n```\r\n\r\n"
        "\\[转义](/tmp/escaped)\r\n\r\n"
        "[外链](https://example.test/tmp/external) [相对](./local.md)\r\n\r\n"
        "[远程文件](file://other-host/tmp/remote)\r\n\r\n"
        "脚注[^n]\r\n\r\n[^n]: 内容 [脚注文件](/tmp/footnote)\r\n\r\n"
        "    第二段 [文件](/tmp/footnote-two)\r\n\r\n"
        "    [脚注定义]: /tmp/footnote-definition\r\n\r\n"
        "[正文引用脚注里的定义][脚注定义]\r\n"
    )
    source = rollout(tmp_path / "codex", [message("assistant", text), message("system", "[系统](/tmp/system)")])

    async def register(self, path):
        if not path.is_absolute() or path == target.with_name("报告"):
            raise FileFailure("file_not_found")
        assert path == target
        return path.name

    monkeypatch.setattr(HistoryStore, "register_files", register)
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    await import_attempt(worker, source)
    page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    named = LINK + "#name=%E6%8A%A5%E5%91%8A%20%28100%25%29.md"
    expected = text.replace(f"]({escaped} ", f"]({named} ").replace(f"<{uri}>", f"<{named}>")
    assert page.items[0].content.text == expected
    assert page.items[1].content.text == "[系统](/tmp/system)"
    assert json.loads(source.read_text().split("\n")[1])["payload"]["content"][0]["text"] == text


async def test_codex_relative_file_links_use_session_workspace_on_each_page(worker, tmp_path, monkeypatch):
    managed_seed(tmp_path)
    binding = await acquire(worker.workspaces, 42)
    cwd = (await worker.workspaces.get(binding)).path
    target = cwd / "local notes.md"
    target.write_text("inside")
    outside = tmp_path / "outside.md"
    outside.write_text("outside")
    (cwd / "escape.md").symlink_to(outside)
    text = (
        "[explicit](./local%20notes.md) [plain](local%20notes.md)\n\n"
        "[ref][local]\n\n[local]: ./local%20notes.md\n\n"
        "[outside](../outside.md) [symlink](./escape.md) [missing](./missing.md) "
        "[external](https://example.test/local%20notes.md) [anchor](#here)"
    )
    source = rollout(tmp_path / "codex", [message("assistant", text)] * 2, cwd=cwd)
    original = source.read_bytes()
    publish = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "publish_files", publish)
    await import_attempt(worker, source, binding=binding)
    query = HistoryQuery(attempt_id=1, session_id=SESSION, limit=1)
    first = await worker.read_history(query)
    second = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, cursor=first.next_cursor, limit=1))
    named = LINK + "#name=local%20notes.md"
    expected = text.replace("./local%20notes.md", named).replace("](local%20notes.md)", f"]({named})")
    assert first.items[0].content.text == second.items[0].content.text == expected
    assert first.has_more and not second.has_more
    assert publish.await_count == 2
    assert publish.await_args_list[0] == publish.await_args_list[1]
    assert type(first) is HistoryPage  # Only the public page leaves the worker.
    assert str(cwd) not in first.model_dump_json()
    assert source.read_bytes() == original

    source.unlink()
    assert (await worker.read_history(query)).items[0].content.text == expected


async def test_amp_repeat_and_next_page_keep_native_cursor_and_cache(worker, monkeypatch):
    # Browsing old Amp sessions must work on a Codex worker with no current assignment.
    assert worker.executions == {}
    first_text = "[报告](/tmp/report%23draft.md)"
    payload = {"id": AMP_SESSION, "messages": [
        {"protocolMessageID": "one", "role": "assistant", "content": [{"type": "text", "text": first_text}]},
        {"protocolMessageID": "two", "role": "user", "content": [{"type": "text", "text": "second"}]},
    ]}

    async def export(*args, **kwargs):
        kwargs["stream_stdout"](json.dumps(payload).encode())
        return AmpProcessResult(stdout=b"", stderr=b"", exit_code=0)

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    monkeypatch.setattr(worker, "register_file", AsyncMock(return_value=LINK))
    query = HistoryQuery(session_id=AMP_SESSION, limit=1)
    readonly = query.model_copy(update={"read_only": True})
    assert (await worker.read_history(readonly)).status == "not_found"
    native = await asyncio.to_thread(worker._agents["amp"].read_history, query)
    assert (await worker.read_history(readonly)).items[0].content.text == first_text
    page = await worker.read_history(query)
    assert page.items[0].content.text == f"[报告]({LINK}#name=report%23draft.md)"
    assert page.next_cursor == native.next_cursor
    assert native.items[0].content.text == first_text
    assert await asyncio.to_thread(worker._agents["amp"].read_history, query) == native
    assert await worker.read_history(query) == page
    following = await worker.read_history(HistoryQuery(session_id=AMP_SESSION, cursor=page.next_cursor))
    assert following.items[0].content.text == "second"


@pytest.mark.parametrize("history_backend", ["codex", "amp"])
@pytest.mark.parametrize("directory", ["attachments", "temporary-files"])
async def test_private_amp_images_register_without_downloading_or_trusting_source(
    worker, tmp_path, monkeypatch, history_backend, directory,
):
    # Both uploaded attachments and thread_file_url screenshots require Amp auth even before expiry.
    url = f"https://ampcode.com/user-content/{directory}/" + "b" * 64 + "-screen.png"
    sentinel = tmp_path / "do-not-expose.txt"
    sentinel.write_text("not an image")
    full = url + "#amp-media-source=" + quote(sentinel.as_uri(), safe="")
    text = f'![截图](<{full}> "标题")\n\n[图片][ref]\n\n[ref]: <{url}>\n\n`![代码]({full})`'
    payload = {"id": AMP_SESSION, "messages": [
        {"protocolMessageID": "one", "role": "assistant", "content": [{"type": "text", "text": text}]},
    ]}

    async def export(*args, **kwargs):
        kwargs["stream_stdout"](json.dumps(payload).encode())
        return AmpProcessResult(stdout=b"", stderr=b"", exit_code=0)

    async def register(source, backend):
        assert source == url and backend == "amp"
        return LINK

    monkeypatch.setattr(AmpCodingAgent, "run_process", staticmethod(export))
    monkeypatch.setattr(worker, "register_file", register)
    if history_backend == "codex":
        await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", text)]))
        monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    session_id = AMP_SESSION if history_backend == "amp" else SESSION
    query = HistoryQuery(attempt_id=1, session_id=session_id)
    native = await asyncio.to_thread(worker._agents[history_backend].read_history, query)
    page = await worker.read_history(query)
    named = f"{LINK}#name=screen.png"
    assert page.items[0].content.text == text.replace(f"<{full}>", f"<{named}>").replace(
        f"<{url}>", f"<{named}>",
    )
    assert page.next_cursor == native.next_cursor
    assert native.items[0].content.text == (text if history_backend == "amp" else text.replace(f"<{full}>", "<attachment:0>").replace(f"<{url}>", "<attachment:0>"))


async def test_revision_context_and_request_register_only_rendered_images(worker, tmp_path, monkeypatch):
    url = "https://ampcode.com/user-content/temporary-files/" + "b" * 64 + "-preview.png"
    # A literal CDATA terminator in a fenced example must not end the fold or register the example.
    background = f"Review the example:\n\n```md\n]]>\n![example](/private/example)\n```\n\n![previous]({url})"
    prompt = render_turn_message(background, f"![current]({url})")
    await import_attempt(worker, rollout(tmp_path / "codex", [message("user", prompt)]))
    register = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "publish_files", register)
    page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    assert page.items[0].content.text == prompt.replace(url, f"{LINK}#name=preview.png")
    register.assert_awaited_once()


async def test_registration_deadline_and_failure_keep_partial_text(worker, tmp_path, monkeypatch):
    monkeypatch.setattr("app.worker.runtime.HISTORY_TIMEOUT", 0.1, raising=False)
    text = "[好](/tmp/good) [失败](/tmp/missing) [慢](/tmp/slow)"
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(side_effect=lambda path: path.name))
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", text)]))
    cancelled = asyncio.Event()

    async def register(handle):
        if handle == "missing":
            raise FileFailure("file_not_found")
        if handle == "slow":
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        return LINK

    monkeypatch.setattr(worker, "publish_files", register)
    page = await asyncio.wait_for(worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION)), 1)
    assert page.items[0].content.text == f"[好]({LINK}#name=good) [失败](attachment:1) [慢](attachment:2)"
    assert cancelled.is_set()


async def test_expanding_short_links_never_overflows_item_or_page(worker, tmp_path, monkeypatch):
    text = "中" * (8192 - len("[x](/x)")) + "[x](/x)"
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(side_effect=lambda path: path.name))
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", text), message("user", "[ok](/x)")]))
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    assert page.items[0].content.text == text.replace("(/x)", f"({LINK}#name=x)")
    assert page.items[1].content.text == f"[ok]({LINK}#name=x)"
    assert not page.items[0].truncated

    # A nearly full UTF-8 source page cannot grow just because each item has space.
    body = "中" * 2600 + " [x](/x)" * 35
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", body)] * 40))
    query = HistoryQuery(attempt_id=1, session_id=SESSION)
    native = await asyncio.to_thread(worker._agents["codex"].read_history, query)
    page = await worker.read_history(query)
    assert [item.id for item in page.items] == [item.id for item in native.items]
    assert page.next_cursor == native.next_cursor
    assert sum(len(item.model_dump_json().encode()) for item in page.items) <= 256 * 1024
    texts = "".join(item.content.text for item in page.items)
    assert LINK in texts and "](attachment:0)" in texts


async def test_file_count_and_duplicate_targets_are_bounded(worker, tmp_path, monkeypatch):
    text = "[relative](./missing) " + " ".join(f"[{i}](/tmp/file-{i})" for i in range(17))
    text += " [重复](file:///tmp/file-0)"
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(side_effect=lambda path: path.name))
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", text)]))
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    assert page.items[0].content.text.count(LINK) == 17
    assert "[relative](./missing)" in page.items[0].content.text
    assert "[16](/tmp/file-16)" in page.items[0].content.text


@pytest.mark.parametrize("relative", [False, True])
async def test_uploaded_history_and_refresh_use_real_registered_files(
    store, remote_flow, tmp_path, monkeypatch, relative,
):
    # First archive a missing file, then make it available. An EOF-only refresh
    # would never revisit those messages or repair their file links.
    flow, runtime, _github, worker, agent = remote_flow
    destination = "./report.md" if relative else "report.md"
    text = f"[报告](<{destination}>)"
    source = rollout(tmp_path / "codex", [message("assistant", text)] * 53)
    finish = agent.finish

    async def finish_session(context):
        result = await finish(context)
        result.session_id = SESSION
        return result

    monkeypatch.setattr(agent, "finish", finish_session)
    async with remote_connection(runtime, worker):
        await wait_until(lambda: store.flows.get_flow(flow.id).state.value == "review"
                         and worker.executions[flow.id].state.load().acknowledged)
        binding = worker.executions[flow.id].state.load().workspace
        path = (await worker.workspaces.get(binding)).path / "report.md"
        path.write_text("# 报告\n\n内容 100%\n")
        await import_attempt(worker, source, flow.required_attempt_id, binding=binding)
        publish = worker.publish_files
        jobs_before = store.jobs.list_jobs(flow.id)
        console = ConsoleStore(store.database)
        archive = ActivityStore(store.database)
        for available in (False, True):
            monkeypatch.setattr(worker, "publish_files", publish if available else AsyncMock(side_effect=FileFailure("query_timeout")))
            console.request_sync(flow.id, active_only=False)
            for number in range(2):
                with store.connection() as connection:
                    connection.execute("UPDATE console_sync SET pending=FALSE WHERE source='github'")
                    connection.execute("UPDATE console_sync SET next_at=now() WHERE source='worker'")
                claim = runtime.console.store.claim()
                assert claim is not None and claim.source == "worker"
                if number == 0:
                    assert claim.cursor is None
                await runtime.console.handle(claim)
            current = archive.page(flow.id, limit=50)
            assert current.total == 53
            assert not runtime.console.store.claim()
            if not available:
                assert current.items[0].body == text.replace(destination, "attachment:0")
                continue
            rewritten = current.items[0].body
            assert rewritten.startswith("[报告](</api/files/")
            link_id = rewritten.removeprefix("[报告](</api/files/").removesuffix(">)").split("#")[0]
            assert rewritten.endswith("#name=report.md>)")
            assert len(link_id) == 32
            assert await runtime.files.read(link_id) == path.read_bytes()
            assert all(item.body == rewritten for item in current.items)
            assert archive.page(flow.id, snapshot=current.snapshot, cursor=current.next_cursor,
                                limit=50).items[-1].body == rewritten
        assert store.jobs.list_jobs(flow.id) == jobs_before
        assert len(agent.started) == 1


async def test_absolute_checkout_link_requires_original_session(worker, tmp_path, monkeypatch):
    # Absolute links in a transcript must not expose another managed checkout.
    managed_seed(tmp_path)
    binding = await acquire(worker.workspaces, 42)
    cwd = (await worker.workspaces.get(binding)).path
    other = tmp_path / "other"
    other.mkdir()
    for directory in (cwd, other):
        (directory / "report").write_text(directory.name)
    text = f"[ok]({cwd}/report) [other]({other}/report)"
    source = rollout(tmp_path / "codex", [message("assistant", text)], cwd=cwd)
    await import_attempt(worker, source, binding=binding)
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, limit=1))
    assert page.items[0].content.text == text.replace(f"{cwd}/report", LINK + "#name=report")


_BINDING = WorkspaceBinding(workspace="a" * 32, generation=1, repository="owner/repo", flow_id=42)


async def test_live_and_recovered_history_share_visibility_and_redaction(worker, tmp_path):
    secrets = ("turn-secret",)
    converter = CodexHistoryConverter(secrets)
    store = worker.history_store
    items = [
        {"type": "agentMessage", "phase": "analysis", "text": "private"},
        {"type": "userMessage", "content": [{"type": "inputText", "text": "run turn-secret"}]},
        {"type": "commandExecution", "id": "cmd", "command": "echo turn-secret", "aggregatedOutput": "turn-secret"},
    ]
    async with store.recording(_BINDING, 1) as writer:
        for item in items:
            await writer.append(converter.convert(SESSION, {
                "method": "item/completed", "params": {"threadId": SESSION, "turnId": "t", "item": item},
            }))
        await writer.append(converter.convert(SESSION, {
            "method": "turn/completed", "params": {"threadId": SESSION, "turn": {"id": "t", "items": items}},
        }))

    def exported():
        return [HistoryItem.model_validate_json(line).model_dump(exclude={"id"}) for line in store.export_jsonl(1)]

    live = exported()
    assert [(row["kind"], row["call_id"]) for row in live] == [
        ("message", None), ("tool_call", "cmd"), ("tool_result", "cmd"),
    ]
    assert live[0]["content"]["text"] == "run [REDACTED]"
    assert "turn-secret" not in json.dumps(live)
    path = rollout(tmp_path / "codex", [
        response_item("message", phase="analysis", role="assistant", content=[{"type": "output_text", "text": "private"}]),
        message("user", "run turn-secret"),
        response_item("function_call", call_id="cmd", name="commandExecution",
                      arguments=json.dumps({"command": "echo turn-secret", "cwd": None})),
        response_item("function_call_output", call_id="cmd", output="turn-secret"),
    ])
    history = CodexHistory(CodexRollouts(), secrets=secrets)
    await HistoryRecovery(store, history).recover(path, (_BINDING, 1))
    # Only the live stream supplies a receipt time for these untimestamped events.
    assert all(row["timestamp"] for row in live)
    assert exported() == [dict(row, timestamp=None) for row in live]


@pytest.mark.parametrize("recover", [False, True])
async def test_tool_image_follows_redacted_text_in_stored_history(server_runtime, tmp_path, monkeypatch, recover):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    root, _ = managed_seed(tmp_path)
    encoded = PNG_IMAGE.split(",", 1)[1]
    secrets = ("turn-secret",)
    async with connected_files(server_runtime, root) as (worker, _, http, _frames):
        store = worker.history_store
        binding = await acquire(worker.workspaces, 42)
        if recover:
            path = rollout(tmp_path / "codex", [
                response_item("function_call_output", call_id="cmd", output=[
                    {"type": "output_text", "text": "see turn-secret"},
                    {"type": "input_image", "image_url": PNG_IMAGE},
                ]),
            ])
            history = CodexHistory(CodexRollouts(), secrets=secrets)
            await HistoryRecovery(store, history).recover(path, (binding, 1))
        else:
            item = {"type": "mcpToolCall", "id": "cmd", "tool": "render", "result": {"content": [
                {"type": "text", "text": "see turn-secret"},
                {"type": "image", "mimeType": "image/png", "data": encoded},
            ]}}
            event = {"method": "item/completed", "params": {"threadId": SESSION, "turnId": "t", "item": item}}
            async with store.recording(binding, 1) as writer:
                await writer.append(CodexHistoryConverter(secrets).convert(SESSION, event))
        exported = b"".join(store.export_jsonl(1))
        assert b"turn-secret" not in exported and encoded.encode() not in exported
        _, item = store.page_attempt(42, 1, 0, 10)[-1]
        text, marker = item.content.text.splitlines()
        assert text == "see [REDACTED]"
        with transaction(store.root) as db:
            handle, = db.execute("SELECT handle FROM history_attachments WHERE flow_id=42 AND attempt_id=1 AND link=?",
                                 (marker,)).fetchone()
        link = await worker.publish_files(handle)
        assert (await http.get(link)).content == base64.b64decode(encoded)


async def test_attempt_history_is_independent_of_session_queries(worker, tmp_path):
    store = worker.history_store
    item = HistoryItem(id="live:1", role="assistant", kind="message", content={"text": "local"})
    for attempt in (1, 2):
        async with store.recording(_BINDING, attempt) as writer:
            await writer.append([item, item])
        assert store.page_attempt(42, attempt, 0, 10) == [(1, item)]
        assert list(store.export_jsonl(attempt)) == [item.model_dump_json().encode() + b"\n"]
    assert not list(store.export_jsonl(3))
    query = HistoryQuery(attempt_id=1, session_id=SESSION)
    assert (await worker.read_history(query)).items[0].content.text == "local"
    path = rollout(tmp_path / "codex", [message("assistant", "native")])
    assert (await worker.read_history(query)).items[0].content.text == "local"
    recovery = HistoryRecovery(store, CodexHistory(CodexRollouts()))
    async with store.recording(_BINDING, 2):
        with pytest.raises(ConversationFailure, match="query_busy"):
            await recovery.recover(path, (_BINDING, 1))
    await recovery.recover(path, (_BINDING, 1))
    path.unlink()
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        await recovery.recover(path, (_BINDING, 1))
    assert store.page_attempt(42, 1, 0, 10)[0][1].content.text == "native"
    assert store.page_attempt(42, 2, 0, 10) == [(1, item)]
    assert (await worker.read_history(query)).items[0].content.text == "native"
    assert (await worker.read_history(HistoryQuery(attempt_id=3, session_id=SESSION))).status == "not_found"


async def test_recovery_rolls_back_the_attempt_on_insert_failure(worker, tmp_path):
    store = worker.history_store
    recovery = HistoryRecovery(store, CodexHistory(CodexRollouts()))
    path = rollout(tmp_path / "codex", [message("assistant", "old")])
    await recovery.recover(path, (_BINDING, 1))
    before = list(store.export_jsonl(1))
    path = rollout(tmp_path / "codex", [message("assistant", "new"), message("assistant", "more")])
    with transaction(store.root, write=True) as db:
        db.execute("""CREATE TRIGGER fail_second BEFORE INSERT ON history_items WHEN NEW.seq=2
                      BEGIN SELECT RAISE(ABORT, 'failed'); END""")
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        await recovery.recover(path, (_BINDING, 1))
    assert list(store.export_jsonl(1)) == before


async def test_legacy_import_key_is_read_without_rewriting_export(worker):
    store = worker.history_store
    item = HistoryItem(id="file:" + "a" * 64 + ":84", role="assistant", kind="message", content={"text": "old"})
    with transaction(store.root, write=True) as db:
        # Upgrade an existing session without changing its native identity or attachment ownership.
        db.execute("DROP TABLE history_attachments")
        db.execute("DROP TABLE history_items")
        db.execute("CREATE TABLE history_items(session_id,seq,flow_id,attempt_id,source_key,item)")
        db.execute("CREATE TABLE history_attachments(session_id,seq,position,name,media_type,handle,link)")
        db.execute("INSERT INTO history_items VALUES (?,1,42,1,?,?)", (SESSION, item.id, item.model_dump_json()))
        db.execute("INSERT INTO history_attachments VALUES (?,1,0,'a','text/plain','h','link')", (SESSION,))
        db.execute("PRAGMA user_version=6")
        db.execute("INSERT INTO kv VALUES (?, '1')", (f"history/recorded/{SESSION}",))
    with transaction(store.root) as db:
        assert tuple(db.execute("SELECT flow_id,attempt_id,seq FROM history_attachments").fetchone()) == (42, 1, 1)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    assert HistoryItem.model_validate_json(next(store.export_jsonl(1))) == item


async def test_expanded_redactions_fit_history_contract(worker, tmp_path, monkeypatch):
    # A newly configured credential can expand previously valid fields beyond their wire bounds.
    secret = "xyz"
    tool = secret * 85
    normal_id = "normal"
    timestamp = secret * 21
    source = rollout(tmp_path / "codex", [{"type": "response_item", "timestamp": timestamp, "payload": {
        "type": "function_call", "name": tool, "call_id": normal_id, "arguments": secret,
    }}])
    await import_attempt(worker, source)
    monkeypatch.setenv("AGENTFLOW_PUSH_TOKEN", secret)
    for read_only in (False, True):
        page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION, read_only=read_only))
        entry, = HistoryPage.model_validate_json(page.model_dump_json()).items
        assert entry.kind == "tool_call" and entry.call_id and entry.timestamp
        assert secret not in page.model_dump_json()
        if not read_only:
            assert entry.content.name and entry.content.arguments == "[REDACTED]"


async def test_invalid_final_history_page_is_a_query_failure(worker, monkeypatch):
    # A bad post-publication field must not escape to the connection driver.
    query = HistoryQuery(attempt_id=1, session_id=SESSION)
    bad = HistoryItem(id="bad", role="assistant", kind="message", content={"text": "content"})
    bad.timestamp = "x" * 65
    monkeypatch.setattr(worker, "_publish_history", AsyncMock(side_effect=[
        HistoryPage(session_id=SESSION, items=[bad]), HistoryPage(session_id=SESSION),
    ]))
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        await worker.read_history(query)
    assert (await worker.read_history(query)).items == []


async def test_unsafe_tool_ids_have_only_fixed_summaries(worker, tmp_path, monkeypatch):
    # Results arrive in reverse order. A shared redaction placeholder would pair the wrong call.
    ids = ["a-secret", "b-secret", "[REDACTED]"]
    ids.append("x" * 257)
    entries = [(key, "tool_call") for key in ids] + [(key, "tool_result") for key in reversed(ids)]
    source = rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
        "type": "function_call" if kind == "tool_call" else "function_call_output",
        "name": "private", "arguments": "private", "output": "private", "call_id": key,
    }} for key, kind in entries])
    await import_attempt(worker, source)
    monkeypatch.setenv("AGENTFLOW_PUSH_TOKEN", "secret")
    page = await worker.read_history(HistoryQuery(attempt_id=1, session_id=SESSION))
    assert [(item.kind, item.call_id, item.content.model_dump(exclude_none=True)) for item in page.items] == [
        (kind, None, {"text": kind}) for _, kind in entries
    ]
