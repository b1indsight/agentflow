"""Outbound history rewrites destinations without changing native history or its cursors."""

import asyncio
import base64
import hashlib
import io
import json
import sqlite3
import wave
from unittest.mock import AsyncMock, Mock
from urllib.parse import quote

import pytest

from app.contracts.conversation import (
    ConversationFailure,
    HistoryItem,
    HistoryPage,
    HistoryQuery,
)
from app.contracts.files import FileFailure
from app.contracts.input_images import image_ref
from app.contracts.turn_content import render_turn_message
from app.domain.models import WorkspaceBinding
from app.persistence.activity import ActivityStore
from app.persistence.console import ConsoleStore
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.codex.history import CodexHistory, CodexRollouts
from app.worker.agents.history_links import MAX_LINKED_PAGE_BYTES
from app.worker.agents.history_store import HistoryRecovery, HistoryStore
from app.worker.native_history import HistoryPage as NativePage
from app.worker.native_history import HistoryQuery as NativeQuery
from app.worker.runtime import WorkerRuntime
from app.worker.state.database import transaction
from app.worker.state.sessions import bind_session
from tests.flow_fixtures import PNG_IMAGE
from tests.test_conversation_history import (
    AMP_SESSION,
    SESSION,
    import_attempt,
    message,
    response_item,
    rollout,
    stub_amp_export,
)
from tests.test_file_links import connected_files
from tests.test_remote_e2e import remote_connection
from tests.test_remote_e2e import remote_flow as remote_flow  # noqa: PLC0414
from tests.test_worker_workspaces import acquire, managed_seed
from tests.test_workspace_dispatch import wait_until
from tests.worker_fixtures import worker_settings
from tests.worker_storage import legacy_executions

LINK = "/api/files/" + "a" * 32


@pytest.fixture
def worker(tmp_path, monkeypatch):
    monkeypatch.setenv("CODEX_HOME", str(tmp_path / "codex"))
    return WorkerRuntime(worker_settings(tmp_path / "worker", trusted_host_execution=False))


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
    page = await worker.read_history(HistoryQuery(attempt_id=1, limit=1))
    result, = page.items
    assert result.role == "user" and page.has_more
    assert f"[notes]({LINK}#name=notes.txt)" in result.content.text
    assert f"![输入图片]({LINK}#name=" in result.content.text
    assert result.content.text.endswith(f".{kind})") and "base64" not in page.model_dump_json()
    tail = await worker.read_history(HistoryQuery(attempt_id=1, cursor=page.next_cursor))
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
    query = HistoryQuery(attempt_id=1, limit=1)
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
        tail = await worker.read_history(HistoryQuery(attempt_id=1, cursor=page.next_cursor))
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
    item, = (await worker.read_history(HistoryQuery(attempt_id=1))).items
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
    query = HistoryQuery(attempt_id=1)
    page = await worker.read_history(query)
    assert [i.content.text for i in page.items] == ["[image]\n" + image_ref(url), "still readable\n[image]", "after"]
    item["payload"]["content"].append({"type": "input_text", "text": "x" * 1_100_000})
    await import_attempt(worker, rollout(tmp_path / "codex", [item]))
    stored, = worker.history_store.export_jsonl(1)
    assert json.loads(stored)["content"]["text"] == "[image]\n" + image_ref(url) + "\n" + "x" * 1_100_000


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
        public = f"{list(media).index(handle):032x}"
        registered[public] = media[handle]
        return "/api/files/" + public

    monkeypatch.setattr(HistoryStore, "register_files", register)
    monkeypatch.setattr(worker, "publish_files", publish)
    await import_attempt(worker, path)
    query = HistoryQuery(attempt_id=1, limit=1)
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
    tail = await worker.read_history(HistoryQuery(attempt_id=1, cursor=first.next_cursor))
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
    page = await worker.read_history(HistoryQuery(attempt_id=1))
    named = LINK + "#name=%E6%8A%A5%E5%91%8A%20%28100%25%29.md"
    expected = text.replace(f"]({escaped} ", f"]({named} ").replace(f"<{uri}>", f"<{named}>")
    assert page.items[0].content.text == expected
    assert page.items[1].content.text == "[系统](/tmp/system)"
    assert json.loads(source.read_text().split("\n")[1])["payload"]["content"][0]["text"] == text


@pytest.mark.parametrize("recover", [False, True])
async def test_coding_result_is_one_linked_history_message(worker, tmp_path, monkeypatch, recover):
    managed_seed(tmp_path)
    binding = await acquire(worker.workspaces, 42)
    cwd = worker.workspaces.get(binding).path
    target = cwd / "报告.md"
    target.write_text("本周结果")
    (cwd / "private.md").write_text("review metadata")
    artifact = "[模拟器](artifact:0123456789abcdef0123456789abcdef)"
    raw = json.dumps({
        "finish": {"message": f"查看 [报告](./报告.md)\n\n{artifact}"},
        "summary": "完成\n\n文件 ./报告.md，示例 `./private.md`。",
        "addressed": [{"item_id": 1, "version": 1, "comment_id": 1, "note": "[备注](private.md)"}],
        "deferred": [],
    })
    if recover:
        source = rollout(tmp_path / "codex", [message("assistant", raw)], cwd=cwd)
        await import_attempt(worker, source, binding=binding)
    else:
        converter = CodexHistoryConverter(())
        item = {"type": "agentMessage", "id": "final", "text": raw}
        async with worker.history_store.recording(binding, 1) as writer:
            await writer.append(converter.convert(SESSION, {
                "method": "item/completed", "params": {"threadId": SESSION, "turnId": "t", "item": item},
            }))
            await writer.append(converter.convert(SESSION, {
                "method": "turn/completed", "params": {"threadId": SESSION, "turn": {"id": "t", "items": [item]}},
            }))

    (stored, [ref]), = worker.history_store.export_jsonl(1, with_attachments=True)
    assert json.loads(stored)["content"]["text"].startswith(f"查看 [报告]({ref.link})\n\n{artifact}\n\n完成")
    assert await worker.files.read(ref.handle) == target.read_bytes()
    publish = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "publish_files", publish)
    query = HistoryQuery(attempt_id=1)
    page = await worker.read_history(query)
    reply, = page.items
    named = f"{LINK}#name={quote(target.name)}"
    assert reply.content.text == f"查看 [报告]({named})\n\n{artifact}\n\n完成\n\n文件 [报告.md]({named})，示例 `./private.md`。"
    publish.assert_awaited_once_with(ref.handle)
    assert await worker.read_history(query) == page


async def test_amp_result_preserves_only_the_public_reply_and_registers_its_file(worker, monkeypatch):
    raw = json.dumps({"summary": "[报告](report.md)", "addressed": [], "deferred": [], "input_request": "确认？"})
    stub_amp_export(monkeypatch, [
        {"protocolMessageID": "one", "role": "assistant", "content": [{"type": "text", "text": raw}]},
    ])
    bind_session(worker.settings.worker_root, 1, AMP_SESSION)
    monkeypatch.setattr(worker, "register_file", AsyncMock(return_value=LINK))
    reply, = (await worker.read_history(HistoryQuery(attempt_id=1))).items
    assert reply.content.text == f"[报告]({LINK}#name=report.md)\n\n确认？"


async def test_history_prose_links_use_the_original_workspace(worker, tmp_path, monkeypatch):
    # A sentence-ending punctuation mark used to hide the file from registration.
    managed_seed(tmp_path)
    binding = await acquire(worker.workspaces, 42)
    cwd = worker.workspaces.get(binding).path
    target = cwd / "报告.md"
    target.write_text("本周结果")
    (cwd / "demo.md").write_text("code only")
    url = "https://example.org/doc?q=1#intro"
    text = f'参考 {url}，详见 ./报告.md。示例 `./demo.md` [完整报告](./报告.md "下载")'
    source = rollout(tmp_path / "codex", [
        message("assistant", text),
        message("user", f"({target.as_uri()}) ./missing.md \n\n```\n{url} ./demo.md\n```"),
    ], cwd=cwd)
    original = source.read_bytes()
    await import_attempt(worker, source, binding=binding)
    publish = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "publish_files", publish)
    query = HistoryQuery(attempt_id=1)
    await worker.read_history(query.model_copy(update={"read_only": True}))
    publish.assert_not_awaited()
    page = await worker.read_history(query)
    named = f"{LINK}#name={quote(target.name)}"
    assert page.items[0].content.text == (
        f'参考 [{url}]({url})，详见 [报告.md]({named})。示例 `./demo.md` [完整报告]({named} "下载")'
    )
    assert page.items[1].content.text == f"([报告.md]({named})) ./missing.md \n\n```\n{url} ./demo.md\n```"
    publish.assert_awaited_once()
    handle = publish.await_args.args[0]
    assert await worker.files.read(handle) == target.read_bytes()
    assert await worker.read_history(query) == page
    assert source.read_bytes() == original

    replacement = await acquire(worker.workspaces, 43, previous=binding)
    (worker.workspaces.get(replacement).path / target.name).write_text("其他任务")
    with pytest.raises(FileFailure):
        await worker.files.read(handle)


async def test_codex_relative_file_links_use_session_workspace_on_each_page(worker, tmp_path, monkeypatch):
    managed_seed(tmp_path)
    binding = await acquire(worker.workspaces, 42)
    cwd = worker.workspaces.get(binding).path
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
    query = HistoryQuery(attempt_id=1, limit=1)
    first = await worker.read_history(query)
    second = await worker.read_history(HistoryQuery(attempt_id=1, cursor=first.next_cursor, limit=1))
    named = LINK + "#name=local%20notes.md"
    expected = text.replace("./local%20notes.md", named).replace("](local%20notes.md)", f"]({named})")
    assert first.items[0].content.text == second.items[0].content.text == expected
    assert first.has_more and not second.has_more
    local_id = publish.await_args_list[0].args[0]
    stored = next(worker.history_store.export_jsonl(1))
    assert json.loads(stored)["content"]["text"] == expected.replace(LINK, f"/api/files/{local_id}")
    assert local_id not in first.model_dump_json()
    assert publish.await_count == 2
    assert publish.await_args_list[0] == publish.await_args_list[1]
    assert type(first) is HistoryPage  # Only the public page leaves the worker.
    assert str(cwd) not in first.model_dump_json()
    assert source.read_bytes() == original

    source.unlink()
    assert (await worker.read_history(query)).items[0].content.text == expected
    publish.return_value = "/api/files/" + "f" * 32
    refreshed = await worker.read_history(query)
    assert refreshed.items[0].content.text == expected.replace(LINK, publish.return_value)
    assert refreshed.next_cursor == first.next_cursor
    publish.return_value = "/api/files/short"
    masked = await worker.read_history(query)
    assert masked.items[0].content.text == expected.replace(named, "*" * len(named))
    assert masked.next_cursor == first.next_cursor
    publish.reset_mock()
    private = await worker.read_history(query.model_copy(update={"read_only": True}))
    publish.assert_not_awaited()
    assert private.items[0].content.text == masked.items[0].content.text
    assert next(worker.history_store.export_jsonl(1)) == stored


async def test_amp_repeat_and_next_page_keep_native_cursor_and_cache(worker, monkeypatch):
    # Browsing old Amp sessions must work on a Codex worker with no current assignment.
    assert worker.executions == {}
    url = "https://example.org/wiki/A_(B)"
    first_text = f"[报告](/tmp/report%23draft.md) ({url}). <{url}> ./local.md"

    stub_amp_export(monkeypatch, [
        {"protocolMessageID": "one", "role": "assistant", "content": [{"type": "text", "text": first_text}]},
        {"protocolMessageID": "two", "role": "user", "content": [{"type": "text", "text": "second"}]},
    ])

    monkeypatch.setattr(worker, "register_file", AsyncMock(return_value=LINK))
    bind_session(worker.settings.worker_root, 1, AMP_SESSION)
    query = HistoryQuery(attempt_id=1, limit=1)
    readonly = query.model_copy(update={"read_only": True})
    assert (await worker.read_history(readonly)).status == "not_found"
    native = await asyncio.to_thread(worker._agents["amp"].read_history, NativeQuery(session_id=AMP_SESSION, **query.model_dump()))
    assert (await worker.read_history(readonly)).items[0].content.text == first_text
    page = await worker.read_history(query)
    assert page.items[0].content.text == f"[报告]({LINK}#name=report%23draft.md) ([{url}]({url})). <{url}> ./local.md"
    worker.register_file.assert_awaited_once()
    assert page.next_cursor == native.next_cursor
    assert native.items[0].content.text == first_text
    assert await asyncio.to_thread(worker._agents["amp"].read_history, NativeQuery(session_id=AMP_SESSION, **query.model_dump())) == native
    assert await worker.read_history(query) == page
    following = await worker.read_history(HistoryQuery(attempt_id=1, cursor=page.next_cursor))
    assert following.items[0].content.text == "second"


async def test_codex_bare_amp_urls_leave_room_for_workspace_report(worker, tmp_path, monkeypatch):
    # Copied Amp URLs used to take all 16 slots ahead of a relative report in the same message.
    managed_seed(tmp_path)
    binding = await acquire(worker.workspaces, 42)
    cwd = worker.workspaces.get(binding).path
    (cwd / "report.md").write_bytes(b"results")
    urls = "\n".join(
        f"https://ampcode.com/user-content/attachments/{i:064x}-screen.png" for i in range(16)
    )
    source = rollout(tmp_path / "codex", [message("assistant", f"{urls}\n./report.md")], cwd=cwd)
    await import_attempt(worker, source, binding=binding)
    publish = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "publish_files", publish)

    page = await worker.read_history(HistoryQuery(attempt_id=1))
    assert page.items[0].content.text == f"{urls}\n[report.md]({LINK}#name=report.md)"
    publish.assert_awaited_once()
    assert await worker.files.read(publish.await_args.args[0]) == b"results"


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
    text = f'![截图](<{full}> "标题")\n\n[图片][ref]\n\n[ref]: <{url}>\n\n`![代码]({full})`\n\n{url}'

    stub_amp_export(monkeypatch, [
        {"protocolMessageID": "one", "role": "assistant", "content": [{"type": "text", "text": text}]},
    ])

    async def register(source, backend):
        assert source == url and backend == "amp"
        return LINK

    monkeypatch.setattr(worker, "register_file", register)
    if history_backend == "codex":
        await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", text)]))
        monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    session_id = AMP_SESSION if history_backend == "amp" else SESSION
    bind_session(worker.settings.worker_root, 1, session_id)
    query = HistoryQuery(attempt_id=1)
    native = await asyncio.to_thread(worker._agents[history_backend].read_history, NativeQuery(session_id=session_id, **query.model_dump()))
    page = await worker.read_history(query)
    named = f"{LINK}#name=screen.png"
    bare = f"[screen.png]({named})" if history_backend == "amp" else url
    assert page.items[0].content.text == (
        f'![截图](<{named}> "标题")\n\n[图片][ref]\n\n[ref]: <{named}>\n\n`![代码]({full})`\n\n{bare}'
    )
    assert page.next_cursor == native.next_cursor
    if history_backend == "amp":
        assert native.items[0].content.text == text
    else:
        local = native.items[0]._attachments[0].link
        assert native.items[0].content.text == text.replace(f"<{full}>", f"<{local}>").replace(f"<{url}>", f"<{local}>")
        assert len(local) == len(named)


async def test_revision_context_and_request_register_only_rendered_images(worker, tmp_path, monkeypatch):
    url = "https://ampcode.com/user-content/temporary-files/" + "b" * 64 + "-preview.png"
    # A literal CDATA terminator in a fenced example must not end the fold or register the example.
    background = f"Review the example:\n\n```md\n]]>\n![example](/private/example)\n```\n\n![previous]({url})"
    prompt = render_turn_message(background, f"![current]({url})")
    await import_attempt(worker, rollout(tmp_path / "codex", [message("user", prompt)]))
    register = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "publish_files", register)
    page = await worker.read_history(HistoryQuery(attempt_id=1))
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
    page = await asyncio.wait_for(worker.read_history(HistoryQuery(attempt_id=1)), 1)
    missing = "*" * len(f"{LINK}#name=missing")
    slow = "*" * len(f"{LINK}#name=slow")
    assert page.items[0].content.text == f"[好]({LINK}#name=good) [失败]({missing}) [慢]({slow})"
    assert cancelled.is_set()


async def test_expanding_short_links_never_overflows_item_or_page(worker, tmp_path, monkeypatch):
    text = "中" * (8192 - len("[x](/x)")) + "[x](/x)"
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(side_effect=lambda path: path.name))
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", text), message("user", "[ok](/x)")]))
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    page = await worker.read_history(HistoryQuery(attempt_id=1))
    assert page.items[0].content.text == text.replace("(/x)", f"({LINK}#name=x)")
    assert page.items[1].content.text == f"[ok]({LINK}#name=x)"
    assert not page.items[0].truncated

    # A nearly full UTF-8 source page cannot grow just because each item has space.
    body = "中" * 2600 + " [x](/x)" * 35
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", body)] * 40))
    query = HistoryQuery(attempt_id=1)
    native = await asyncio.to_thread(worker._agents["codex"].read_history, NativeQuery(session_id=SESSION, **query.model_dump()))
    page = await worker.read_history(query)
    assert [item.id for item in page.items] == [item.id.replace(SESSION + ":", "1:") for item in native.items]
    assert page.next_cursor == native.next_cursor
    assert sum(len(item.model_dump_json().encode()) for item in page.items) <= MAX_LINKED_PAGE_BYTES
    texts = "".join(item.content.text for item in page.items)
    assert LINK in texts and "](attachment:0)" not in texts


async def test_file_count_and_duplicate_targets_are_bounded(worker, tmp_path, monkeypatch):
    text = "[relative](./missing) " + " ".join(f"[{i}](/tmp/file-{i})" for i in range(17))
    text += " [重复](file:///tmp/file-0)"
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(side_effect=lambda path: path.name))
    # A second row must share the first row's page-wide publication allowance.
    await import_attempt(worker, rollout(tmp_path / "codex", [
        message("assistant", text), message("assistant", "[extra](/tmp/extra)"),
    ]))
    publish = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "publish_files", publish)
    page = await worker.read_history(HistoryQuery(attempt_id=1))
    assert publish.await_count == 16
    assert page.items[1].content.text == "[extra](" + "*" * len(f"{LINK}#name=extra") + ")"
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
        path = worker.workspaces.get(binding).path / "report.md"
        path.write_text("# 报告\n\n内容 100%\n")
        await import_attempt(worker, source, flow.required_attempt_id, binding=binding)
        publish = worker.publish_files
        jobs_before = store.jobs.list_jobs(flow.id)
        console = ConsoleStore(store.database)
        archive = ActivityStore(store.database, runtime.settings.history_root)
        for available in (False, True):
            monkeypatch.setattr(worker, "publish_files", publish if available else AsyncMock(side_effect=FileFailure("query_timeout")))
            console.request_sync(flow.id, active_only=False)
            for number in range(2):
                with store.database.connection() as connection:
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
                before = current
                assert current.items[0].body == text.replace(destination, "*" * len(f"{LINK}#name=report.md"))
                continue
            assert archive.page(flow.id, snapshot=before.snapshot, limit=50).items == before.items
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
    cwd = worker.workspaces.get(binding).path
    other = tmp_path / "other"
    other.mkdir()
    for directory in (cwd, other):
        (directory / "report").write_text(directory.name)
    text = f"[ok]({cwd}/report) [other]({other}/report)"
    source = rollout(tmp_path / "codex", [message("assistant", text)], cwd=cwd)
    await import_attempt(worker, source, binding=binding)
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    page = await worker.read_history(HistoryQuery(attempt_id=1, limit=1))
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
        return [{key: value for key, value in json.loads(line).items() if key != "id"}
                for line in store.export_jsonl(1)]

    live = exported()
    assert [(row["kind"], row["call_id"]) for row in live] == [
        ("message", None), ("tool_call", "cmd"), ("tool_result", "cmd"),
    ]
    assert live[1]["anonymous_id"] == live[2]["anonymous_id"] == hashlib.sha256(b"cmd").hexdigest()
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
        item, more = list(store.read_items(1, offset=0, limit=2, with_attachments=True))[-1]
        assert not more and item.anonymous_id == json.loads(exported.splitlines()[-1])["anonymous_id"]
        text, marker = item.content.text.splitlines()
        assert text == "see [REDACTED]"
        ref, = item._attachments
        assert ref.link == marker
        link = await worker.publish_files(ref.handle)
        assert (await http.get(link)).content == base64.b64decode(encoded)


async def test_attempt_history_is_independent_of_session_queries(worker, tmp_path):
    store = worker.history_store
    item = HistoryItem(id="live:1", role="assistant", kind="message", content={"text": "local"})
    for attempt in (1, 2):
        async with store.recording(_BINDING, attempt) as writer:
            await writer.append([item, item])
        assert list(store.export_jsonl(attempt)) == [item.model_dump_json().encode() + b"\n"]
    assert not list(store.export_jsonl(3))
    query = HistoryQuery(attempt_id=1)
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
    assert HistoryItem.model_validate_json(next(store.export_jsonl(1))).content.text == "native"
    assert list(store.export_jsonl(2)) == [item.model_dump_json().encode() + b"\n"]
    assert (await worker.read_history(query)).items[0].content.text == "native"
    assert (await worker.read_history(HistoryQuery(attempt_id=3))).status == "not_found"


async def test_recording_close_finishes_active_append_and_rejects_late_writes(worker, monkeypatch):
    # Closing during attachment registration used to clear the attempt before the batch committed.
    store = worker.history_store
    registering = asyncio.Event()
    resume = asyncio.Event()

    async def register(self, source):
        registering.set()
        await resume.wait()
        return "b" * 32

    monkeypatch.setattr(HistoryStore, "register_files", register)
    active = HistoryItem(id="active", role="assistant", kind="message", content={"text": "[x](/x)"})
    late = HistoryItem(id="late", role="assistant", kind="message", content={"text": "late"})
    async with store.recording(_BINDING, 1) as writer:
        pending = asyncio.create_task(writer.append([active]))
        await asyncio.wait_for(registering.wait(), timeout=5)
        # Neither task can resume until context exit starts waiting for the active append.
        queued = asyncio.create_task(writer.append([late]))
        resume.set()
    await pending
    with pytest.raises(RuntimeError, match="history writer unavailable"):
        await queued
    (item, more), = store.read_items(1, offset=0, limit=1, with_attachments=True)
    assert not more and item.id == active.id
    ref, = item._attachments
    assert item.content.text == f"[x]({ref.link})"


async def test_history_rejects_negative_row_offset(worker):
    # SQLite treats negative offsets as zero, which used to make a single row report more=True.
    store = worker.history_store
    async with store.recording(_BINDING, 1) as writer:
        await writer.append([HistoryItem(id="only", role="assistant", kind="message", content={"text": "one"})])
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        list(store.read_items(1, offset=-1, limit=1, with_attachments=False))
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        list(store.export_jsonl(1, offset=-1))


async def test_recovery_rolls_back_the_attempt_on_insert_failure(worker, tmp_path):
    store = worker.history_store
    recovery = HistoryRecovery(store, CodexHistory(CodexRollouts()))
    path = rollout(tmp_path / "codex", [message("assistant", "old")])
    await recovery.recover(path, (_BINDING, 1))
    before = list(store.export_jsonl(1))
    path = rollout(tmp_path / "codex", [message("assistant", "new"), message("assistant", "more")])
    with transaction(store.root, write=True) as db:
        db.execute("""CREATE TRIGGER fail_second BEFORE INSERT ON history_items WHEN NEW.seq>0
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
        linked = item.model_copy(update={"id": "file:85", "content": item.content.model_copy(
            update={"text": "[a](attachment:0)"})})
        db.execute("INSERT INTO history_items VALUES (?,2,42,1,?,?)", (SESSION, linked.id, linked.model_dump_json()))
        db.execute("INSERT INTO history_attachments VALUES (?,2,0,'a','text/plain','h','attachment:0')", (SESSION,))
        legacy_executions(db)
        db.execute("PRAGMA user_version=6")
        db.execute("INSERT INTO kv VALUES (?, '1')", (f"history/recorded/{SESSION}",))
    with transaction(store.root) as db:
        assert tuple(db.execute("SELECT flow_id,attempt_id,seq,handle FROM history_attachments").fetchone()) == (
            42, 1, len(item.model_dump_json().encode()) + 1, "h",
        )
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
        page = await worker.read_history(HistoryQuery(attempt_id=1, read_only=read_only))
        entry, = HistoryPage.model_validate_json(page.model_dump_json()).items
        assert entry.kind == "tool_call" and entry.call_id and entry.timestamp
        assert secret not in page.model_dump_json()
        if not read_only:
            assert entry.content.name and entry.content.arguments == "[REDACTED]"


async def test_invalid_final_history_page_is_a_query_failure(worker, monkeypatch):
    # A bad post-publication field must not escape to the connection driver.
    query = HistoryQuery(attempt_id=1)
    bad = HistoryItem(id="bad", role="assistant", kind="message", content={"text": "content"})
    bad.timestamp = "x" * 65
    monkeypatch.setattr("app.worker.agents.history_links.publish_attachments", AsyncMock(side_effect=[
        NativePage(session_id=None, items=[bad]), NativePage(session_id=None),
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
    page = await worker.read_history(HistoryQuery(attempt_id=1))
    assert [(item.kind, item.call_id, item.content.model_dump(exclude_none=True)) for item in page.items] == [
        (kind, None, {"text": kind}) for _, kind in entries
    ]


@pytest.mark.parametrize("recover", [False, True])
async def test_final_link_budget_preserves_the_record(worker, tmp_path, monkeypatch, recover):
    # A short marker would fit, but the encoded filename makes the local URL too large.
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(return_value="b" * 32))
    text = "x" * 985 + " [file](/图.png)"
    monkeypatch.setattr("app.worker.agents.history_links.MAX_HISTORY_CONTENT", 1024)
    if recover:
        await import_attempt(worker, rollout(tmp_path / "codex", [
            message("assistant", text), message("assistant", "next"),
        ]))
    else:
        async with worker.history_store.recording(_BINDING, 1) as writer:
            await writer.append([HistoryItem(id=f"live:{i}", role="assistant", kind="message", content={"text": body})
                                 for i, body in enumerate((text, "next"))])
    first, tail = worker.history_store.export_jsonl(1)
    assert json.loads(first)["content"]["text"] == text
    assert json.loads(tail)["content"]["text"] == "next"
    with transaction(worker.history_store.root) as db:
        assert not db.execute("SELECT 1 FROM history_attachments").fetchone()
        assert [row[0] for row in db.execute("SELECT seq FROM history_items ORDER BY seq")] == [0, len(first)]


async def test_history_preserves_external_file_urls(worker, tmp_path, monkeypatch):
    # A path in a URL cannot grant access to a local file, even inside parentheses.
    url = "https://docs.example/guide(./demo.md)?a=1&b=2"
    text = f"[manual](https://docs.example{LINK}) {url}"
    register = AsyncMock()
    monkeypatch.setattr(HistoryStore, "register_files", register)
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", text)]))
    stored, = worker.history_store.export_jsonl(1)
    assert json.loads(stored)["content"]["text"] == text
    page = await worker.read_history(HistoryQuery(attempt_id=1))
    assert page.items[0].content.text == text.replace(url, f"[{url}]({url})")
    register.assert_not_awaited()


async def test_live_over_limit_preserves_following_message(worker, monkeypatch):
    # Expanding a live payload during recording must not poison the rest of the batch.
    monkeypatch.setattr("app.worker.agents.history_links.MAX_HISTORY_CONTENT", 1024)
    turn = {"id": "turn", "items": [
        {"id": "big", "type": "agentMessage", "text": "x" * 1025},
        {"id": "answer", "type": "agentMessage", "text": "done"},
    ]}
    event = {"method": "turn/completed", "params": {"turn": turn, "threadId": SESSION}}
    async with worker.history_store.recording(_BINDING, 1) as writer:
        await writer.append(CodexHistoryConverter().convert(SESSION, event))
    page = await worker.read_history(HistoryQuery(attempt_id=1))
    first, last = page.items
    assert first.truncated and first.content.text == "[history_limit]"
    assert last.content.text == "done"


async def test_append_counts_final_jsonl_and_deduplicates_across_batches(worker, monkeypatch):
    # A live continuation follows the last committed LF, including escaping and non-ASCII text.
    handle = "b" * 32
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(return_value=handle))
    intro = '界🙂"' * 140000 + "\n [file](/图.png)"
    event = {"method": "item/completed", "params": {"threadId": SESSION, "turnId": "t",
             "item": {"id": "one", "type": "agentMessage", "text": intro}}}
    converter = CodexHistoryConverter()
    async with worker.history_store.recording(_BINDING, 1) as writer:
        await writer.append(converter.convert(SESSION, event))
        await writer.append(converter.convert(SESSION, event))
        await writer.append([HistoryItem(id="live:next", role="assistant", kind="message", content={"text": "done"})])
    first, second = worker.history_store.export_jsonl(1)
    assert json.loads(first)["content"]["text"] == intro.replace("/图.png", f"/api/files/{handle}#name=%E5%9B%BE.png")
    assert json.loads(second)["content"]["text"] == "done"
    with transaction(worker.history_store.root) as db:
        assert [r[0] for r in db.execute("SELECT seq FROM history_items ORDER BY seq")] == [0, len(first)]


async def test_history_serialization_leaves_sqlite_available(worker, tmp_path, monkeypatch):
    # A concurrent Flow must still be able to start its own write during JSON encoding.
    store = worker.history_store
    original = HistoryItem.model_dump_json
    encoded = []

    def serialize(item, *args, **kwargs):
        db = sqlite3.connect(store.root / "worker.sqlite3", timeout=0)
        try:
            db.execute("BEGIN IMMEDIATE")
            encoded.append(item.id)
        finally:
            db.close()
        return original(item, *args, **kwargs)

    with transaction(store.root):
        pass
    monkeypatch.setattr(HistoryItem, "model_dump_json", serialize)
    await import_attempt(worker, rollout(tmp_path / "codex", [message("assistant", "recovered")]))
    async with store.recording(_BINDING, 1) as writer:
        await writer.append([HistoryItem(id="live:next", role="assistant", kind="message", content={"text": "live"})])
    assert len(encoded) == 2
    assert [json.loads(line)["id"] for line in store.export_jsonl(1)] == encoded


@pytest.mark.parametrize("recover", [False, True])
async def test_history_masks_unpaired_surrogates_without_losing_later_events(worker, tmp_path, recover):
    # An escaped surrogate can survive JSON decoding but cannot be written as UTF-8.
    long = "a" * 300000
    texts = ["界🙂\ud800\ud801end", long + "🙂\udc00end", "next"]
    timestamp = "bad\ud800time"
    if recover:
        await import_attempt(worker, rollout(tmp_path / "codex", [dict(message("assistant", text), timestamp=timestamp)
                                                                for text in texts]))
    else:
        turn = {"id": "t", "items": [
            {"id": str(i), "type": "agentMessage", "text": text, "timestamp": timestamp} for i, text in enumerate(texts)
        ]}
        event = {"method": "turn/completed", "params": {"threadId": SESSION, "turn": turn}}
        async with worker.history_store.recording(_BINDING, 1) as writer:
            await writer.append(CodexHistoryConverter().convert(SESSION, event))
    first, middle, last = worker.history_store.export_jsonl(1)
    assert json.loads(first)["timestamp"] == "bad[masked]time"
    assert json.loads(first)["content"]["text"] == "界🙂[masked]end"
    assert json.loads(middle)["content"]["text"] == long + "🙂[masked]end"
    assert json.loads(last)["content"]["text"] == "next"
    with transaction(worker.history_store.root) as db:
        assert db.execute("SELECT max(seq) FROM history_items").fetchone()[0] == len(first) + len(middle)


async def test_runtime_filters_read_only_history_from_replacement_codex(worker, monkeypatch):
    # A replacement agent can return an ordinary unfiltered page under the Codex backend name.
    items = [
        HistoryItem(id="1", role="assistant", kind="tool_call", call_id="raw",
                    content={"name": "private", "arguments": "private"}),
        HistoryItem(id="2", role="tool", kind="tool_result", call_id="raw", content={"text": "private"}),
        HistoryItem(id="3", role="assistant", kind="message", content={"text": f"[file]({LINK})"}),
    ]
    agent = Mock()
    for item in items:
        item.id = "1:" + item.id
    agent.read_history.return_value = NativePage(session_id=None, items=items)
    monkeypatch.setitem(worker._agents, "codex", agent)
    register, publish = AsyncMock(), AsyncMock()
    monkeypatch.setattr(worker, "register_file", register)
    monkeypatch.setattr(worker, "publish_files", publish)
    page = await worker.read_history(HistoryQuery(attempt_id=1, read_only=True))
    register.assert_not_called()
    publish.assert_not_called()
    assert [item.call_id for item in page.items[:2]] == [hashlib.sha256(b"raw").hexdigest()] * 2
    assert "private" not in page.model_dump_json()
    assert page.items[2].content.text == f"[file]({'*' * len(LINK)})"


async def test_read_only_page_charges_stored_pairing_key_once(worker, tmp_path, monkeypatch):
    # A one-byte call ID would fit on the first page, but its anonymous key is 64 bytes.
    tool = response_item("function_call_output", call_id="c", output="private")
    await import_attempt(worker, rollout(tmp_path / "codex", [tool, message("assistant", "x" * 2048)]))
    # Distinguish reading the stored value from recomputing the current hash.
    stored = next(worker.history_store.export_jsonl(1)).decode().rstrip("\n")
    original = json.loads(stored)["anonymous_id"]
    pairing_key = "f" * 64
    with transaction(worker.history_store.root, write=True) as db:
        db.execute("UPDATE history_items SET item=? WHERE attempt_id=1 AND seq=0",
                   (stored.replace(original, pairing_key),))
    query = HistoryQuery(attempt_id=1, read_only=True)
    together = await worker.read_history(query)
    assert together.items[0].call_id == pairing_key
    assert type(together.items[0]) is HistoryItem
    assert "anonymous_id" not in together.model_dump_json()
    assert "private" not in together.model_dump_json()
    size = sum(len(item.model_dump_json().encode()) for item in together.items)
    monkeypatch.setattr("app.worker.agents.codex.history.MAX_PAGE", size - 1)
    first = await worker.read_history(query)
    assert first.has_more and first.items == together.items[:1]
    tail = await worker.read_history(HistoryQuery(attempt_id=1, read_only=True, cursor=first.next_cursor))
    assert tail.items == together.items[1:]
    regular = await worker.read_history(HistoryQuery(attempt_id=1, limit=1))
    assert pairing_key not in regular.model_dump_json()
    assert regular.items[0].call_id == "c" and regular.items[0].content.text == "private"


@pytest.mark.parametrize("recover", [False, True])
async def test_bare_amp_urls_mask_encoded_credentials_without_registration(
    worker, tmp_path, monkeypatch, recover,
):
    # Copied URLs bypass attachment registration, so an encoded filename can evade plaintext redaction.
    monkeypatch.setenv("AGENTFLOW_WORKER_TOKEN", "worker-only")
    secrets = ("turn-only",)
    prefix = "https://ampcode.com/user-content/attachments/" + "a" * 64 + "-"
    turn = prefix + "turn%2Donly.png"
    host = prefix + "worker%2donly.png"
    safe = prefix + "team%20photo.png"
    text = f"{turn} {safe} {host}"
    store = worker.history_store
    register = AsyncMock()
    monkeypatch.setattr(HistoryStore, "register_files", register)
    if recover:
        path = rollout(tmp_path / "codex", [message("assistant", text)])
        history = CodexHistory(CodexRollouts(), secrets=secrets)
        await HistoryRecovery(store, history).recover(path, (_BINDING, 1))
    else:
        event = {"method": "item/completed", "params": {"threadId": SESSION, "turnId": "t",
                 "item": {"id": "one", "type": "agentMessage", "text": text}}}
        async with store.recording(_BINDING, 1) as writer:
            await writer.append(CodexHistoryConverter(secrets).convert(SESSION, event))

    expected = f"{'*' * len(turn)} {safe} {'*' * len(host)}"
    (line, refs), = store.export_jsonl(1, with_attachments=True)
    assert json.loads(line)["content"]["text"] == expected
    assert not refs
    register.assert_not_awaited()
    page = await worker.read_history(HistoryQuery(attempt_id=1, read_only=True))
    assert page.items[0].content.text == expected


@pytest.mark.parametrize("recover", [False, True])
async def test_encoded_filename_uses_turn_credentials_before_storage(worker, tmp_path, monkeypatch, recover):
    # Markdown hides the turn-only credential until the URL is decoded for local registration.
    secrets = ("turn-only",)
    name = "图-turn-only.png"
    text = "[file](/%E5%9B%BE-turn%2Donly.png)"
    store = worker.history_store
    handle = "b" * 32
    register = AsyncMock(return_value=handle)
    monkeypatch.setattr(HistoryStore, "register_files", register)
    monkeypatch.setattr(worker, "publish_files", AsyncMock(return_value=LINK))
    if recover:
        path = rollout(tmp_path / "codex", [message("assistant", text), message("assistant", "done")])
        await HistoryRecovery(store, CodexHistory(CodexRollouts(), secrets=secrets)).recover(path, (_BINDING, 1))
    else:
        event = {"method": "item/completed", "params": {"threadId": SESSION, "turnId": "t",
                 "item": {"id": "one", "type": "agentMessage", "text": text}}}
        async with store.recording(_BINDING, 1) as writer:
            await writer.append(CodexHistoryConverter(secrets).convert(SESSION, event))
            await writer.append([HistoryItem(id="next", role="assistant", kind="message", content={"text": "done"})])

    (first, [ref]), (tail, _) = store.export_jsonl(1, offset=0, limit=2, with_attachments=True)
    assert register.await_args.args[0].name == name
    masked = "_" * len(quote("图-turn-only")) + ".png"
    assert ref.name == masked and ref.handle == handle
    assert ref.link == f"/api/files/{handle}#name={masked}"
    assert json.loads(first)["content"]["text"] == f"[file]({ref.link})"
    assert json.loads(tail)["content"]["text"] == "done"
    with transaction(store.root) as db:
        assert db.execute("SELECT max(seq) FROM history_items").fetchone()[0] == len(first)
    page = await worker.read_history(HistoryQuery(attempt_id=1))
    assert page.items[0].content.text == f"[file]({LINK}#name={masked})"


async def test_encoded_secret_cannot_reappear_when_link_does_not_fit(worker, tmp_path, monkeypatch):
    # The URL is still reversible if a rejected edit simply restores its Markdown destination.
    text = "[file](/turn%2Donly.png)"
    monkeypatch.setattr("app.worker.agents.history_links.MAX_HISTORY_CONTENT", len(text))
    monkeypatch.setattr(HistoryStore, "register_files", AsyncMock(return_value="b" * 32))
    path = rollout(tmp_path / "codex", [message("assistant", text)])
    history = CodexHistory(CodexRollouts(), secrets=("turn-only",))
    await HistoryRecovery(worker.history_store, history).recover(path, (_BINDING, 1))
    (line, refs), = worker.history_store.export_jsonl(1, offset=0, limit=1, with_attachments=True)
    assert b"turn" not in line and not refs


async def test_link_record_short_circuits_plain_text_while_enforcing_limits_and_file_url_mask(monkeypatch):
    from app.worker.agents import history_links

    to_thread_calls = 0
    real_to_thread = asyncio.to_thread

    async def counting_to_thread(func, /, *args, **kwargs):
        nonlocal to_thread_calls
        to_thread_calls += 1
        return await real_to_thread(func, *args, **kwargs)

    async def forbid_register(_source):
        pytest.fail("plain text with no spans must not register files")

    monkeypatch.setattr("app.worker.agents.history_links.asyncio.to_thread", counting_to_thread)
    monkeypatch.setattr(history_links, "_resolve", AsyncMock(side_effect=AssertionError("unexpected _resolve")))
    monkeypatch.setattr(history_links, "_finalize", Mock(side_effect=AssertionError("unexpected _finalize")))

    file_ref = "/api/files/" + "a" * 32
    plain = HistoryItem(id="live:1", role="assistant", kind="message", content={"text": f"see {file_ref}"})
    linked = await history_links.link_record(plain, forbid_register, deadline=asyncio.get_running_loop().time() + 5, live=True)
    assert linked.content.text == "see " + "*" * len(file_ref)
    assert to_thread_calls == 1

    monkeypatch.setattr(history_links, "MAX_HISTORY_CONTENT", 4)
    oversized = HistoryItem(id="live:2", role="assistant", kind="message", content={"text": "too long"})
    capped = await history_links.link_record(oversized, forbid_register, deadline=asyncio.get_running_loop().time() + 5, live=True)
    assert capped.content.text == "[history_limit]" and capped.truncated is True
    with pytest.raises(ConversationFailure, match="history_limit"):
        await history_links.link_record(oversized, forbid_register, deadline=asyncio.get_running_loop().time() + 5, live=False)


async def test_recovery_cancellation_signals_abort_before_sqlite_commit(worker, tmp_path, monkeypatch):
    store = worker.history_store
    recovery = HistoryRecovery(store, CodexHistory(CodexRollouts()))
    path = rollout(tmp_path / "codex", [message("assistant", "old")])
    await recovery.recover(path, (_BINDING, 1))
    before = list(store.export_jsonl(1))

    new_path = rollout(tmp_path / "codex", [message("assistant", "new")])
    entered = asyncio.Event()
    abort_observed = False
    loop = asyncio.get_running_loop()
    real_insert = HistoryStore._insert

    def paused_insert(self, batch, *, replace=None):
        nonlocal abort_observed
        assert replace is not None
        _, _, abort = replace
        loop.call_soon_threadsafe(entered.set)
        # Wait briefly for caller cancellation to flip abort via shield_join(..., on_cancel=abort.set).
        abort_observed = abort.wait(timeout=5)
        return real_insert(self, batch, replace=replace)

    monkeypatch.setattr(HistoryStore, "_insert", paused_insert)
    task = asyncio.create_task(recovery.recover(new_path, (_BINDING, 1)))
    await asyncio.wait_for(entered.wait(), 5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert abort_observed
    assert list(store.export_jsonl(1)) == before


def test_codex_rollout_converter_excludes_live_only_block_types():
    converter = CodexHistoryConverter()
    live_only = [
        {"type": "inputText", "text": "hidden"},
        {"type": "localImage", "path": "/tmp/x.png"},
        {"type": "inputImage", "url": PNG_IMAGE},
    ]
    item, = converter.convert(
        SESSION,
        {"type": "response_item", "payload": {"type": "message", "role": "user", "content": live_only}},
        offset=0,
    )
    assert item.role == "system" and item.content.text == "[masked]"
