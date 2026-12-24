"""Outbound history rewrites destinations without changing native history or its cursors."""

import asyncio
import base64
import hashlib
import io
import json
import wave
from unittest.mock import AsyncMock, Mock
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
from app.worker.agents.codex import CodexAgent
from app.worker.agents.codex.converter import CodexHistoryConverter
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.codex.rollout import CodexRollouts
from app.worker.agents.history_file import MAX_PAGE
from app.worker.agents.recording import HistoryRecovery
from app.worker.config import WorkerSettings
from app.worker.runtime import WorkerRuntime
from app.worker.state.database import transaction
from tests.flow_fixtures import PNG_IMAGE
from tests.test_conversation_history import AMP_SESSION, SESSION, message, response_item, rollout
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

    async def register(path, owner, *, session_id=None):
        assert owner == "codex"
        if path.name != "notes.txt":
            assert path.read_bytes() == data
        return LINK

    monkeypatch.setattr(worker, "register_file", register)
    page = await worker.read_history(HistoryQuery(session_id=SESSION, limit=1))
    result, = page.items
    assert result.role == "user" and page.has_more
    assert f"[notes]({LINK}#name=notes.txt)" in result.content.text
    assert f"![输入图片]({LINK}#name=" in result.content.text
    assert result.content.text.endswith(f".{kind})") and "base64" not in page.model_dump_json()
    tail = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=page.next_cursor))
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
    query = HistoryQuery(session_id=SESSION, limit=1)
    root = tmp_path / "worker"
    async with connected_files(server_runtime, root) as (worker, _, http, _frames):
        page = await worker.read_history(query)
        first, link, last = page.items[0].content.text.splitlines()
        assert (first, last) == ("listen", "end")
        assert link.startswith("[音频](/api/files/") and link.endswith(".wav)")
        url = link.removeprefix("[音频](").split("#")[0]
        assert (await http.get(url)).content == data
        assert (await http.get(url, headers={"cf-access-jwt-assertion": "invalid"})).status_code == 401
        assert await worker.read_history(query) == page
        tail = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=page.next_cursor))
        assert tail.items[0].content.text == "after" and path.read_bytes() == original
        saved, = root.rglob("*.wav")
        with saved.open("ab") as file:
            file.write(b"x")
        assert (await http.get(url)).status_code == 413
    assert (await worker.read_history(query)).items[0].content.text == "listen\n[audio]\nend"


async def test_tool_audio_mixed_with_images_and_invalid_recordings(worker, tmp_path, monkeypatch):
    # A tool can return multiple media types. Only validated files should become links.
    mp3 = bytes.fromhex("fffb9000") + bytes(413)
    def audio(data):
        return {"type": "input_audio", "audio_url": "data:audio/mpeg;base64," + base64.b64encode(data).decode()}

    image = b"\x89PNG\r\n\x1a\n" + bytes(1024 * 1024)
    output = [audio(mp3[:4]), audio(mp3), {"type": "input_text", "text": "next"},
              {"type": "input_image", "image_url": "data:image/png;base64," + base64.b64encode(image).decode()},
              audio(mp3.ljust(2 * 1024 * 1024 + 1, b"\0"))]
    rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
        "type": "function_call_output", "call_id": "audio", "output": output,
    }}])
    register = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "register_file", register)
    item, = (await worker.read_history(HistoryQuery(session_id=SESSION))).items
    assert item.call_id == "audio" and item.kind == "tool_result"
    bad, sound, text, picture, large = item.content.text.splitlines()
    assert bad == large == "[audio]" and text == "next"
    assert sound.startswith(LINK) and sound.endswith(".mp3") and picture.endswith(".png")
    assert {call.args[0].read_bytes() for call in register.await_args_list} == {image, mp3}


async def test_composer_image_and_bad_attachment_preserve_history_limits(worker, tmp_path):
    url = "data:image/jpeg;base64," + base64.b64encode(b"\xff\xd8\xff" + bytes(900_000)).decode()
    item = message("user", image_ref(url))
    item["payload"]["content"].insert(0, {"type": "input_image", "image_url": url})
    bad = message("user", "still readable")
    bad["payload"]["content"].append({"type": "input_image", "image_url": "data:image/png;base64," + "!" * 300_000})
    rollout(tmp_path / "codex", [item, bad, message("assistant", "after")])
    query = HistoryQuery(session_id=SESSION)
    page = await worker.read_history(query)
    assert [i.content.text for i in page.items] == ["[image]\n" + image_ref(url), "still readable\n[image]", "after"]
    item["payload"]["content"].append({"type": "input_text", "text": "x" * 300_000})
    rollout(tmp_path / "codex", [item])
    with pytest.raises(ConversationFailure, match="history_limit"):
        await worker.read_history(query)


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

    async def register(path, owner):
        handle = await worker.files.register(path, owner)
        registered[handle] = path.read_bytes()
        return "/api/files/" + handle

    monkeypatch.setattr(worker, "register_file", register)
    query = HistoryQuery(session_id=SESSION, limit=1)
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
    tail = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=first.next_cursor))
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

    async def register(path, backend, *, session_id=None):
        if session_id is not None:
            return await worker._agents[backend].register_file(path, worker.files, session_id=session_id)
        assert path == target
        assert backend == "codex"
        return LINK

    monkeypatch.setattr(worker, "register_file", register)
    page = await worker.read_history(HistoryQuery(session_id=SESSION))
    named = LINK + "#name=%E6%8A%A5%E5%91%8A%20%28100%25%29.md"
    expected = text.replace(f"]({escaped} ", f"]({named} ").replace(f"<{uri}>", f"<{named}>")
    assert page.items[0].content.text == expected
    assert page.items[1].content.text == "[系统](/tmp/system)"
    assert json.loads(source.read_text().split("\n")[1])["payload"]["content"][0]["text"] == text


async def test_codex_relative_file_links_use_session_workspace_on_each_page(worker, tmp_path, monkeypatch):
    cwd = tmp_path / "checkout"
    cwd.mkdir()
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
    registered = []

    async def register(path, backend, *, session_id):
        assert not path.is_absolute()
        assert backend == "codex" and session_id == SESSION
        file_id = await worker._agents[backend].register_file(path, worker.files, session_id=session_id)
        registered.append(worker.files._lookup(file_id)[1]["path"])
        return LINK

    monkeypatch.setattr(worker, "register_file", register)

    query = HistoryQuery(session_id=SESSION, limit=1)
    first = await worker.read_history(query)
    second = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=first.next_cursor, limit=1))
    named = LINK + "#name=local%20notes.md"
    expected = text.replace("./local%20notes.md", named).replace("](local%20notes.md)", f"]({named})")
    assert first.items[0].content.text == second.items[0].content.text == expected
    assert first.has_more and not second.has_more
    assert registered == [str(target.resolve())] * 2
    assert type(first) is HistoryPage  # Only the public page leaves the worker.
    assert str(cwd) not in first.model_dump_json()
    assert source.read_bytes() == original

    # Errors resolving a relative link must leave the original page readable.
    for failure in (FileNotFoundError, PermissionError, ValueError, RuntimeError):
        lookup = Mock(side_effect=failure)
        monkeypatch.setattr(worker._agents["codex"]._history, "working_directory", lookup)
        assert (await worker.read_history(query)).items[0].content.text == text
        lookup.assert_called_with(SESSION)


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
        rollout(tmp_path / "codex", [message("assistant", text)])
    session_id = AMP_SESSION if history_backend == "amp" else SESSION
    query = HistoryQuery(session_id=session_id)
    native = await asyncio.to_thread(worker._agents[history_backend].read_history, query)
    page = await worker.read_history(query)
    named = f"{LINK}#name=screen.png"
    assert page.items[0].content.text == text.replace(f"<{full}>", f"<{named}>").replace(
        f"<{url}>", f"<{named}>",
    )
    assert page.next_cursor == native.next_cursor
    assert native.items[0].content.text == text


async def test_revision_context_and_request_register_only_rendered_images(worker, tmp_path, monkeypatch):
    url = "https://ampcode.com/user-content/temporary-files/" + "b" * 64 + "-preview.png"
    # A literal CDATA terminator in a fenced example must not end the fold or register the example.
    background = f"Review the example:\n\n```md\n]]>\n![example](/private/example)\n```\n\n![previous]({url})"
    prompt = render_turn_message(background, f"![current]({url})")
    rollout(tmp_path / "codex", [message("user", prompt)])
    register = AsyncMock(return_value=LINK)
    monkeypatch.setattr(worker, "register_file", register)
    page = await worker.read_history(HistoryQuery(session_id=SESSION))
    assert page.items[0].content.text == prompt.replace(url, f"{LINK}#name=preview.png")
    register.assert_awaited_once_with(url, "amp")


async def test_registration_deadline_and_failure_keep_partial_text(worker, tmp_path, monkeypatch):
    monkeypatch.setattr("app.worker.runtime.HISTORY_TIMEOUT", 0.1, raising=False)
    text = "[好](/tmp/good) [失败](/tmp/missing) [慢](/tmp/slow)"
    rollout(tmp_path / "codex", [message("assistant", text)])
    cancelled = asyncio.Event()

    async def register(path, backend):
        if path.name == "missing":
            raise FileFailure("file_not_found")
        if path.name == "slow":
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        return LINK

    monkeypatch.setattr(worker, "register_file", register)
    page = await asyncio.wait_for(worker.read_history(HistoryQuery(session_id=SESSION)), 1)
    assert page.items[0].content.text == f"[好]({LINK}#name=good) [失败](/tmp/missing) [慢](/tmp/slow)"
    assert cancelled.is_set()


async def test_expanding_short_links_never_overflows_item_or_page(worker, tmp_path, monkeypatch):
    text = "中" * (8192 - len("[x](/x)")) + "[x](/x)"
    rollout(tmp_path / "codex", [message("assistant", text), message("user", "[ok](/x)")])
    monkeypatch.setattr(worker, "register_file", AsyncMock(return_value=LINK))
    page = await worker.read_history(HistoryQuery(session_id=SESSION))
    assert page.items[0].content.text == text.replace("(/x)", f"({LINK}#name=x)")
    assert page.items[1].content.text == f"[ok]({LINK}#name=x)"
    assert not page.items[0].truncated

    # A nearly full UTF-8 source page cannot grow just because each item has space.
    body = "中" * 2600 + " [x](/x)" * 35
    rollout(tmp_path / "codex", [message("assistant", body)] * 40)
    query = HistoryQuery(session_id=SESSION)
    native = await asyncio.to_thread(worker._agents["codex"].read_history, query)
    page = await worker.read_history(query)
    assert [item.id for item in page.items] == [item.id for item in native.items]
    assert page.next_cursor == native.next_cursor
    assert sum(len(item.model_dump_json().encode()) for item in page.items) <= 256 * 1024
    texts = "".join(item.content.text for item in page.items)
    assert LINK in texts and "](/x)" in texts


async def test_file_count_and_duplicate_targets_are_bounded(worker, tmp_path, monkeypatch):
    text = "[relative](./missing) " + " ".join(f"[{i}](/tmp/file-{i})" for i in range(17))
    text += " [重复](file:///tmp/file-0)"
    rollout(tmp_path / "codex", [message("assistant", text)])
    monkeypatch.setattr(worker, "register_file", AsyncMock(return_value=LINK))
    page = await worker.read_history(HistoryQuery(session_id=SESSION))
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
    path = tmp_path / "报告.md"
    destination = f"./{quote(path.name)}" if relative else path.as_uri()
    text = f"[报告](<{destination}>)"
    rollout(tmp_path / "codex", [message("assistant", text)] * 53, cwd=tmp_path)
    if relative:
        monkeypatch.setattr(agent, "register_file", CodexAgent().register_file)
    finish = agent.finish

    async def finish_session(context):
        result = await finish(context)
        result.session_id = SESSION
        return result

    monkeypatch.setattr(agent, "finish", finish_session)
    async with remote_connection(runtime, worker):
        await wait_until(lambda: store.flows.get_flow(flow.id).state.value == "review"
                         and worker.executions[flow.id].state.load().acknowledged)
        jobs_before = store.jobs.list_jobs(flow.id)
        console = ConsoleStore(store.database)
        archive = ActivityStore(store.database)
        for available in (False, True):
            if available:
                path.write_text("# 报告\n\n内容 100%\n")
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
                assert current.items[0].body == text
                continue
            rewritten = current.items[0].body
            assert rewritten.startswith("[报告](</api/files/")
            link_id = rewritten.removeprefix("[报告](</api/files/").removesuffix(">)").split("#")[0]
            assert rewritten.endswith("#name=%E6%8A%A5%E5%91%8A.md>)")
            assert len(link_id) == 32
            assert await runtime.files.read(link_id) == path.read_bytes()
            assert all(item.body == rewritten for item in current.items)
            assert archive.page(flow.id, snapshot=current.snapshot, cursor=current.next_cursor,
                                limit=50).items[-1].body == rewritten
        assert store.jobs.list_jobs(flow.id) == jobs_before
        assert len(agent.started) == 1


async def test_absolute_checkout_link_requires_original_session(worker, tmp_path, monkeypatch):
    # Absolute links in a transcript must not expose another managed checkout.
    root = worker.settings.worker_root / "workspaces"
    cwd = root / "current"
    other = root / "other"
    for directory in (cwd, other):
        directory.mkdir(parents=True)
        (directory / "report").write_text(directory.name)
    text = f"[ok]({cwd}/report) [other]({other}/report)"
    rollout(tmp_path / "codex", [message("assistant", text)], cwd=cwd)

    async def register(path, backend, *, session_id=None):
        assert session_id == SESSION
        await worker._agents[backend].register_file(path, worker.files, session_id=session_id)
        return LINK

    monkeypatch.setattr(worker, "register_file", register)
    page = await worker.read_history(HistoryQuery(session_id=SESSION, limit=1))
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
            }), session_id=SESSION)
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
    await HistoryRecovery(store, history).recover(SESSION, path, [(_BINDING, 1, None)])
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
            await HistoryRecovery(store, history).recover(SESSION, path, [(binding, 1, None)])
        else:
            item = {"type": "mcpToolCall", "id": "cmd", "tool": "render", "result": {"content": [
                {"type": "text", "text": "see turn-secret"},
                {"type": "image", "mimeType": "image/png", "data": encoded},
            ]}}
            event = {"method": "item/completed", "params": {"threadId": SESSION, "turnId": "t", "item": item}}
            async with store.recording(binding, 1) as writer:
                await writer.append(CodexHistoryConverter(secrets).convert(SESSION, event), session_id=SESSION)
        exported = b"".join(store.export_jsonl(1))
        assert b"turn-secret" not in exported and encoded.encode() not in exported
        page = await worker.read_history(HistoryQuery(session_id=SESSION))
        text, link = page.items[-1].content.text.splitlines()
        assert text == "see [REDACTED]"
        assert link.startswith("/api/files/")
        assert (await http.get(link.split("#")[0])).content == base64.b64decode(encoded)


async def test_recorded_page_fits_imported_id_without_rewriting_history(worker, tmp_path):
    # The public ID is longer than the compact imported key.
    managed_seed(tmp_path)
    path = rollout(tmp_path / "codex", [message("assistant", "x" * MAX_PAGE), message("assistant", "next")])
    history = CodexHistory(CodexRollouts())
    store = worker.history_store
    old_cursor = (await worker.read_history(HistoryQuery(session_id=SESSION, limit=1))).next_cursor
    native = await worker.read_history(HistoryQuery(session_id=SESSION))
    binding = await acquire(worker.workspaces, 42)
    recovery = HistoryRecovery(worker.history_store, history)
    await recovery.recover(SESSION, path, [(binding, 1, None)])
    before = list(store.export_jsonl(1))
    # A cursor from before activation must never archive resumed turns under native IDs.
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        await worker.read_history(HistoryQuery(session_id=SESSION, cursor=old_cursor))
    path.unlink()
    page = await worker.read_history(HistoryQuery(session_id=SESSION, limit=10))
    first, = page.items
    assert len(first.model_dump_json().encode()) <= MAX_PAGE
    assert first.id == native.items[0].id
    assert first.truncated and page.has_more
    after, _ = HistoryQuery(session_id=SESSION, cursor=page.next_cursor).position
    assert after == 1
    following = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=page.next_cursor))
    assert [item.content.text for item in following.items] == ["next"]
    assert not following.has_more
    assert list(store.export_jsonl(1)) == before
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        await recovery.recover(SESSION, path, [(binding, 1, None)])
    resumed = HistoryItem(id="live:resumed", role="assistant", kind="message", content={"text": "resumed"})
    async with store.recording(_BINDING, 2, resume=SESSION) as writer:
        await writer.append([resumed])
    assert list(store.export_jsonl(1)) == before
    assert list(store.export_jsonl(2)) == [resumed.model_dump_json().encode() + b"\n"]
    assert not list(store.export_jsonl(3))
    tail = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=following.next_cursor))
    assert [item.content.text for item in tail.items] == ["resumed"]


async def test_legacy_session_with_recorded_suffix_stays_native(worker, tmp_path):
    path = rollout(tmp_path / "codex", [message("assistant", "before"), message("assistant", "after")])
    query = HistoryQuery(session_id=SESSION, limit=1)
    first = await worker.read_history(query)
    store = worker.history_store
    suffix = first.items[0].model_copy(update={"id": "live:suffix"})
    suffix.content.text = "after"
    async with store.recording(_BINDING, 2, resume=SESSION) as writer:
        await writer.append([suffix])
    assert (await worker.read_history(query)).items[0].content.text == "before"
    following = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=first.next_cursor))
    assert following.items[0].content.text == "after"
    assert len(store.page_attempt(42, 2, 0, 10)) == 1
    path.unlink()
    assert (await worker.read_history(query)).status == "not_found"
    with pytest.raises(ConversationFailure, match="cursor_invalid"):
        await worker.read_history(HistoryQuery(session_id=SESSION, cursor=query.cursor_at(0, "recorded")))


async def test_recorded_cursor_polls_empty_session_and_rejects_missing_history(worker, tmp_path):
    store = worker.history_store
    async with store.recording(_BINDING, 1) as writer:
        await writer.append((), session_id=SESSION)
    query = HistoryQuery(session_id=SESSION, limit=1)
    first = await worker.read_history(query)
    assert first.status == "available" and first.items == [] and first.next_cursor
    for cursor in (query.cursor_at(1, "recorded"), query.cursor_at(0, "unknown")):
        with pytest.raises(ConversationFailure, match="cursor_invalid"):
            await worker.read_history(HistoryQuery(session_id=SESSION, cursor=cursor))

    # Native content must not take over even when a recorded page is empty or unavailable.
    rollout(tmp_path / "codex", [message("assistant", "native")])
    item = HistoryItem(id="live:first", role="assistant", kind="message", content={"text": "new"})
    async with store.recording(_BINDING, 1, resume=SESSION) as writer:
        await writer.append([item])
    following = await worker.read_history(HistoryQuery(session_id=SESSION, cursor=first.next_cursor))
    assert following.items[0].content.text == "new"
    with transaction(store.root, write=True) as db:
        db.execute("UPDATE history_items SET seq=2 WHERE attempt_id=1")
    with pytest.raises(ConversationFailure, match="history_unavailable"):
        await worker.read_history(query)


async def test_recorded_read_only_masks_legacy_links_and_tool_data(worker, monkeypatch):
    store = worker.history_store
    message_item = HistoryItem(id="live:1", role="assistant", kind="message",
                               content={"text": f"worker-secret-value [file]({LINK}#name=data)"})
    tool = HistoryItem(id="live:2", role="tool", kind="tool_result", call_id="private",
                       content={"text": "private"})
    async with store.recording(_BINDING, 1) as writer:
        await writer.append([message_item, tool], session_id=SESSION)
    monkeypatch.setenv("CODEX_API_KEY", "worker-secret-value")
    page = await worker.read_history(HistoryQuery(session_id=SESSION, read_only=True))
    assert "worker-secret-value" not in page.model_dump_json()
    assert LINK not in page.model_dump_json() and "private" not in page.model_dump_json()
    assert page.items[1].content.text == ""
    assert page.items[1].call_id == hashlib.sha256(b"private").hexdigest()


async def test_configured_adapter_owns_recorded_history(worker):
    async with worker.history_store.recording(_BINDING, 1) as writer:
        await writer.append((), session_id=SESSION)
    query = HistoryQuery(session_id=SESSION)
    agent = worker._agents["codex"]
    assert agent.read_history(query).status == "available"
    agent.read_history = Mock(return_value=HistoryPage(session_id=SESSION, status="unsupported"))
    assert (await worker.read_history(query)).status == "unsupported"


async def test_legacy_import_key_is_read_without_rewriting_export(worker):
    store = worker.history_store
    item = HistoryItem(id="file:" + "a" * 64 + ":84", role="assistant", kind="message", content={"text": "old"})
    with transaction(store.root, write=True) as db:
        # Upgrade an existing session without changing its native identity or attachment ownership.
        db.execute("DROP VIEW session_items")
        db.execute("DROP INDEX history_sessions")
        db.execute("DROP TABLE history_attachments")
        db.execute("DROP TABLE history_items")
        db.execute("CREATE TABLE history_items(session_id,seq,flow_id,attempt_id,source_key,item)")
        db.execute("CREATE TABLE history_attachments(session_id,seq,position,name,media_type,handle,link)")
        db.execute("INSERT INTO history_items VALUES (?,1,42,1,?,?)", (SESSION, item.id, item.model_dump_json()))
        db.execute("INSERT INTO history_attachments VALUES (?,1,0,'a','text/plain','h','link')", (SESSION,))
        db.execute("PRAGMA user_version=6")
        db.execute("INSERT INTO kv VALUES (?, '1')", (f"history/recorded/{SESSION}",))
    page = await worker.read_history(HistoryQuery(session_id=SESSION))
    assert page.items[0].id == f"{SESSION}:84"
    with transaction(store.root) as db:
        assert tuple(db.execute("SELECT flow_id,attempt_id,seq FROM history_attachments").fetchone()) == (42, 1, 1)
        assert not db.execute("PRAGMA foreign_key_check").fetchall()
    assert HistoryItem.model_validate_json(next(store.export_jsonl(1))) == item


@pytest.mark.parametrize("recorded", [False, True])
async def test_expanded_redactions_fit_history_contract(worker, tmp_path, monkeypatch, recorded):
    # A newly configured credential can expand previously valid fields beyond their wire bounds.
    secret = "xyz"
    tool = secret * 85
    normal_id = "normal"
    timestamp = secret * 21
    if recorded:
        store = worker.history_store
        item = HistoryItem(id="live:tool", role="assistant", kind="tool_call", timestamp=timestamp,
                           call_id=normal_id, content={"name": tool, "arguments": secret})
        async with store.recording(_BINDING, 1) as writer:
            await writer.append([item], session_id=SESSION)
    else:
        rollout(tmp_path / "codex", [{"type": "response_item", "timestamp": timestamp, "payload": {
            "type": "function_call", "name": tool, "call_id": normal_id, "arguments": secret,
        }}])
    monkeypatch.setenv("AGENTFLOW_PUSH_TOKEN", secret)
    for read_only in (False, True):
        page = await worker.read_history(HistoryQuery(session_id=SESSION, read_only=read_only))
        entry, = HistoryPage.model_validate_json(page.model_dump_json()).items
        assert entry.kind == "tool_call" and entry.call_id and entry.timestamp
        assert secret not in page.model_dump_json()
        if not read_only:
            assert entry.content.name and entry.content.arguments == "[REDACTED]"


async def test_invalid_final_history_page_is_a_query_failure(worker, monkeypatch):
    # A bad post-publication field must not escape to the connection driver.
    query = HistoryQuery(session_id=SESSION)
    bad = HistoryItem(id="bad", role="assistant", kind="message", content={"text": "content"})
    bad.timestamp = "x" * 65
    monkeypatch.setattr(worker, "_publish_history", AsyncMock(side_effect=[
        HistoryPage(session_id=SESSION, items=[bad]), HistoryPage(session_id=SESSION),
    ]))
    with pytest.raises(ConversationFailure, match="history_unreadable"):
        await worker.read_history(query)
    assert (await worker.read_history(query)).items == []


@pytest.mark.parametrize("recorded", [False, True])
async def test_unsafe_tool_ids_have_only_fixed_summaries(worker, tmp_path, monkeypatch, recorded):
    # Results arrive in reverse order. A shared redaction placeholder would pair the wrong call.
    ids = ["a-secret", "b-secret", "[REDACTED]"]
    if not recorded:
        ids.append("x" * 257)
    entries = [(key, "tool_call") for key in ids] + [(key, "tool_result") for key in reversed(ids)]
    if recorded:
        store = worker.history_store
        rows = [HistoryItem(id=f"live:{index}", role="assistant" if kind == "tool_call" else "tool",
                             kind=kind, call_id=key, content={"text": "private", "arguments": "private"})
                for index, (key, kind) in enumerate(entries)]
        async with store.recording(_BINDING, 1) as writer:
            await writer.append(rows, session_id=SESSION)
    else:
        rollout(tmp_path / "codex", [{"type": "response_item", "payload": {
            "type": "function_call" if kind == "tool_call" else "function_call_output",
            "name": "private", "arguments": "private", "output": "private", "call_id": key,
        }} for key, kind in entries])
    monkeypatch.setenv("AGENTFLOW_PUSH_TOKEN", "secret")
    page = await worker.read_history(HistoryQuery(session_id=SESSION))
    assert [(item.kind, item.call_id, item.content.model_dump(exclude_none=True)) for item in page.items] == [
        (kind, None, {"text": kind}) for _, kind in entries
    ]
