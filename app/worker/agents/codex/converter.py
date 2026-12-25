"""Convert completed App Server events and recovered rollout records to HistoryItem."""

import base64
import hashlib
import io
import json
import os
import re
import wave
from collections import Counter
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from typing import Any, Literal

from pydantic import SecretStr

from app.contracts.conversation import (
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    ConversationContent,
    HistoryItem,
    HistoryQuery,
)
from app.contracts.files import MAX_FILE_BASE64, MAX_FILE_BYTES, FileFailure
from app.contracts.input_images import decode_image
from app.worker.agents.history_file import (
    MASKED,
    MAX_LOCAL_FILES,
    LocalFileItem,
    masked_message,
)
from app.worker.history_redaction import redact_history_field, redact_history_text, unsafe_call_id
from app.worker.transfer import InlineMedia
from app.worker.workspace.credentials import credential_values

_IGNORED_RESPONSE_ITEMS = (
    "reasoning", "additional_tools", "compaction", "context_compaction", "compaction_trigger", "configuration_update",
)
_LIVE_TOOLS = (
    "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
    "webSearch", "imageView", "imageGeneration", "collabAgentToolCall",
)


_MESSAGE_ROLES = ("user", "assistant", "system", "developer")
_AUDIO_HEADERS = tuple(f"data:audio/{kind};base64," for kind in ("wav", "mpeg", "mp3"))
_IMAGE_HEADERS = tuple(f"data:image/{kind};base64," for kind in ("png", "jpeg", "webp"))


def hidden(item: dict) -> bool:
    """Exclude private and internal items before inspecting any display fields."""
    return item.get("type") in _IGNORED_RESPONSE_ITEMS or "analysis" in (item.get("phase"), item.get("channel"))


def redact_text(value: object, secrets: tuple[str, ...]) -> str:
    if not isinstance(value, str):
        raise TypeError("non-text history field")
    return redact_history_text(value, secrets)


def redact_timestamp(value: object, secrets: tuple[str, ...]) -> str | None:
    return redact_history_field(value, secrets, MAX_HISTORY_TIMESTAMP) if isinstance(value, str) else None


def redact_tool_name(value: object, secrets: tuple[str, ...]) -> str:
    if not isinstance(value, str):
        raise TypeError("non-text tool name")
    return redact_history_field(value, secrets, MAX_HISTORY_TOOL_FIELD)


def _block(block: object, live: bool) -> tuple[str | None, str]:
    """Read a display value and optional media URL once, without exposing unknown payloads."""
    if not isinstance(block, dict):
        return None, ""
    kind = block.get("type")
    if kind in ("input_text", "output_text") or live and kind in ("text", "inputText"):
        text = block.get("text")
        return (text if isinstance(text, str) else None), ""
    if kind == "encrypted_content":
        return "[encrypted_content]", ""
    if live and kind == "localImage":
        return "[image]", ""
    if live and kind in ("inputImage", "inputAudio", "image", "audio"):
        image = kind in ("inputImage", "image")
        url = block.get("url") or block.get("imageUrl" if image else "audioUrl")
        if isinstance(block.get("data"), str) and isinstance(block.get("mimeType"), str):
            url = f"data:{block['mimeType']};base64,{block['data']}"
    elif kind in ("input_image", "input_audio"):
        image = kind == "input_image"
        url = block.get("image_url" if image else "audio_url")
    else:
        return None, ""
    if not isinstance(url, str) or not url.startswith(_IMAGE_HEADERS if image else _AUDIO_HEADERS):
        url = ""
    return ("[image]" if image else "[audio]"), url


def _decode_audio(url: str) -> tuple[str, bytes]:
    """Check the container before exposing an inline recording as a local file."""
    header, _, encoded = url.partition(",")
    data = base64.b64decode(encoded, validate=True)
    if len(data) > MAX_FILE_BYTES:
        raise ValueError("oversized recording")
    if header == "data:audio/wav;base64":
        if len(data) < 12 or int.from_bytes(data[4:8], "little") + 8 != len(data):
            raise ValueError("invalid WAV length")
        with wave.open(io.BytesIO(data)) as audio:
            frames = audio.getnframes()
            if not frames or len(audio.readframes(frames)) != frames * audio.getnchannels() * audio.getsampwidth():
                raise ValueError("empty or truncated WAV")
        return "wav", data

    # An ID3 tag alone does not establish that the file contains Layer III audio.
    start = 0
    if data.startswith(b"ID3"):
        if len(data) < 10 or any(byte >= 128 for byte in data[6:10]):
            raise ValueError("invalid ID3 size")
        for byte in data[6:10]:
            start = start * 128 + byte
        start += 10
    frame = data[start:start + 4]
    if (len(frame) < 4 or frame[0] != 255 or frame[1] & 0xFE not in (0xFA, 0xF2, 0xE2)
            or frame[2] >> 4 in (0, 15) or frame[2] & 12 == 12):
        raise ValueError("invalid MP3 frame")
    # Layer III uses 1152 samples per frame in MPEG-1 and 576 in MPEG-2/2.5.
    version = (frame[1] >> 3) & 3
    rates = ((0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320) if version == 3
             else (0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160))
    sample_rate = (44100, 48000, 32000)[(frame[2] >> 2) & 3] // {3: 1, 2: 2, 0: 4}[version]
    length = (144000 if version == 3 else 72000) * rates[frame[2] >> 4] // sample_rate
    if start + length + ((frame[2] >> 1) & 1) > len(data):
        raise ValueError("truncated MP3 frame")
    return "mp3", data


def _media(url: str, selected: dict[str, InlineMedia]) -> InlineMedia | None:
    """Keep media in memory until the attempt registers it."""
    if len(url) > len("data:image/jpeg;base64,") + MAX_FILE_BASE64:
        return None
    try:
        kind, data = _decode_audio(url) if url.startswith("data:audio/") else decode_image(url, max_bytes=MAX_FILE_BYTES)
        name = f"{hashlib.sha256(data).hexdigest()}.{kind}"
        if name not in selected and len(selected) < MAX_LOCAL_FILES:
            selected[name] = InlineMedia(name, data)
        return selected.get(name)
    except (FileFailure, ValueError, OSError, wave.Error, EOFError, RuntimeError):
        return None  # Preserve the media placeholder and the rest of the conversation.


def generated_image(data: str) -> tuple[str, dict[tuple[int, int], InlineMedia]]:
    text = "[image]"
    image = _media("data:image/png;base64," + data, {})
    return text, {(0, len(text)): image} if image else {}


def _blocks(blocks: list, live: bool) -> list[tuple[str | None, str]]:
    return [_block(b, live) for b in blocks if not live or isinstance(b, dict)]


def redact_blocks(
    values: list[tuple[str | None, str]], secrets: tuple[str, ...], *, role: str = "tool",
) -> tuple[str, dict[tuple[int, int], InlineMedia]]:
    """Redact text before computing media spans. Composer uploads already have controller links."""
    texts = [text if text is not None else MASKED for text, _ in values]
    images = role == "tool" or role == "user" and not re.search(r"^image:[a-f0-9]{64}$", "\n".join(texts), re.MULTILINE)
    parts: list[str] = []
    spans: dict[tuple[int, int], InlineMedia] = {}
    selected: dict[str, InlineMedia] = {}
    start = position = 0
    for i, (_, url) in enumerate(values):
        if not url or (not images and texts[i] == "[image]") or not (media := _media(url, selected)):
            continue
        if start < i:
            parts.append(redact_text("\n".join(texts[start:i]), secrets))
            position += len(parts[-1]) + 1
        parts.append(texts[i])
        spans[position, position + len(texts[i])] = media
        position += len(texts[i]) + 1
        start = i + 1
    if start < len(texts):
        parts.append(redact_text("\n".join(texts[start:]), secrets))
    return "\n".join(parts), spans


def _tool_name(entry: Any) -> Any:
    match entry:
        case {"name": str(name)} if name:
            return name
        case {"function": {"name": str(name)}} if name:
            return name
    return entry


def _compaction(row: Mapping[str, Any]) -> str:
    # Only counters are public; a checkpoint may contain the entire private context.
    payload = row.get("payload", {})
    record = payload.get("latest_token_usage_record")
    usage = record.get("usage") if isinstance(record, dict) else None
    body = "Codex 已压缩上下文。"
    before = row.get("before")
    after = row.get("after")
    if before is not None or after is not None:
        left = f"{before:,}" if before is not None else "未知"
        right = f"{after:,}" if after is not None else "未知"
        body += f"上下文估算：{left} → {right} tokens"
        if before and after is not None and after != before:
            direction = "减少" if after < before else "增加"
            body += f"（{direction} {abs(after - before) / before:.1%}）"
        body += "。"
    if isinstance(usage, dict):
        counts = [f"{label} {value:,}" for key, label in (
            ("input_tokens", "输入"), ("output_tokens", "输出"), ("total_tokens", "合计"),
        ) if type(value := usage.get(key)) is int and value >= 0]
        if counts:
            matched = payload.get("compaction_response_id") and payload["compaction_response_id"] == record.get("response_id")
            body += ("本次压缩调用：" if matched else "最近一次用量：") + " · ".join(counts) + " tokens。"
    return body


type _ToolFields = tuple[object, object, object, dict[tuple[int, int], InlineMedia]]


def _live_tool(item: dict) -> _ToolFields:
    kind = item["type"]
    spans: dict[tuple[int, int], InlineMedia] = {}
    args: object
    name = item.get("tool") or kind
    if kind == "commandExecution":
        args = {"command": item.get("command"), "cwd": item.get("cwd")}
        output = item.get("aggregatedOutput")
    elif kind == "fileChange":
        args = item.get("changes")
        output = item.get("status")
    elif kind in ("mcpToolCall", "dynamicToolCall"):
        args = item.get("arguments")
        result = item.get("result")
        output = result.get("content") if isinstance(result, dict) else item.get("contentItems")
        error = item.get("error")
        if isinstance(error, dict) and isinstance(error.get("message"), str):
            output = error["message"]
    elif kind == "imageGeneration" and isinstance(item.get("result"), str):
        args = {"revisedPrompt": item.get("revisedPrompt")}
        output, spans = generated_image(item["result"])
    else:
        args = {k: item[k] for k in ("query", "path", "revisedPrompt", "tool") if k in item}
        output = "[image]" if kind == "imageGeneration" else item.get("status")
    if output is None:
        output = item.get("status", "")
    return name, args, output, spans


def _rollout_tool(item: dict) -> _ToolFields:
    kind = item["type"]
    spans: dict[tuple[int, int], InlineMedia] = {}
    args: object = None
    output = item.get("output")
    name = item.get("tool") or kind
    if kind in ("function_call", "custom_tool_call"):
        if not isinstance(item.get("call_id"), str):
            raise TypeError("invalid call id")
        name = item["name"]
        args = item["arguments" if kind == "function_call" else "input"]
        if not isinstance(args, str):
            raise TypeError("invalid arguments")
    elif kind in ("local_shell_call", "web_search_call"):
        name = kind.removesuffix("_call")
        args = item.get("action")
        if isinstance(args, dict):
            args = {key: value for key, value in args.items() if value is not None}
            if isinstance(args.get("env"), dict):
                args["env"] = dict.fromkeys(args["env"], "[REDACTED]")
        elif args is None:
            args = {"status": item["status"]} if kind == "web_search_call" and "status" in item else ""
    elif kind == "tool_search_call":
        name, args = "tool_search", item.get("arguments") or ""
    elif kind == "tool_search_output":
        tools = item.get("tools")
        summary = {"status": item["status"]} if "status" in item else {}
        if tools is not None:
            summary["tools"] = [_tool_name(t) for t in tools] if isinstance(tools, list) else tools
        output = json.dumps(summary, ensure_ascii=False) if summary else ""
    elif kind == "image_generation_call":
        name = "image_generation"
        summary = {key: item[key] for key in ("status", "revised_prompt") if item.get(key)}
        if item.get("result"):
            summary["result"] = "[image]"
            if isinstance(item["result"], str):
                _, spans = generated_image(item["result"])
        args = summary or "[image]"
    return name, args, output, spans


def tool_summary(item_id: str, timestamp: str | None, *, result: bool) -> HistoryItem:
    """Drop the unpairable ID and all payloads before constructing media or attachment links."""
    kind: Literal["tool_call", "tool_result"] = "tool_result" if result else "tool_call"
    return HistoryItem(id=item_id, timestamp=timestamp, role="tool" if result else "assistant",
                       kind=kind, content=ConversationContent(text=kind))


class CodexHistoryConverter:
    """Convert live and imported Codex events with the same display rules."""

    def __init__(self, secrets: tuple[str, ...] = ()):
        self._secrets = tuple(SecretStr(value) for value in secrets)
        self.occurrences: Counter[str] = Counter()

    def convert(self, session_id: str, source: Mapping[str, object], *,
                offset: int | None = None) -> Iterator[HistoryItem]:
        """An offset identifies an imported record. Live events use the turn and item IDs."""
        HistoryQuery(session_id=session_id)
        secrets = (*credential_values(os.environ), *(v.get_secret_value() for v in self._secrets))
        if offset is not None:
            item_id = f"file:{offset}"
            timestamp = redact_timestamp(source.get("timestamp"), secrets)
            if source.get("type") == "compacted":
                yield HistoryItem(id=item_id, timestamp=timestamp, role="system", kind="message",
                                  content=ConversationContent(text=_compaction(source)))
                return
            item = source.get("payload") if source.get("type") == "response_item" else None
            if not isinstance(item, dict):
                yield masked_message(item_id, timestamp)
                return
            entries: list[object] = [item]
        else:
            params = source.get("params")
            if not isinstance(params, dict) or params.get("threadId") != session_id:
                return
            if source.get("method") == "item/completed":
                turn_id = params.get("turnId")
                entries = [params.get("item")]
                counts = self.occurrences
            elif source.get("method") == "turn/completed":
                turn = params.get("turn")
                if not isinstance(turn, dict) or not isinstance(turn.get("items"), list):
                    return
                turn_id = turn.get("id")
                entries = turn["items"]
                counts = Counter()
            else:
                return
            if not isinstance(turn_id, str) or not turn_id:
                return
            received_at = source.get("received_at") or datetime.now(UTC).isoformat()
        for item in entries:
            if not isinstance(item, dict) or hidden(item):
                continue
            digest = None
            if offset is None:
                if item.get("id"):
                    key = json.dumps([turn_id, item["id"]])
                else:
                    # Terminal summaries may include earlier items missed on the live stream.
                    raw = json.dumps([turn_id, item], sort_keys=True)
                    fingerprint = hashlib.sha256(raw.encode()).hexdigest()
                    counts[fingerprint] += 1
                    key = json.dumps([turn_id, fingerprint, counts[fingerprint]])
                digest = hashlib.sha256(key.encode()).hexdigest()
                item_id = f"live:{digest}:0"
                raw_timestamp = item.get("timestamp") or received_at
                completed = item.get("completedAtMs")
                if isinstance(completed, int) and 0 <= completed < 253402300800000:
                    instant = datetime.fromtimestamp(completed / 1000, UTC)
                    raw_timestamp = instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")
                timestamp = redact_timestamp(raw_timestamp, secrets)
            try:
                for result in self._convert_item(item, item_id, timestamp, secrets, digest=digest):
                    if isinstance(result, LocalFileItem):
                        result.file_secrets = self._secrets
                    yield result
            except (AttributeError, KeyError, TypeError, ValueError, RecursionError, OverflowError, OSError):
                yield masked_message(item_id if digest is None else f"live:{digest}:masked")

    @staticmethod
    def _convert_item(item: dict, item_id: str, timestamp: str | None, secrets: tuple[str, ...],
                      *, digest: str | None = None) -> Iterator[HistoryItem]:
        live = digest is not None
        kind = item.get("type")
        if kind in (("agentMessage", "plan", "userMessage") if live else ("message", "agent_message")):
            role: Any = ("user" if kind == "userMessage" else "assistant") if live else item.get("role")
            blocks = item.get("content")
            if kind in ("agentMessage", "plan"):
                blocks = [{"type": "text", "text": item.get("text")}]
            if kind == "agent_message":
                role = "assistant"
                author, recipient = item.get("author"), item.get("recipient")
                if isinstance(blocks, list) and isinstance(author, str) and author and isinstance(recipient, str) and recipient:
                    blocks = [{"type": "output_text", "text": f"[{author} -> {recipient}]"}, *blocks]
            values = _blocks(blocks, live) if isinstance(blocks, list) else []
            if role not in _MESSAGE_ROLES or not any(text is not None for text, _ in values):
                yield masked_message(item_id, timestamp)
                return
            body, files = redact_blocks(values, secrets, role=role)
            content = ConversationContent(text=body)
            yield LocalFileItem(id=item_id, timestamp=timestamp, role=role, kind="message",
                                content=content, file_spans=files)
            return
        if kind == "contextCompaction":
            yield HistoryItem(id=item_id, timestamp=timestamp, role="system", kind="message",
                              content=ConversationContent(text="Codex 已压缩上下文。"))
            return

        results = ("function_call_output", "custom_tool_call_output", "tool_search_output")
        calls = ("function_call", "custom_tool_call", "local_shell_call", "web_search_call",
                 "tool_search_call", "image_generation_call")
        if kind not in (_LIVE_TOOLS if live else calls + results):
            yield masked_message(item_id, timestamp)
            return
        call_id = (item.get("id") or digest) if live else next(
            (v for v in (item.get("call_id"), item.get("id")) if isinstance(v, str) and v), None,
        )
        result_id = item_id[:-1] + "1" if live else item_id
        if (call_id is not None and not isinstance(call_id, str)) or unsafe_call_id(call_id, secrets):
            if kind not in results:
                yield tool_summary(item_id, timestamp, result=False)
            if live or kind in results:
                yield tool_summary(result_id, timestamp, result=True)
            return
        extract = _live_tool if live else _rollout_tool
        name, args, output, spans = extract(item)
        if kind not in results:
            arguments = args if not live and isinstance(args, str) else json.dumps(args, ensure_ascii=False)
            content = ConversationContent(name=redact_tool_name(name, secrets), arguments=redact_history_field(arguments, secrets))
            if spans and not live:
                content.text = "[image]"
            yield LocalFileItem(id=item_id, timestamp=timestamp, role="assistant", kind="tool_call",
                                call_id=call_id, content=content, file_spans={} if live else spans)
            if not live:
                return
        if isinstance(output, list):
            output, spans = redact_blocks(_blocks(output, live), secrets)
        elif not spans or not isinstance(output, str):
            output = redact_text(output, secrets)
        content = ConversationContent(text=output)
        yield LocalFileItem(id=result_id, timestamp=timestamp, role="tool", kind="tool_result",
                            call_id=call_id, content=content, file_spans=spans)
