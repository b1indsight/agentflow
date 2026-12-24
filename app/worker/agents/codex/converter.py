"""Convert completed App Server events and share display rules with the rollout reader."""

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
from pathlib import Path
from typing import Literal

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
    fit_history_item,
    masked_message,
    redact_history_field,
    tool_summary,
    unsafe_call_id,
)
from app.worker.transfer import InlineMedia, save_history_file
from app.worker.workspace.credentials import credential_values, redact_agent_text

type MediaTarget = Path | Literal["inline"] | None

_IGNORED_RESPONSE_ITEMS = (
    "reasoning",
    "additional_tools",
    "compaction",
    "context_compaction",
    "compaction_trigger",
    "configuration_update",
)

_LIVE_TOOLS = (
    "commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
    "webSearch", "imageView", "imageGeneration", "collabAgentToolCall",
)


_MESSAGE_ROLES = ("user", "assistant", "system", "developer")
_NON_TEXT_BLOCK_PLACEHOLDERS = {
    "input_image": "[image]",
    "input_audio": "[audio]",
    "encrypted_content": "[encrypted_content]",
}
_IMAGE_HEADERS = tuple(f"data:image/{kind};base64," for kind in ("png", "jpeg", "webp"))


def hidden(item: dict) -> bool:
    """Exclude private and internal items before inspecting any display fields."""
    return (
        item.get("type") in _IGNORED_RESPONSE_ITEMS
        or item.get("phase") == "analysis"
        or item.get("channel") == "analysis"
    )


def redact_text(value: object, secrets: tuple[str, ...]) -> str:
    if not isinstance(value, str):
        raise TypeError("non-text history field")
    return redact_agent_text(value, secrets)


def redact_timestamp(value: object, secrets: tuple[str, ...]) -> str | None:
    return redact_history_field(value, secrets, MAX_HISTORY_TIMESTAMP) if isinstance(value, str) else None


def redact_tool_name(value: object, secrets: tuple[str, ...]) -> str:
    if not isinstance(value, str):
        raise TypeError("non-text tool name")
    return redact_history_field(value, secrets, MAX_HISTORY_TOOL_FIELD)


def _media_url(block: object, *, images: bool, live: bool) -> str:
    if not isinstance(block, dict):
        return ""
    kind = block.get("type")
    if live and kind in ("inputImage", "inputAudio", "image", "audio"):
        image = kind in ("inputImage", "image")
        url = block.get("url") or block.get("imageUrl" if image else "audioUrl")
        if isinstance(block.get("data"), str) and isinstance(block.get("mimeType"), str):
            url = f"data:{block['mimeType']};base64,{block['data']}"
    elif kind in ("input_image", "input_audio"):
        image = kind == "input_image"
        url = block.get("image_url" if image else "audio_url")
    else:
        return ""
    if not isinstance(url, str):
        return ""
    if image:
        return url if images and url.startswith(_IMAGE_HEADERS) else ""
    return url if url.startswith(("data:audio/wav;base64,", "data:audio/mpeg;base64,", "data:audio/mp3;base64,")) else ""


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


def _media(target: Path | Literal["inline"], url: str, selected: dict[str, Path | InlineMedia]) -> Path | InlineMedia | None:
    """Defer persistent media until registration. Native console queries still use their local cache."""
    if len(url) > len("data:image/jpeg;base64,") + MAX_FILE_BASE64:
        return None
    try:
        kind, data = _decode_audio(url) if url.startswith("data:audio/") else decode_image(url, max_bytes=MAX_FILE_BYTES)
        name = f"{hashlib.sha256(data).hexdigest()}.{kind}"
        if name in selected:
            return selected[name]
        if len(selected) >= MAX_LOCAL_FILES:
            return None
        media = InlineMedia(name, data)
        if target == "inline":
            selected[name] = media
        else:
            save_history_file(target.parent, target, media)
            selected[name] = target / name
        return selected[name]
    except (FileFailure, ValueError, OSError, wave.Error, EOFError, RuntimeError):
        return None  # Preserve the media placeholder and the rest of the conversation.


def _block_text(block: object, *, live: bool) -> str | None:
    if not isinstance(block, dict):
        return None
    kind = block.get("type")
    if live:
        if kind in ("image", "inputImage", "localImage"):
            return "[image]"
        if kind in ("audio", "inputAudio"):
            return "[audio]"
    if kind in ("input_text", "output_text") or live and kind in ("text", "inputText"):
        value = block.get("text")
        return value if isinstance(value, str) else None
    return _NON_TEXT_BLOCK_PLACEHOLDERS.get(kind) if isinstance(kind, str) else None


def _content_blocks(blocks: list, *, live: bool) -> str:
    """Keep known siblings, never echo a native block's unknown type or payload."""
    return "\n".join(MASKED if (value := _block_text(block, live=live)) is None else value for block in blocks)


def visible_message(role: object, blocks: list, *, live: bool = False) -> bool:
    return role in _MESSAGE_ROLES and any(_block_text(b, live=live) is not None for b in blocks)


def generated_image(data: str) -> tuple[str, dict[tuple[int, int], Path | InlineMedia]]:
    text = "[image]"
    image = _media("inline", "data:image/png;base64," + data, {})
    return text, {(0, len(text)): image} if image else {}


def redact_blocks(
    blocks: list, secrets: tuple[str, ...], *, live: bool = False, role: str = "tool",
    media: MediaTarget,
) -> tuple[str, dict[tuple[int, int], Path | InlineMedia]]:
    """Redact text before computing media spans. Composer uploads already have controller links."""
    if live:
        blocks = [block for block in blocks if isinstance(block, dict)]
    if media is None:
        return redact_text(_content_blocks(blocks, live=live), secrets), {}
    images = role == "tool" or role == "user" and not re.search(
        r"^image:[a-f0-9]{64}$", _content_blocks(blocks, live=live), re.MULTILINE,
    )
    parts: list[str] = []
    spans: dict[tuple[int, int], Path | InlineMedia] = {}
    selected: dict[str, Path | InlineMedia] = {}
    start = position = 0
    for i, block in enumerate(blocks):
        url = _media_url(block, images=images, live=live)
        if not url or (path := _media(media, url, selected)) is None:
            continue
        if start < i:
            body = _content_blocks(blocks[start:i], live=live)
            parts.append(redact_text(body, secrets))
            position += len(parts[-1]) + 1
        placeholder = "[audio]" if url.startswith("data:audio/") else "[image]"
        parts.append(placeholder)
        spans[position, position + len(placeholder)] = path
        position += len(placeholder) + 1
        start = i + 1
    if start < len(blocks):
        body = _content_blocks(blocks[start:], live=live)
        parts.append(redact_text(body, secrets))
    return "\n".join(parts), spans


class CodexHistoryConverter:
    """Convert stdout notifications for a single Codex turn."""

    def __init__(self, secrets: tuple[str, ...] = ()):
        self._secrets = secrets
        self.occurrences: Counter[str] = Counter()

    def convert(self, session_id: str, source: Mapping[str, object]) -> Iterator[HistoryItem]:
        """Yield finished items only. Match ID-less items by value and occurrence within each stream."""
        HistoryQuery(session_id=session_id)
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
        secrets = (*credential_values(os.environ), *self._secrets)
        received_at = source.get("received_at") or datetime.now(UTC).isoformat()
        for item in entries:
            if not isinstance(item, dict) or hidden(item):
                continue
            if item.get("id"):
                key = json.dumps([turn_id, item["id"]])
            else:
                # Terminal summaries may include earlier items missed on the live stream.
                raw = json.dumps([turn_id, item], sort_keys=True)
                fingerprint = hashlib.sha256(raw.encode()).hexdigest()
                counts[fingerprint] += 1
                key = json.dumps([turn_id, fingerprint, counts[fingerprint]])
            digest = hashlib.sha256(key.encode()).hexdigest()
            prefix = f"live:{digest}:"
            timestamp = item.get("timestamp") or received_at
            completed = item.get("completedAtMs")
            if isinstance(completed, int) and 0 <= completed < 253402300800000:
                instant = datetime.fromtimestamp(completed / 1000, UTC)
                timestamp = instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")
            try:
                timestamp = redact_timestamp(timestamp, secrets)
                kind = item.get("type")
                item_id = prefix + "0"
                if kind in ("agentMessage", "plan"):
                    if not isinstance(item.get("text"), str):
                        yield masked_message(item_id, timestamp)
                        continue
                    row = HistoryItem(id=item_id, timestamp=timestamp, role="assistant", kind="message",
                                      content=ConversationContent(text=redact_text(item["text"], secrets)))
                elif kind == "userMessage":
                    blocks = item.get("content")
                    if not isinstance(blocks, list) or not visible_message("user", blocks, live=True):
                        yield masked_message(item_id, timestamp)
                        continue
                    body, files = redact_blocks(blocks, secrets, live=True, role="user", media="inline")
                    content = ConversationContent(text=body)
                    if files:
                        row = LocalFileItem(id=item_id, timestamp=timestamp, role="user", kind="message",
                                            content=content, file_spans=files)
                    else:
                        row = HistoryItem(id=item_id, timestamp=timestamp, role="user", kind="message", content=content)
                elif kind == "contextCompaction":
                    row = HistoryItem(id=item_id, timestamp=timestamp, role="system", kind="message",
                                      content=ConversationContent(text="Codex 已压缩上下文。"))
                elif kind in _LIVE_TOOLS:
                    call_id = item.get("id") or digest
                    if not isinstance(call_id, str) or unsafe_call_id(call_id, secrets):
                        yield tool_summary(item_id, timestamp, result=False)
                        yield tool_summary(prefix + "1", timestamp, result=True)
                        continue
                    spans: dict[tuple[int, int], Path | InlineMedia] = {}
                    args: object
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
                    call = HistoryItem(
                        id=item_id, timestamp=timestamp, role="assistant", kind="tool_call", call_id=call_id,
                        content=ConversationContent(
                            name=redact_tool_name(item.get("tool") or kind, secrets),
                            arguments=redact_text(json.dumps(args, ensure_ascii=False), secrets),
                        ),
                    )
                    fit_history_item(call)
                    yield call
                    if output is None:
                        output = item.get("status", "")
                    if isinstance(output, list):
                        output, spans = redact_blocks(output, secrets, live=True, media="inline")
                    elif not spans:
                        output = redact_text(output, secrets)
                    content = ConversationContent(text=output)
                    if spans:
                        row = LocalFileItem(id=prefix + "1", timestamp=timestamp, role="tool", kind="tool_result",
                                            call_id=call_id, content=content, file_spans=spans)
                    else:
                        row = HistoryItem(id=prefix + "1", timestamp=timestamp, role="tool", kind="tool_result",
                                          call_id=call_id, content=content)
                else:
                    row = masked_message(item_id, timestamp)
                fit_history_item(row)
                yield row
            except (KeyError, TypeError, ValueError, RecursionError, OverflowError, OSError):
                yield masked_message(prefix + "masked")
