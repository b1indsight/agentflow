"""Project completed App Server items and native rollouts into standard history."""

import hashlib
import json
from collections import Counter
from collections.abc import Iterator, Mapping
from datetime import UTC, datetime
from pathlib import Path

from app.contracts.conversation import HistoryItem, HistoryQuery
from app.worker.agents.codex.history import CodexHistory
from app.worker.agents.history_file import fit_history_item, masked_message


def _blocks(content: list) -> Iterator[dict]:
    for block in content:
        if not isinstance(block, dict):
            continue
        kind = block.get("type")
        if kind in ("text", "inputText"):
            yield {"type": "input_text", "text": block.get("text")}
        elif kind in ("image", "audio", "inputImage", "inputAudio"):
            kind = {"inputImage": "image", "inputAudio": "audio"}.get(kind, kind)
            url = block.get("url") or block.get(f"{kind}Url")
            if isinstance(block.get("data"), str) and isinstance(block.get("mimeType"), str):
                url = f"data:{block['mimeType']};base64,{block['data']}"
            yield {"type": f"input_{kind}", f"{kind}_url": url}
        elif kind == "localImage":
            # Composer images already have controller references in the prompt.
            yield {"type": "input_image"}
        else:
            yield block


def _payloads(item: dict, call_id: str) -> Iterator[dict]:
    """Expose only known display fields. A completed tool carries both sides of a call."""
    kind = item.get("type")
    if kind in ("agentMessage", "plan"):
        yield {"type": "message", "role": "assistant",
               "content": [{"type": "output_text", "text": item.get("text")}]}
    elif kind == "userMessage":
        yield {"type": "message", "role": "user", "content": list(_blocks(item.get("content", [])))}
    elif kind in ("commandExecution", "fileChange", "mcpToolCall", "dynamicToolCall",
                  "webSearch", "imageView", "imageGeneration", "collabAgentToolCall"):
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
            if isinstance(output, list):
                output = list(_blocks(output))
        elif kind == "imageGeneration" and isinstance(item.get("result"), str):
            args = {"revisedPrompt": item.get("revisedPrompt")}
            output = [{"type": "input_image", "image_url": "data:image/png;base64," + item["result"]}]
        else:
            args = {k: item[k] for k in ("query", "path", "revisedPrompt", "tool") if k in item}
            output = "[image]" if kind == "imageGeneration" else item.get("status")
        yield {"type": "function_call", "call_id": call_id, "name": item.get("tool") or kind,
               "arguments": json.dumps(args, ensure_ascii=False)}
        yield {"type": "function_call_output", "call_id": call_id,
               "output": output if output is not None else item.get("status", "")}
    else:
        yield {"type": kind}


class CodexHistoryConverter:
    """One converter per turn. Rollout conversion also works independently of a running turn."""

    def __init__(self, history: CodexHistory, secrets: tuple[str, ...] = ()):
        self.history = history.for_recording(secrets)
        self.occurrences: Counter[str] = Counter()

    def convert(self, session_id: str, source: Mapping[str, object] | Path) -> Iterator[HistoryItem]:
        """Yield finished items only. Match ID-less items by value and occurrence within each stream."""
        if isinstance(source, Path):
            yield from self.history.from_file(session_id, source)
            return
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
        for item in entries:
            if not isinstance(item, dict):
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
            timestamp = item.get("timestamp") or source.get("received_at")
            completed = item.get("completedAtMs")
            if isinstance(completed, int) and 0 <= completed < 253402300800000:
                instant = datetime.fromtimestamp(completed / 1000, UTC)
                timestamp = instant.isoformat(timespec="milliseconds").replace("+00:00", "Z")
            try:
                for index, payload in enumerate(_payloads(item, item.get("id") or digest)):
                    payload.update(phase=item.get("phase"), channel=item.get("channel"))
                    row = {"timestamp": timestamp, "payload": payload}
                    result = self.history.response(row, prefix + str(index))
                    if result:
                        fit_history_item(result)
                        yield result
            except (KeyError, TypeError, ValueError, RecursionError, OverflowError, OSError):
                yield masked_message(prefix + "masked")
