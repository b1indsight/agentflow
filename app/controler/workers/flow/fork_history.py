"""Select an inclusive conversation prefix and redact it before inference."""

import re
from collections import defaultdict, deque
from collections.abc import AsyncIterator
from dataclasses import dataclass
from xml.etree import ElementTree as ET

from app.contracts.conversation import ConversationFailure, ConversationItem
from app.contracts.protocol.tools import ForkCandidate, ForkChoices, ForkFlow
from app.controler.workers.conversation import ConversationService
from app.domain.inference_models import MAX_INPUT_BYTES


class ForkRejected(Exception):
    """A public reason why the requested snapshot cannot be used."""


@dataclass(frozen=True)
class ForkHistory:
    item_id: str
    xml: str


@dataclass(frozen=True)
class _Record:
    kind: str
    call_id: str | None
    text: str = ""


def _masked_history(records: list[_Record]) -> str:
    """Keep pending nodes in request order even when results arrive out of order."""
    nodes: list[ET.Element] = []
    pending: dict[str, deque[ET.Element]] = defaultdict(deque)
    for record in records:
        kind, key = record.kind, record.call_id
        if kind in ("user", "assistant"):
            node = ET.Element("message", role=kind)
            node.text = record.text
        elif kind == "tool_result" and key and pending.get(key):
            pending[key].popleft().attrib.pop("status")
            continue
        else:
            node = ET.Element("masked", type=kind)
            if kind == "tool_call":
                node.set("count", "1")
                node.set("status", "not_complete")
                if key:
                    pending[key].append(node)
        nodes.append(node)
    root = ET.Element("history")
    for node in nodes:
        if (len(root) and root[-1].get("type") == node.get("type") == "tool_call"
                and root[-1].get("status") == node.get("status")):
            root[-1].set("count", str(int(root[-1].attrib["count"]) + 1))
        else:
            root.append(node)
    return ET.tostring(root, encoding="unicode")


def _candidate(item: ConversationItem, excerpt: str) -> ForkCandidate | None:
    if item.kind != "message" or item.role not in ("user", "assistant"):
        return None
    text = item.content.text
    at = text.find(excerpt)
    if at < 0:
        return None
    return ForkCandidate(item_id=item.id, role=item.role, timestamp=item.timestamp,
                         excerpt=text[max(0, at - 80):at + len(excerpt) + 80])


async def _items(service: ConversationService, flow_id: int, attempt_id: int) -> AsyncIterator[ConversationItem]:
    cursor = None
    while True:
        page = await service.read(flow_id, cursor, 100, attempt_id)
        if page.unavailable_reason or any(s.status != "available" for s in page.sessions):
            raise ForkRejected(page.unavailable_reason or "history_unavailable")
        for item in page.items:
            yield item
        if not page.has_more:
            return
        if not page.next_cursor or page.next_cursor == cursor:
            raise ConversationFailure("cursor_invalid")
        cursor = page.next_cursor


async def select_history(
    service: ConversationService, command: ForkFlow, attempt_id: int,
) -> ForkHistory | ForkChoices:
    """Resolve literal matches across pages without retaining tool data or later messages."""
    records: list[_Record] = []
    candidates: list[ForkCandidate] = []
    cutoff = None
    end = size = 0
    async for item in _items(service, command.flow_id, attempt_id):
        if command.through:
            if candidate := _candidate(item, command.through):
                candidates.append(candidate)
                if len(candidates) > 100:
                    raise ForkRejected("too_many_matches: use a longer excerpt")
            # Later pages can still disambiguate the first hit, but never enter its prompt.
            if cutoff is not None:
                continue

        kind = item.role if item.kind == "message" else item.kind
        text = ""
        if kind in ("user", "assistant"):
            text = item.content.text
            if item.truncated:
                raise ForkRejected("history_truncated")
            if re.search(r"[\x00-\x08\x0b\x0c\x0e-\x1f\ufffe\uffff]", text):
                raise ForkRejected("history_unreadable")
            size += len(text.encode())
        if size > MAX_INPUT_BYTES or len(records) >= MAX_INPUT_BYTES:
            raise ForkRejected("history_limit")
        if text.strip() or kind not in ("user", "assistant"):
            records.append(_Record(kind, item.call_id, text))

        if command.through_item_id:
            if item.id == command.through_item_id:
                cutoff, end = item.id, len(records)
                break
        elif candidates or (not command.through and text.strip()):
            cutoff, end = item.id, len(records)

    if len(candidates) > 1:
        return ForkChoices(candidates=candidates)
    if cutoff is None:
        raise ForkRejected("position_not_found")
    del records[end:]
    if not any(record.text for record in records):
        raise ForkRejected("empty_history")
    return ForkHistory(cutoff, _masked_history(records))
