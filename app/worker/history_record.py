"""The UTF-8 representation shared by Codex recording, recovery and SQLite upgrades."""

import hashlib
import json
import os
import re
from dataclasses import dataclass
from urllib.parse import quote
from uuid import uuid4

from pydantic import Field

from app.contracts.conversation import (
    MAX_HISTORY_CONTENT,
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    Attachment,
    ConversationContent,
    HistoryItem,
)
from app.worker.workspace.credentials import credential_values, redact_agent_text

_SURROGATES = re.compile(r"[\ud800-\udfff]+")
PUBLIC_PATH = re.compile(r"/api/files/[0-9a-f]{32}")
# Match local paths at destination boundaries, never the path component of an external URL.
_FILE_START = r"""(?:^|(?<=[`=\s(<"'])|(?<=\]:))/api/files/"""
FILE_URL = re.compile(_FILE_START + r"[0-9a-f]{32}(?:#name=[A-Za-z0-9%_.~-]*)?")
CLIPPED_ID = re.compile(_FILE_START + r"[0-9a-f]{1,31}(?=$|…)")
_LEGACY_LINK = re.compile(r"attachment:[0-9]+|" + FILE_URL.pattern)


def mask_invalid_unicode(value: str) -> str:
    """JSON decoding can leave unpaired surrogate code points that UTF-8 cannot encode."""
    return _SURROGATES.sub("[masked]", value)


def redact_history_field(value: str, secrets: tuple[str, ...], limit: int | None = None) -> str:
    """Clean non-body fields before model validation, including expanded masks."""
    clean = FILE_URL.sub("[file]", mask_invalid_unicode(redact_agent_text(value, secrets)))
    return "[REDACTED]" if limit and len(clean) > limit else clean


def unsafe_call_id(value: str | None, secrets: tuple[str, ...]) -> bool:
    """A masked ID cannot distinguish parallel calls."""
    return bool(value and (len(value) > MAX_HISTORY_TOOL_FIELD or "[REDACTED]" in value
                           or redact_history_field(value, secrets) != value))


class _ReadOnlyItem(HistoryItem):
    """A projected Worker item, charged at its final wire size and safe to pass through once."""


def read_only_item(item: HistoryItem, *, codex: bool, anonymous_id: str | None = None) -> HistoryItem:
    """Project before paging when supported, with the same fallback for other adapters."""
    if isinstance(item, _ReadOnlyItem):
        return item
    call_id = None
    if item.call_id:
        call_id = anonymous_id or hashlib.sha256(item.call_id.encode()).hexdigest()
    content = item.content if item.public_role else ConversationContent()
    if codex and item.public_role:
        content = ConversationContent(text=FILE_URL.sub(lambda m: "*" * len(m.group()), content.text))
    return _ReadOnlyItem(id=item.id, role=item.role, kind=item.kind, timestamp=item.timestamp,
                         truncated=item.truncated, call_id=call_id, content=content)


class StoredItem(HistoryItem):
    """The anonymous pairing key is local metadata, never a new wire field."""

    anonymous_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$", exclude_if=lambda value: value is None)

    @classmethod
    def from_item(cls, item: HistoryItem) -> "StoredItem":
        """Keep the converted fields unchanged and persist the pairing key once."""
        anonymous = hashlib.sha256(item.call_id.encode()).hexdigest() if item.call_id else None
        return cls.model_validate(dict(item.model_dump(), anonymous_id=anonymous))


@dataclass(frozen=True, slots=True)
class HistoryRow:
    """Only finalized JSON and its exact file associations reach the append transaction."""

    key: str
    raw: str
    attachments: tuple[Attachment, ...]
    length: int

    @classmethod
    def encode(cls, key: str, raw: str, refs: list[Attachment]) -> "HistoryRow":
        return cls(key, raw, tuple(refs), len(raw.encode()) + 1)

    @classmethod
    def finalize(cls, key: str, item: StoredItem, refs: list[Attachment], raw: str | None = None) -> "HistoryRow":
        """Only links present in the finalized body can retain a private association."""
        item.content.check_history_limit()
        used = {match.group() for match in FILE_URL.finditer(item.content.text)} if refs else set()
        return cls.encode(key, raw or item.model_dump_json(), [ref for ref in refs if ref.link in used])


def _display_name(name: str, secrets: tuple[str, ...]) -> str:
    """Mask the entire sensitive basename at its URL width, retaining only a clean extension."""
    name = mask_invalid_unicode(name)
    redacted = redact_agent_text(name, secrets)
    if redacted == name:
        return name
    extension = re.search(r"\.[a-zA-Z0-9]{1,10}\Z", name)
    suffix = extension.group() if extension and redacted.endswith(extension.group()) else ""
    return "_" * (len(quote(name, safe="")) - len(suffix)) + suffix


def local_attachment(handle: str, name: str, media_type: str, original: str,
                     secrets: tuple[str, ...] = ()) -> Attachment:
    """Use one fixed-width local ID per destination and encode the filename exactly once."""
    local = handle if re.fullmatch("[0-9a-f]{32}", handle) and handle not in original else uuid4().hex
    name = _display_name(name, (*credential_values(os.environ), *secrets))
    return Attachment(handle, name, media_type, f"/api/files/{local}#name={quote(name, safe='')}")


def upgrade_record(key: str, raw: str, refs: list[Attachment]) -> HistoryRow:
    """Adapt legacy fields to the converter's rules, preserving unchanged JSON bytes."""
    data = json.loads(raw)
    if "content" not in data:
        return HistoryRow.encode(key, raw, refs)
    secrets = credential_values(os.environ)
    item = HistoryItem.model_validate(data)
    converted = item.model_copy(deep=True)
    if converted.timestamp:
        converted.timestamp = redact_history_field(converted.timestamp, secrets, MAX_HISTORY_TIMESTAMP)
    if unsafe_call_id(converted.call_id, secrets):
        converted.call_id = None
        converted.content = ConversationContent(text=converted.kind)
    else:
        content = converted.content
        if content.name:
            content.name = redact_history_field(content.name, secrets, MAX_HISTORY_TOOL_FIELD)
        if content.arguments:
            content.arguments = redact_history_field(content.arguments, secrets)
        content.text = mask_invalid_unicode(redact_agent_text(content.text, secrets))
    stored = StoredItem.from_item(converted)
    text = stored.content.text
    links = {ref.link: local_attachment(ref.handle, ref.name, ref.media_type, text)
             for ref in refs if _LEGACY_LINK.fullmatch(ref.link)}

    # One compact marker can occur thousands of times in a valid old row.
    remaining = MAX_HISTORY_CONTENT - stored.content.byte_size()

    def resolve(match: re.Match[str]) -> str:
        nonlocal remaining
        marker = match.group()
        if marker in links:
            url = links[marker].link
            growth = len(url) - len(marker)  # Both representations are ASCII.
            if growth <= remaining:
                remaining -= growth
                return url
            return "[file]"
        return marker if marker.startswith("attachment:") else "[file]"

    stored.content.text = _LEGACY_LINK.sub(resolve, text)
    unchanged = stored.model_dump() == item.model_dump()
    return HistoryRow.finalize(key, stored, list(links.values()), raw if unchanged else None)
