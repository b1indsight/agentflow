"""Shared redaction rules for history conversion, attachment registration and upgrades."""

import os
import re
from typing import Literal
from urllib.parse import quote
from uuid import uuid4

from app.contracts.conversation import (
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


def mask_invalid_unicode(value: str) -> str:
    """JSON decoding can leave unpaired surrogate code points that UTF-8 cannot encode."""
    return _SURROGATES.sub("[masked]", value)


def redact_history_field(value: str, secrets: tuple[str, ...] | None = None, limit: int | None = None) -> str:
    """Clean non-body fields before model validation, including expanded masks."""
    clean = FILE_URL.sub("[file]", redact_history_text(value, secrets))
    return "[REDACTED]" if limit and len(clean) > limit else clean


def unsafe_call_id(value: str | None, secrets: tuple[str, ...] | None = None) -> bool:
    """A masked ID cannot distinguish parallel calls."""
    return bool(value and (len(value) > MAX_HISTORY_TOOL_FIELD or "[REDACTED]" in value
                           or redact_history_field(value, secrets) != value))


def redact_history_text(value: str, secrets: tuple[str, ...] | None = None) -> str:
    """Legacy imports use credentials available at startup."""
    return mask_invalid_unicode(redact_agent_text(value, credential_values(os.environ) if secrets is None else secrets))


def tool_summary(
    item_id: str, timestamp: str | None, *, result: bool, truncated: bool = False,
) -> HistoryItem:
    """Drop the unpairable ID and all payloads before constructing media or attachment links."""
    kind: Literal["tool_call", "tool_result"] = "tool_result" if result else "tool_call"
    return HistoryItem(id=item_id, timestamp=timestamp, role="tool" if result else "assistant",
                       kind=kind, content=ConversationContent(text=kind), truncated=truncated)


def redact_history_item(item: HistoryItem, secrets: tuple[str, ...] | None = None) -> HistoryItem:
    """Apply current redaction rules to an existing HistoryItem, dropping unsafe tool payloads."""
    if secrets is None:
        secrets = credential_values(os.environ)
    if item.timestamp:
        item.timestamp = redact_history_field(item.timestamp, secrets, MAX_HISTORY_TIMESTAMP)
    if unsafe_call_id(item.call_id, secrets):
        return tool_summary(item.id, item.timestamp, result=item.kind == "tool_result", truncated=item.truncated)
    content = item.content
    if content.name:
        content.name = redact_history_field(content.name, secrets, MAX_HISTORY_TOOL_FIELD)
    if content.arguments:
        content.arguments = redact_history_field(content.arguments, secrets)
    content.text = redact_history_text(content.text, secrets)
    if item._attachments:
        item._attachments = [
            ref for ref in item._attachments
            if ref.link in content.text and redact_history_text(ref.name, secrets) == ref.name
        ]
    return item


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
