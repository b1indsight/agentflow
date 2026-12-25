"""SQLite history format shared by HistoryStore and the one-time schema migration."""

import json
import re
import sqlite3

from pydantic_core import to_json

from app.contracts.conversation import (
    MAX_HISTORY_CONTENT,
    MAX_HISTORY_TIMESTAMP,
    MAX_HISTORY_TOOL_FIELD,
    Attachment,
    ConversationContent,
    HistoryItem,
)
from app.worker.history_redaction import (
    FILE_URL,
    local_attachment,
    redact_history_field,
    redact_history_text,
    unsafe_call_id,
)

_LEGACY_LINK = re.compile(r"attachment:[0-9]+|" + FILE_URL.pattern)


def decode_history_item(raw: str) -> HistoryItem:
    """Separate SQLite-only metadata before validating the public history contract."""
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise TypeError("invalid history item")
    anonymous = data.pop("anonymous_id", None)
    if anonymous is not None and (not isinstance(anonymous, str) or not re.fullmatch("[0-9a-f]{64}", anonymous)):
        raise ValueError("invalid anonymous call ID")
    item = HistoryItem.model_validate(data)
    item._anonymous_id = anonymous
    return item


def encode_history_item(item: HistoryItem, *, original: str | None = None) -> tuple[bytes, list[Attachment]]:
    """Serialize once before the write lock. Only persisted links keep private associations."""
    item.content.check_history_limit()
    refs = item._attachments
    if refs:
        used = {match.group() for match in FILE_URL.finditer(item.content.text)}
        refs = [ref for ref in refs if ref.link in used]
    if anonymous := item.anonymous_id:
        return to_json(dict(item.model_dump(), anonymous_id=anonymous)), refs
    return (original or item.model_dump_json()).encode(), refs


def _upgrade_record(raw: str, refs: list[Attachment]) -> tuple[bytes, list[Attachment]]:
    """Adapt legacy fields to the converter's rules, preserving unchanged JSON bytes."""
    data = json.loads(raw)
    if "content" not in data:
        return raw.encode(), refs
    item = HistoryItem.model_validate(data)
    converted = item.model_copy(deep=True)
    if converted.timestamp:
        converted.timestamp = redact_history_field(converted.timestamp, limit=MAX_HISTORY_TIMESTAMP)
    if unsafe_call_id(converted.call_id):
        converted.call_id = None
        converted.content = ConversationContent(text=converted.kind)
    else:
        content = converted.content
        if content.name:
            content.name = redact_history_field(content.name, limit=MAX_HISTORY_TOOL_FIELD)
        if content.arguments:
            content.arguments = redact_history_field(content.arguments)
        content.text = redact_history_text(content.text)
    text = converted.content.text
    links = {ref.link: local_attachment(ref.handle, ref.name, ref.media_type, text)
             for ref in refs if _LEGACY_LINK.fullmatch(ref.link)}

    # One compact marker can occur thousands of times in a valid old row.
    remaining = MAX_HISTORY_CONTENT - converted.content.byte_size()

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

    converted.content.text = _LEGACY_LINK.sub(resolve, text)
    converted._attachments = list(links.values())
    return encode_history_item(converted, original=raw if converted == item else None)


def insert_history_row(db: sqlite3.Connection, flow: int, attempt: int, offset: int,
                       key: str, raw: bytes, refs: list[Attachment]) -> int:
    """Store the measured UTF-8 bytes as SQLite text, with the same offset for every attachment."""
    db.execute("INSERT INTO history_items VALUES (?,?,?,?,CAST(? AS TEXT))", (flow, attempt, offset, key, raw))
    for position, ref in enumerate(refs):
        db.execute("INSERT INTO history_attachments VALUES (?,?,?,?,?,?,?,?)",
                   (flow, attempt, offset, position, ref.name, ref.media_type, ref.handle, ref.link))
    return offset + len(raw) + 1


def migrate_history(db: sqlite3.Connection) -> None:
    """Rekey main's ordinal history, staging both tables to avoid offset collisions."""
    db.execute("CREATE TEMP TABLE old_items AS SELECT * FROM history_items")
    db.execute("CREATE TEMP TABLE old_refs AS SELECT * FROM history_attachments")
    db.execute("CREATE INDEX old_refs_lookup ON old_refs(flow_id,attempt_id,seq,position)")
    db.execute("DELETE FROM history_attachments")
    db.execute("DELETE FROM history_items")
    previous = None
    offset = 0
    rows = db.execute("SELECT * FROM old_items ORDER BY flow_id,attempt_id,seq")
    for flow, attempt, seq, key, raw in rows:
        if previous != (flow, attempt):
            previous = flow, attempt
            offset = 0
        refs = [Attachment(*row) for row in db.execute(
            "SELECT handle,name,media_type,link FROM old_refs WHERE flow_id=? AND attempt_id=? AND seq=? "
            "ORDER BY position", (flow, attempt, seq),
        )]
        offset = insert_history_row(db, flow, attempt, offset, key, *_upgrade_record(raw, refs))
    db.execute("DROP TABLE old_refs")
    db.execute("DROP TABLE old_items")
