"""Shared redaction rules for history conversion, attachment registration and upgrades."""

import os
import re
from urllib.parse import quote
from uuid import uuid4

from app.contracts.conversation import MAX_HISTORY_TOOL_FIELD, Attachment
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
