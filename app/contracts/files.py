"""Path-free file-link identifiers, transfer limits and operational errors."""

import base64
from typing import Annotated, Literal

from pydantic import Field

# Size limits apply to original bytes and their padded Base64 representation.
MAX_FILE_BYTES = 2 * 1024 * 1024
MAX_FILE_BASE64 = 4 * ((MAX_FILE_BYTES + 2) // 3)
FileId = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]
FileError = Literal[
    "file_not_found", "file_unreadable", "file_changed", "file_too_large",
    "worker_unavailable", "query_busy", "query_timeout", "invalid_response",
    "registration_unavailable",
]


class FileFailure(Exception):
    """Safe to expose at the HTTP boundary; never contains a filesystem exception."""

    def __init__(self, code: FileError) -> None:
        self.code = code
        super().__init__(code)


def decode_file(encoded: str) -> bytes:
    try:
        content = base64.b64decode(encoded, validate=True)
    except ValueError:
        raise FileFailure("invalid_response") from None
    if len(content) > MAX_FILE_BYTES:
        raise FileFailure("invalid_response")
    return content
