"""Display-only file references for exact task and result bodies."""

import hashlib
import re
from urllib.parse import unquote

from pydantic import BaseModel, ConfigDict, Field

_LABEL_MARKUP = re.compile(r"([\\\[\]`*~<>|]|(?<!\w)_|&(?=#?\w+;))")


def body_digest(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()


def bare_file_link(link: str, name: str | None = None) -> str:
    label = _LABEL_MARKUP.sub(r"\\\1", name or unquote(link.partition("#name=")[2]))
    # Markdown decodes character references in both the label and destination.
    link = re.sub(r"&(?=#?\w+;)", r"\\&", link)
    return f"[{label}]({link})"


class ActivityFile(BaseModel):
    """A public URL and character offsets, never a worker path or a replacement body."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)
    start: int = Field(ge=0)
    end: int = Field(gt=0)
    link: str = Field(pattern=r"^/api/files/[0-9a-f]{32}#name=[A-Za-z0-9%_.~-]{1,3072}$")
    bare: bool = False

    def shifted(self, offset: int) -> "ActivityFile":
        """Preserve file positions when a notice adds a heading before the original text."""
        return self.model_copy(update={"start": self.start + offset, "end": self.end + offset})


def linked_body(body: str, files: list[ActivityFile]) -> str:
    parts: list[str] = []
    cursor = 0
    for file in files:
        if not cursor <= file.start < file.end <= len(body):
            return body
        parts.extend((body[cursor:file.start], bare_file_link(file.link) if file.bare else file.link))
        cursor = file.end
    return "".join(parts) + body[cursor:]
