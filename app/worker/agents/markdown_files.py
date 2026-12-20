"""Register bounded, document-authored references without accepting paths from the browser."""

import hashlib
import os
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit

from markdown_it import MarkdownIt
from mdit_py_plugins.footnote import footnote_plugin
from pydantic import JsonValue

from app.contracts.conversation import ConversationFailure
from app.contracts.files import MAX_FILE_BYTES, FileFailure
from app.worker.agents.base import LocalFile
from app.worker.agents.history_file import MAX_LOCAL_FILES, open_history_file
from app.worker.state.database import FileLinks


class _References(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.paths: dict[str, None] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in ("a", "img"):
            self.add(dict(attrs).get("href" if tag == "a" else "src"))

    def add(self, value: str | None) -> None:
        if len(self.paths) >= MAX_LOCAL_FILES or not value or len(value) > 1024:
            return
        try:
            url = urlsplit(value)
            path = unquote(url.path, errors="strict")
            if (not url.scheme and not url.netloc and path and not path.startswith("/")
                    and "\\" not in path and not any(ord(c) < 32 for c in path)):
                self.paths[path] = None
        except ValueError:
            pass


def markdown_files(source: dict[str, JsonValue], content: bytes, backend: str,
                   files: FileLinks) -> dict[str, str]:
    try:
        document = LocalFile.model_validate(source).path
        root = files.root.resolve()
        relative = document.relative_to(root / "workspaces")
        # workspaces/<owner>/<repository>/<workspace id>/...
        if len(relative.parts) < 4 or document.suffix.lower() not in (".md", ".markdown"):
            return {}
        workspace = root.joinpath("workspaces", *relative.parts[:3])
        refs = _References()
        md = MarkdownIt("commonmark").use(footnote_plugin).enable("table")
        for block in md.parse(content.decode()):
            for token in block.children or [block]:
                if token.type in ("html_inline", "html_block"):
                    refs.feed(token.content)
                elif token.type in ("link_open", "image"):
                    refs.add(str(token.attrGet("href" if token.type == "link_open" else "src") or ""))
    except (ValueError, RecursionError, AssertionError):
        # The HTML parser can reject malformed markup in an otherwise readable file.
        return {}

    links = {}
    for path in refs.paths:
        target = Path(os.path.normpath(document.parent / path))
        if not target.is_relative_to(workspace) or target == workspace:
            continue
        if any(part.startswith(".") for part in target.relative_to(workspace).parts):
            continue
        try:
            # Check every component without following symlinks and pin the opened inode.
            with open_history_file(root, target) as stream:
                stat = os.fstat(stream.fileno())
                if stat.st_size > MAX_FILE_BYTES or stat.st_nlink != 1:
                    continue
                identity = LocalFile(path=target, device=stat.st_dev, inode=stat.st_ino)
            links[hashlib.sha256(path.encode()).hexdigest()] = files.register(
                backend, identity.model_dump(mode="json"))
        except (OSError, ConversationFailure, FileFailure):
            continue
    return links
