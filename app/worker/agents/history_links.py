"""Register actual Markdown destinations in an outbound copy, never in native history."""

import asyncio
import mimetypes
import re
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Literal
from urllib.parse import quote, unquote, urlsplit

from markdown_it import MarkdownIt
from markdown_it.rules_block import StateBlock, reference
from markdown_it.rules_core import StateCore
from markdown_it.rules_inline import StateInline, image, link
from markdown_it.rules_inline.text import text as inline_text
from mdit_py_plugins.footnote import footnote_plugin
from pydantic_core import to_json

from app.contracts.conversation import HistoryItem, HistoryPage
from app.contracts.files import FileFailure
from app.worker.agents.amp import AmpAttachment
from app.worker.agents.history_file import MAX_LOCAL_FILES, LocalFileItem
from app.worker.state.history import Attachment
from app.worker.transfer import InlineMedia
from app.worker.workspace.prompts import revision_markdown_parts

MAX_LINKED_PAGE_BYTES = 256 * 1024
_LOCAL_REF = re.compile(r"attachment:[0-9]+")


def _local_path(destination: str) -> Path | None:
    if len(destination) > 1024:
        return None
    try:
        url = urlsplit(destination)
        if url.scheme not in ("", "file") or url.netloc.lower() not in ("", "localhost"):
            return None
        if (not url.scheme and url.netloc) or url.query:
            return None
        path = unquote(url.path, errors="strict")
        if not path or any(ord(char) < 32 for char in path):
            return None
        local = Path(path)
        if not url.scheme or local.is_absolute():
            return local
    except ValueError:
        pass
    return None


@dataclass(frozen=True)
class _Destination:
    source: Path | AmpAttachment | InlineMedia
    kind: Literal["markdown", "bare", "media"] = "markdown"


_BARE_START = re.compile(r"(?<!\S)(?:\./|/(?!/))")
_BARE_PATH = re.compile(r"""(?:\./|/(?!/))[^\s<>\[\]()`"'\\，。；]+(?=\s|$)""")


def _destinations(text: str, *, bare: bool = False) -> dict[tuple[int, int], _Destination]:
    """Use CommonMark rules to collect source spans, including used reference definitions.

    markdown-it strips list/quote prefixes from inline tokens. Map those unchanged
    content lines back to source, and retain CRLF offsets, rather than reserializing
    Markdown (which would change labels, titles, whitespace and code).
    """
    md = MarkdownIt("commonmark", {"store_labels": True, "inline_definitions": True})
    md.use(footnote_plugin, inline=False, move_to_end=False)
    validate = md.validateLink
    md.validateLink = lambda url: validate(url) or (  # type: ignore[method-assign]
        url.lower().startswith("file:") and _local_path(url) is not None
    )
    spans: dict[tuple[int, int], _Destination] = {}
    definitions: dict[str, tuple[int, int, Path | AmpAttachment]] = {}
    used: set[str] = set()
    inline_source = ""
    inline_positions: list[int] = []

    def record(
        source: str, start: int, end: int, positions: list[int],
    ) -> tuple[int, int, Path | AmpAttachment] | None:
        result = md.helpers.parseLinkDestination(source, start, end)
        if not result.ok:
            return None
        path: Path | AmpAttachment | None = _local_path(result.str)
        if path is None:
            try:
                path = AmpAttachment(url=result.str)
            except ValueError:
                return None
        angled = source[start] == "<"
        return positions[start + angled], positions[result.pos - 1 - angled] + 1, path

    def definition(state: StateBlock, start: int, end: int, silent: bool) -> bool:
        accepted = reference(state, start, end, silent)
        if not accepted or silent:
            return accepted
        token = state.tokens[-1]
        label = token.meta["id"]
        if label in definitions:
            return True
        positions = [
            index for line in range(start, state.line)
            for index in range(state.bMarks[line] + state.tShift[line], state.eMarks[line] + 1)
            if index < len(state.src)
        ]
        source = "".join(state.src[index] for index in positions)
        pos = len(token.meta["label"]) + 3  # [label]:
        while pos < len(source) and source[pos] in " \t\n":
            pos += 1
        destination = record(source, pos, len(source), positions)
        # Only the first definition of a reference is effective, even if it is external.
        if destination and state.env["references"][label]["map"] == token.map:
            definitions[label] = destination
        return True

    def destination(state: StateInline, silent: bool) -> bool:
        start = state.pos
        is_image = state.src.startswith("![", start)
        if not is_image and state.src[start] != "[":
            return False
        label_end = md.helpers.parseLinkLabel(state, start + is_image, not is_image)
        first_token = len(state.tokens)
        accepted = (image if is_image else link)(state, silent)
        # Image alt text has its own inline source; it is not a clickable destination.
        if not accepted or silent or state.src is not inline_source:
            return accepted
        token = state.tokens[first_token]
        if label := token.meta.get("label"):
            used.add(label)
        elif label_end >= 0 and state.src[label_end + 1:label_end + 2] == "(":
            pos = label_end + 2
            while pos < state.pos and state.src[pos] in " \t\n":
                pos += 1
            found = record(state.src, pos, state.pos, inline_positions)
            if found:
                spans[found[:2]] = _Destination(found[2])
        return True

    def inlines(state: StateCore) -> None:
        nonlocal inline_source, inline_positions
        # CommonMark counts only LF as a line break, unlike str.splitlines().
        lines = state.src.split("\n")
        offsets = [0]
        for line in lines:
            offsets.append(offsets[-1] + len(line) + 1)
        footnote = False
        footnote_ranges: list[tuple[int, int]] = []
        for token in state.tokens:
            if token.type == "footnote_reference_open":
                footnote = True
                assert token.map is not None
                footnote_ranges.append((offsets[token.map[0]], offsets[token.map[1]]))
            elif token.type == "footnote_reference_close":
                footnote = False
            elif token.type == "inline" and token.map and not footnote:
                inline_source = token.content
                inline_positions = []
                content_lines = token.content.split("\n")
                for index, line in enumerate(content_lines):
                    number = token.map[0] + index
                    column = lines[number].find(line)
                    if column < 0:
                        break  # Unmappable tab-expanded indentation: leave this token unchanged.
                    offset = offsets[number] + column
                    inline_positions.extend(range(offset, offset + len(line)))
                    if index + 1 < len(content_lines):
                        inline_positions.append(offsets[number] + len(lines[number]))
                if len(inline_positions) != len(token.content):
                    continue
                token.children = []
                state.md.inline.parse(token.content, state.md, state.env, token.children)
        for label in used:
            if ((found := definitions.get(label))
                    and not any(start <= found[0] < end for start, end in footnote_ranges)):
                spans[found[:2]] = _Destination(found[2])

    def plain(state: StateInline, silent: bool) -> bool:
        start = state.pos
        accepted = inline_text(state, silent)
        if accepted and not silent and not state.linkLevel and state.src is inline_source:
            # Check the entire token even when the Markdown tokenizer splits it at punctuation.
            for prefix in _BARE_START.finditer(state.src, start, state.pos):
                match = _BARE_PATH.match(state.src, prefix.start())
                if not match or match.end() > state.posMax:
                    continue
                name = match.group()
                if len(name) > 1024 or name.endswith((".", ",", ";", ":")) or not name.isprintable():
                    continue
                span = inline_positions[match.start()], inline_positions[match.end() - 1] + 1
                spans[span] = _Destination(Path(name), "bare")
        return accepted

    if bare:
        md.inline.ruler.at("text", plain)
    md.block.ruler.at("reference", definition)
    md.inline.ruler.at("link", destination)
    md.inline.ruler.at("image", destination)
    md.core.ruler.at("inline", inlines)
    md.parse(text)
    # The parser normalizes CRLF/CR before running rules. Convert only the collected
    # offsets back; all bytes outside a destination remain exactly as authored.
    raw_positions = []
    index = 0
    while index < len(text):
        raw_positions.append(index)
        index += 2 if text[index:index + 2] == "\r\n" else 1
    return {(raw_positions[start], raw_positions[end - 1] + 1): path
            for (start, end), path in sorted(spans.items())}


async def link_history(
    page: HistoryPage, register: Callable[[Path | str, str], Awaitable[str]], *,
    backend: str, deadline: float,
) -> HistoryPage:
    """Render a console page under the shared request budget, retaining native cursor semantics."""
    async def publish(path: Path | str | InlineMedia, owner: str) -> str:
        if isinstance(path, InlineMedia):
            raise FileFailure("file_unreadable")
        return await register(path, owner)

    linked, _ = await _render(page, publish, backend=backend, deadline=deadline, persist=False)
    return linked


async def link_record(
    session_id: str, item: HistoryItem, register: Callable[[Path | str | InlineMedia, str], Awaitable[str]],
    *, deadline: float,
) -> tuple[HistoryItem, list[Attachment]]:
    """Render one Codex record with its own attachment budget. Return applied links in source order."""
    page = HistoryPage(session_id=session_id, items=[item])
    linked, references = await _render(page, register, backend="codex",
                                       deadline=deadline, persist=True)
    return linked.items[0], references


async def _resolve[T](
    sources: Iterable[T], register: Callable[[T], Awaitable[str]], deadline: float,
) -> dict[T, str]:
    """Share the concurrency limit and preserve successes when an optional file is unavailable."""
    resolved: dict[T, str] = {}
    slots = asyncio.Semaphore(4)

    async def one(source: T) -> None:
        async with slots:
            try:
                resolved[source] = await register(source)
            except FileFailure:
                pass

    try:
        async with asyncio.timeout_at(deadline):
            async with asyncio.TaskGroup() as group:
                for source in sources:
                    group.create_task(one(source))
    except TimeoutError:
        pass
    return resolved


async def _render(
    page: HistoryPage, register: Callable[[Path | str | InlineMedia, str], Awaitable[str]], *,
    backend: str, deadline: float, persist: bool,
) -> tuple[HistoryPage, list[Attachment]]:
    applied: list[str] = []
    attachments: dict[str, Attachment] = {}
    # Amp's page contains shared cache objects, and its cursor hashes their native text.
    page = page.model_copy(deep=True)
    destinations: list[dict[tuple[int, int], _Destination]] = []
    for item in page.items:
        text = item.content.text
        if item.kind == "message" and item.role == "user":
            destinations.append({(positions[start], positions[end - 1] + 1): path
                                 for part, positions in revision_markdown_parts(text)
                                 for (start, end), path in _destinations(part).items()})
        else:
            destinations.append(_destinations(text, bare=persist) if item.kind == "message" and item.role == "assistant" else {})
        if isinstance(item, LocalFileItem):
            destinations[-1].update({span: _Destination(path, "media") for span, path in item.file_spans.items()
                                     if text[slice(*span)] in ("[image]", "[audio]")})
    paths = dict.fromkeys(dest.source for spans in destinations for dest in spans.values())
    # Relative candidates must not exhaust the existing budget for explicit files.
    selected = sorted(paths, key=lambda path: isinstance(path, Path) and not path.is_absolute())[:MAX_LOCAL_FILES]

    async def register_one(path: Path | AmpAttachment | InlineMedia) -> str:
        if isinstance(path, AmpAttachment):
            value = await register(path.url, "amp")
        else:
            value = await register(path, backend)
        return value if persist else f"{value}#name={quote(path.name, safe='')}"

    links = await _resolve(selected, register_one, deadline)
    if persist:
        # Aliases share a download handle but keep their own name and MIME type.
        markers: dict[tuple[str, str], str] = {}
        # Allocate in source order, independently of I/O completion and untrusted text.
        reserved = set(_LOCAL_REF.findall(page.items[0].content.text))
        index = 0
        for path in paths:
            if path in links:
                handle = links[path]
                key = (handle, path.name)
                if key not in markers:
                    while f"attachment:{index}" in reserved:
                        index += 1
                    marker = f"attachment:{index}"
                    markers[key] = marker
                    media_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
                    attachments[marker] = Attachment(handle, path.name, media_type, marker)
                    index += 1
                links[path] = markers[key]

    # Each edit changes only one JSON string. Track its encoded delta and build the text once.
    remaining = MAX_LINKED_PAGE_BYTES - sum(len(item.model_dump_json().encode()) for item in page.items)
    if not persist:
        remaining = min(remaining, 512 * 1024 - len(page.model_dump_json().encode()))
    for item, spans in zip(page.items, destinations, strict=True):
        text = item.content.text
        cursor = len(text)
        parts: list[str] = []
        for (start, end), dest in sorted(spans.items(), reverse=True):
            path = dest.source
            if path not in links or end > cursor:
                continue
            link = links[path]
            if dest.kind == "media" and item.kind == "message":
                link = f"[音频]({link})" if text[start:end] == "[audio]" else f"![输入图片]({link})"
            elif dest.kind == "bare":
                link = f"[{path.name}]({link})"
            delta = len(to_json(link)) - len(to_json(text[start:end]))
            if delta > remaining:
                continue
            remaining -= delta
            parts.extend((text[end:cursor], link))
            cursor = start
            if persist:
                applied.append(links[path])
        if parts:
            parts.append(text[:cursor])
            item.content.text = "".join(reversed(parts))
    return HistoryPage.model_validate(page.model_dump()), [attachments[key] for key in dict.fromkeys(reversed(applied))]


async def publish_recorded_page(
    page: HistoryPage, associations: list[list[Attachment]], publish: Callable[[str], Awaitable[str]], *, deadline: float,
) -> HistoryPage:
    """Resolve only stored, item-scoped references. Never interpret a message as a file handle."""
    refs = []
    for item, attachments in zip(page.items, associations, strict=True):
        markers = set(_LOCAL_REF.findall(item.content.text))
        refs.append({ref.link: ref for ref in attachments if ref.link in markers})
    handles = dict.fromkeys(ref.handle for row in refs for ref in row.values())
    links = await _resolve(handles, publish, deadline)
    remaining = MAX_LINKED_PAGE_BYTES - sum(len(item.model_dump_json().encode()) for item in page.items)
    for item, row in zip(page.items, refs, strict=True):
        if not row:
            continue

        replacements = {}
        for marker, ref in row.items():
            link = links.get(ref.handle)
            # Message destinations already have a label. Standalone tool output needs a name.
            fallback = "#" if item.kind == "message" else ref.name
            value = f"{link}#name={quote(ref.name, safe='')}" if link else fallback
            replacements[marker] = (value, len(to_json(value)) - len(to_json(marker)))

        def replace(match: re.Match[str], values: dict[str, tuple[str, int]] = replacements) -> str:
            nonlocal remaining
            marker = match[0]
            if marker not in values:
                return marker
            value, delta = values[marker]
            if delta > remaining:
                return "#"
            remaining -= delta
            return value

        item.content.text = _LOCAL_REF.sub(replace, item.content.text)
    return page
