"""Read session history, filter read-only views and publish record-bound attachments."""

import asyncio
import mimetypes
import os
import re
from bisect import bisect_right
from collections.abc import Awaitable, Callable, Iterable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from itertools import accumulate
from pathlib import Path
from typing import Literal
from urllib.parse import quote, unquote, urlsplit

from markdown_it import MarkdownIt
from markdown_it.rules_block import StateBlock, reference
from markdown_it.rules_core import StateCore
from markdown_it.rules_inline import StateInline, image, link
from markdown_it.rules_inline.text import text as inline_text
from mdit_py_plugins.footnote import footnote_plugin
from pydantic import SecretStr, ValidationError
from pydantic_core import to_json

from app.contracts.conversation import (
    MAX_HISTORY_CONTENT,
    Attachment,
    ConversationContent,
    ConversationFailure,
    HistoryItem,
)
from app.contracts.files import FileFailure
from app.contracts.turn_content import revision_markdown_parts
from app.domain.models import CodingOutput
from app.worker.agents.base import CodingAgent
from app.worker.agents.history_file import (
    MAX_LOCAL_FILES,
    AmpAttachmentURL,
    LocalFileItem,
    read_only_item,
)
from app.worker.history_redaction import (
    FILE_URL,
    PUBLIC_PATH,
    local_attachment,
)
from app.worker.native_history import HistoryPage, HistoryQuery
from app.worker.transfer import InlineMedia
from app.worker.workspace.credentials import credential_values, push_redactions, redact_agent_text

MAX_LINKED_PAGE_BYTES = 256 * 1024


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


type _TextSource = Path | AmpAttachmentURL
type _Source = _TextSource | InlineMedia


@dataclass(frozen=True)
class _Destination[S: _Source]:
    source: S | str  # A plain HTTP(S) URL needs no file registration.
    kind: Literal["markdown", "bare", "media"] = "markdown"
    sensitive: bool = False


# Codex registers at record time. Native backends register on the returned page.
type _Mode = Literal["record", "codex", "amp", "agy"]
type _Register = Callable[[Path | str, str, bool], Awaitable[str]]

# A parenthesis can open a prose link, but not inside a URL or after an escaped label.
_BARE_START = re.compile(r"""(?<!\S\()(?<![^\s(（“‘"'，。；：、])[\w./]""")
_BARE_TOKEN = re.compile(
    r"""(?:https?://|file://|\./|/(?!/)|[\w.-]+/)[^\s<>\[\]`"'\\，。；：、！？（）“”‘’]+""", re.IGNORECASE,
)
_LABEL_MARKUP = re.compile(r"([\\\[\]`*~<>|]|(?<!\w)_|&(?=#?\w+;))")


def _bare_target(value: str, mode: _Mode) -> _TextSource | str | None:
    """Register files only at their source. Web links are formatted on page copies."""
    if not value.isprintable() or PUBLIC_PATH.match(value):
        return None
    lower = value.lower()
    if lower.startswith(("http://", "https://")):
        if value.startswith("https://ampcode.com/user-content/"):
            with suppress(ValueError):
                attachment = AmpAttachmentURL(url=value)
                return None if mode == "codex" else attachment
        if mode != "record":
            with suppress(ValueError):
                url = urlsplit(value)
                if url.hostname and (url.port is None or url.port > 0):
                    return value
        return None
    if mode not in ("record", "agy") or len(value) > 1024:
        return None
    if lower.startswith("file://"):
        return _local_path(value)
    path = Path(value)
    if not value.startswith(("/", "./")) and not path.suffix:
        return None
    return path if path.name and ".." not in path.parts else None


def _prose_token(source: str, start: int) -> str:
    """Leave sentence punctuation and enclosing parentheses outside the link."""
    match = _BARE_TOKEN.match(source, start)
    if not match or source.startswith(("[", "]", "\\", "`"), match.end()):
        return ""
    value = match.group().rstrip(".,;:!?")
    depth = 0
    for index, char in enumerate(value):
        if char == "(":
            depth += 1
        elif char == ")":
            if not depth:
                return value[:index].rstrip(".,;:!?")
            depth -= 1
    return "" if depth else value


class _Positions:
    """Translate Markdown offsets using contiguous source runs, even for multi-MiB lines."""

    def __init__(self) -> None:
        self.ends: list[int] = []
        self.shifts: list[int] = []

    def append(self, start: int, length: int) -> None:
        offset = self.ends[-1] if self.ends else 0
        self.shifts.append(start - offset)
        self.ends.append(offset + length)

    def __getitem__(self, index: int) -> int:
        return index + self.shifts[bisect_right(self.ends, index)]


def _destinations(text: str, mode: _Mode) -> dict[tuple[int, int], _Destination[_TextSource]]:
    """Keep original offsets for inline links and used references, even inside lists and quotes."""
    # Plain long messages have neither Markdown destinations nor bare file paths.
    if mode == "codex" and "://" not in text:
        return {}
    if "[" not in text and "/" not in text:
        return {}
    md = MarkdownIt("commonmark", {"store_labels": True, "inline_definitions": True})
    md.use(footnote_plugin, inline=False, move_to_end=False)
    validate = md.validateLink
    md.validateLink = lambda url: validate(url) or (  # type: ignore[method-assign]
        url.lower().startswith("file:") and _local_path(url) is not None
    )
    spans: dict[tuple[int, int], _Destination[_TextSource]] = {}
    definitions: dict[str, tuple[int, int, Path | AmpAttachmentURL]] = {}
    used: set[str] = set()
    inline_source = ""
    inline_positions = _Positions()

    def record(
        source: str, start: int, end: int, positions: _Positions,
    ) -> tuple[int, int, Path | AmpAttachmentURL] | None:
        while start < end and source[start] in " \t\n":
            start += 1
        result = md.helpers.parseLinkDestination(source, start, end)
        if not result.ok:
            return None
        if PUBLIC_PATH.match(result.str):
            return None
        path: Path | AmpAttachmentURL | None = _local_path(result.str)
        if path is None:
            try:
                path = AmpAttachmentURL(url=result.str)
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
        positions = _Positions()
        chunks = []
        for line in range(start, state.line):
            begin = state.bMarks[line] + state.tShift[line]
            chunk = state.src[begin:state.eMarks[line] + 1]
            chunks.append(chunk)
            positions.append(begin, len(chunk))
        source = "".join(chunks)
        pos = len(token.meta["label"]) + 3  # [label]:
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
            found = record(state.src, label_end + 2, state.pos, inline_positions)
            if found:
                spans[found[:2]] = _Destination(found[2])
        return True

    def inlines(state: StateCore) -> None:
        nonlocal inline_source, inline_positions
        # CommonMark counts only LF as a line break, unlike str.splitlines().
        lines = state.src.split("\n")
        offsets = list(accumulate((len(line) + 1 for line in lines), initial=0))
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
                inline_positions = _Positions()
                content_lines = token.content.split("\n")
                for index, line in enumerate(content_lines):
                    number = token.map[0] + index
                    column = lines[number].find(line)
                    if column < 0:
                        break  # Unmappable tab-expanded indentation: leave this token unchanged.
                    offset = offsets[number] + column
                    inline_positions.append(offset, len(line))
                    if index + 1 < len(content_lines):
                        inline_positions.append(offsets[number] + len(lines[number]), 1)
                else:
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
                value = _prose_token(state.src, prefix.start())
                end = prefix.start() + len(value)
                if not value or end > state.posMax:
                    continue
                target = _bare_target(value, mode)
                if target is not None:
                    span = inline_positions[prefix.start()], inline_positions[end - 1] + 1
                    spans[span] = _Destination(target, "bare")
        return accepted

    md.inline.ruler.at("text", plain)
    # Stored Codex rows already carry their authorized file references.
    if mode != "codex":
        md.block.ruler.at("reference", definition)
        md.inline.ruler.at("link", destination)
        md.inline.ruler.at("image", destination)
    md.core.ruler.at("inline", inlines)
    md.parse(text)
    if "\r\n" not in text:
        return dict(sorted(spans.items()))
    # Each CRLF occupies one position in MarkdownIt's normalized source.
    raw_positions = _Positions()
    previous = 0
    for newline in re.finditer(r"\r\n", text):
        raw_positions.append(previous, newline.start() + 1 - previous)
        previous = newline.end()
    raw_positions.append(previous, len(text) - previous)
    return {(raw_positions[start], raw_positions[end - 1] + 1): path
            for (start, end), path in sorted(spans.items())}


async def _resolve[T](
    sources: Iterable[T], register: Callable[[T], Awaitable[str]], deadline: float,
) -> dict[T, str]:
    """Share the concurrency limit and preserve successes when an optional file is unavailable."""
    resolved: dict[T, str] = {}
    slots = asyncio.Semaphore(4)

    async def one(source: T) -> None:
        async with slots:
            with suppress(FileFailure):
                resolved[source] = await register(source)

    # Prefer explicit files to relative candidates, preserving order within each group.
    unique = dict.fromkeys(sources)
    ordered = sorted(unique, key=lambda path: isinstance(path, Path) and not path.is_absolute())
    with suppress(TimeoutError):
        async with asyncio.timeout_at(deadline), asyncio.TaskGroup() as group:
            for source in ordered[:MAX_LOCAL_FILES]:
                group.create_task(one(source))
    return resolved


type _TextSpans = dict[tuple[int, int], _Destination[_TextSource]]
type _Spans = dict[tuple[int, int], _Destination[_Source]]


def _spans(item: HistoryItem, mode: _Mode) -> _TextSpans:
    text = item.content.text
    if item.kind == "message" and item.role == "user":
        return {(positions[start], positions[end - 1] + 1): path
                for part, positions in revision_markdown_parts(text)
                for (start, end), path in _destinations(part, mode).items()}
    if item.kind == "message" and item.role == "assistant":
        return _destinations(text, mode)
    return {}


def _replace[S: _Source](
    text: str, spans: Mapping[tuple[int, int], _Destination[S]], links: Mapping[S, str], remaining: int,
    *, size: Callable[[str], int] = lambda value: len(to_json(value)), message: bool = True,
) -> tuple[str, int, list[str]]:
    """Apply non-overlapping edits within the size budget and return links in source order."""
    cursor = len(text)
    parts: list[str] = []
    applied = []
    for (start, end), dest in sorted(spans.items(), reverse=True):
        path = dest.source
        if end > cursor:
            continue
        target = path if isinstance(path, str) else links.get(path)
        if target is None and not dest.sensitive:
            continue
        link = target or ""
        if dest.kind == "media" and message:
            link = f"[音频]({link})" if text[start:end] == "[audio]" else f"![输入图片]({link})"
        elif dest.kind == "bare":
            # Use the finalized display name for the generated label as well.
            name = path if isinstance(path, str) else unquote(link.partition("#name=")[2])
            label = _LABEL_MARKUP.sub(r"\\\1", name)
            # Markdown decodes character references in both the label and destination.
            link = re.sub(r"&(?=#?\w+;)", r"\\&", link)
            link = f"[{label}]({link})"
        delta = size(link) - size(text[start:end])
        if target is None or delta > remaining:
            if not dest.sensitive:
                continue
            # A failed registration or oversized edit must not restore an encoded credential.
            link = "*" * len(text[start:end].encode())
            delta = 0
        elif not isinstance(path, str):
            applied.append(target)
        remaining -= delta
        parts.extend((text[end:cursor], link))
        cursor = start
    if parts:
        parts.append(text[:cursor])
        text = "".join(reversed(parts))
    return text, remaining, list(dict.fromkeys(reversed(applied)))


async def link_result(
    output: CodingOutput, register: Callable[[_TextSource], Awaitable[str]],
) -> str | None:
    """Render a final message for the console without changing the structured business result."""
    def collect() -> tuple[_TextSpans, _TextSpans]:
        return (_destinations(output.finish.message, "record") if output.finish else {},
                _destinations(output.summary, "record"))

    message, summary = await asyncio.to_thread(collect)
    if not message and not summary:
        return None
    secrets = credential_values(os.environ)

    async def publish(source: _TextSource) -> str:
        if redact_agent_text(str(source), secrets) != str(source):
            raise FileFailure("file_not_found")
        link = await register(source)
        return f"{link}#name={quote(source.name, safe='')}"

    sources = (dest.source for spans in (message, summary) for dest in spans.values()
               if not isinstance(dest.source, str))
    links = await _resolve(sources, publish, asyncio.get_running_loop().time() + 5)
    if not links:
        return None

    display = output.model_copy(deep=True)
    if display.finish:
        text = display.finish.message
        display.finish.message, _, _ = _replace(text, message, links, 4000 - len(text), size=len)
    display.summary, _, _ = _replace(output.summary, summary, links, 64 * 1024)
    return display.model_dump_json() if display != output else None


async def publish_attachments(
    page: HistoryPage, publish: Callable[[str], Awaitable[str]], deadline: float,
) -> HistoryPage:
    """Only exchange fixed-width IDs of links registered for this row."""
    handles = (ref.handle for item in page.items for ref in item._attachments
               if FILE_URL.fullmatch(ref.link) and ref.link in item.content.text)
    links = await _resolve(handles, publish, deadline)
    for item in page.items:
        refs = {ref.link: ref.handle for ref in item._attachments}

        def replace(match: re.Match[str], refs: dict[str, str] = refs) -> str:
            local = match.group()
            handle = refs.get(local)
            public = links.get(handle) if handle else None
            if not public or not PUBLIC_PATH.fullmatch(public):
                return "*" * len(local)
            return public + local[len(public):]

        item.content.text = FILE_URL.sub(replace, item.content.text)
    return page


async def link_history(
    page: HistoryPage, register: _Register, *,
    backend: _Mode, deadline: float,
) -> HistoryPage:
    """Publish native history without changing the cached items used by native cursors."""
    async def publish(path: _TextSource) -> str:
        if isinstance(path, AmpAttachmentURL):
            value = await register(path.url, "amp", False)
        else:
            value = await register(path, backend, session_bound[path])
        return f"{value}#name={quote(path.name, safe='')}"

    destinations = await asyncio.to_thread(lambda: [_spans(item, backend) for item in page.items])
    if not any(destinations):
        return page
    page = page.model_copy(deep=True)
    # A repeated target requires the original directory if any mention was inferred.
    session_bound: dict[_TextSource, bool] = {}
    for spans in destinations:
        for dest in spans.values():
            if not isinstance(dest.source, str):
                session_bound[dest.source] = dest.kind == "bare" or session_bound.get(dest.source, False)
    links = await _resolve(session_bound, publish, deadline)
    remaining = min(MAX_LINKED_PAGE_BYTES - sum(len(item.model_dump_json().encode()) for item in page.items),
                    512 * 1024 - len(page.model_dump_json().encode()))
    for item, spans in zip(page.items, destinations, strict=True):
        item.content.text, remaining, _ = _replace(item.content.text, spans, links, remaining)
    return page


def _prepare(item: HistoryItem, live: bool) -> tuple[HistoryItem, _Spans, int]:
    """Compute the record budget after redaction and before optional file edits."""
    row = HistoryItem.model_validate(item.model_dump())
    remaining = MAX_HISTORY_CONTENT - row.content.byte_size()
    if remaining < 0:
        if not live:
            raise ConversationFailure("history_limit")
        row.content = ConversationContent(text="[history_limit]")
        row.truncated = True
        return row, {}, 0
    spans: _Spans = dict(_spans(item, "record"))
    if isinstance(item, LocalFileItem):
        text = item.content.text
        spans.update({
            span: _Destination(path, "media")
            for span, path in item.file_spans.items()
            if text[slice(*span)] in ("[image]", "[audio]")
        })
    if spans:
        secrets = credential_values(os.environ)
        if isinstance(item, LocalFileItem):
            secrets += tuple(v.get_secret_value() for v in item.file_secrets)
        for span, dest in spans.items():
            if isinstance(dest.source, Path):
                path = str(dest.source)
                if redact_agent_text(path, secrets) != path:
                    spans[span] = _Destination(dest.source, dest.kind, sensitive=True)
    # Equal-width masking preserves all parsed spans, including inline media.
    row.content.text = FILE_URL.sub(lambda m: "*" * len(m.group()), row.content.text)
    return row, spans, remaining


def _finalize(row: HistoryItem, spans: _Spans, remaining: int, handles: dict[_Source, str],
              secrets: tuple[str, ...]) -> HistoryItem:
    """Charge the entire encoded filename and Markdown wrapper before accepting an edit."""
    attachments: dict[tuple[str, str], Attachment] = {}
    links: dict[_Source, str] = {}
    for path, handle in handles.items():
        key = handle, path.name
        if key not in attachments:
            media = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
            attachments[key] = local_attachment(handle, path.name, media, row.content.text, secrets)
        links[path] = attachments[key].link
    by_link = {ref.link: ref for ref in attachments.values()}
    row.content.text, _, applied = _replace(
        row.content.text, spans, links, remaining, size=lambda value: len(value.encode()), message=row.kind == "message",
    )
    row._attachments = [by_link[key] for key in applied]
    return row


async def link_record(
    item: HistoryItem, register: Callable[[_Source], Awaitable[str]], *, deadline: float, live: bool,
) -> HistoryItem:
    """Resolve attachments on a copy before the store encodes the item."""
    row, spans, remaining = await asyncio.to_thread(_prepare, item, live)
    if not spans:
        return row
    paths = (dest.source for dest in spans.values() if not isinstance(dest.source, str))
    handles = await _resolve(paths, register, deadline)
    secrets = tuple(v.get_secret_value() for v in item.file_secrets) if isinstance(item, LocalFileItem) else ()
    return await asyncio.to_thread(_finalize, row, spans, remaining, handles, secrets)


async def read_history(
    query: HistoryQuery, agents: Mapping[str, CodingAgent], *,
    push_tokens: set[SecretStr], deadline: float,
    register: _Register, publish: Callable[[str], Awaitable[str]],
) -> HistoryPage:
    """Apply the session's output policy even when a custom reader supplies the page."""
    sid = query.session_id or ""
    backend: _Mode = "amp" if sid.startswith("T-") else "codex"
    if sid.startswith("agy-"):
        backend = "agy"
    source = agents[backend]
    # Mask tokens still held by running executions, including rotated credentials.
    scope = push_redactions.set(push_tokens) if backend == "codex" else None
    try:
        async with asyncio.timeout_at(deadline):
            page = await asyncio.to_thread(source.read_history, query)
    except TimeoutError:
        raise ConversationFailure("query_timeout") from None
    finally:
        if scope is not None:
            push_redactions.reset(scope)
    if query.read_only:
        # A backend name never guarantees that an injected reader filtered its response.
        page.items = [read_only_item(item, codex=backend == "codex") for item in page.items]
    else:
        if backend == "codex":
            page = await publish_attachments(page, publish, deadline)
        page = await link_history(page, register, backend=backend, deadline=deadline)
    # Revalidate mutable projections after publication and strip all worker-only metadata.
    try:
        result = HistoryPage.model_validate(page.model_dump())
    except ValidationError as error:
        raise ConversationFailure("history_unreadable") from error
    if sum(len(item.model_dump_json().encode()) for item in result.items) > MAX_LINKED_PAGE_BYTES:
        raise ConversationFailure("history_unreadable")
    return result
