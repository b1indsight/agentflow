"""Visible projections of GitHub prose and code. Never use projections for authorization."""

import re
from typing import Annotated, Literal
from unicodedata import category

from markdown_it import MarkdownIt
from markdown_it.rules_inline import StateInline, backtick
from pydantic import AfterValidator

# Non-C default ignorables plus the visually blank Braille pattern.
_IGNORABLE = re.compile("[\u034f\u115f\u1160\u17b4\u17b5\u180b-\u180f\u2800\u3164\ufe00-\ufe0f\uffa0"
                        "\U000e0100-\U000e01ef]")
_BLOCKS = MarkdownIt("commonmark").disable("inline")


def _characters(value: str, *, code: bool = False) -> str:
    result = []
    base = False
    for char in value:
        group = category(char)[0]
        if char in " \n":
            result.append(char)
        elif group in "LNPS" and not _IGNORABLE.match(char):
            result.append(char)
            base = True
            continue
        elif group == "M" and base and not _IGNORABLE.match(char):
            result.append(char)
            continue
        elif code:
            point = ord(char)
            result.append(r"\t" if char == "\t" else f"\\u{point:04x}" if point <= 65535 else f"\\U{point:08x}")
        elif char == "\t":
            result.append("    ")
        elif group == "Z":
            result.append(" ")
        base = False
    return "".join(result)


def _inline(value: str) -> str:
    """Keep source offsets and literal Markdown syntax, including escaped backticks."""
    state = StateInline(value, _BLOCKS, {}, [])
    parts: list[str] = []
    start = 0
    while state.pos < len(value):
        pos = state.pos
        if value.startswith("<!--", pos):
            end = value.find("-->", pos + 4)
            if end < 0:
                break
            parts.extend((_characters(value[start:pos]), " "))
            start = state.pos = end + 3
        elif value[pos] == "`":
            count = len(state.tokens)
            backtick(state, False)
            if len(state.tokens) > count:
                parts.extend((_characters(value[start:pos]), _characters(value[pos:state.pos], code=True)))
                start = state.pos
        elif value[pos] == "\\" and pos + 1 < len(value) and value[pos + 1] in "\\`<":
            state.pos += 2
        else:
            state.pos += 1
    return "".join(parts) + _characters(value[start:])


def _markdown(value: str) -> str:
    if "<!--" not in value and value.isascii() and value.isprintable():
        return value
    lines = value.split("\n")
    parts: list[str] = []
    start = 0
    for token in _BLOCKS.parse(value):
        if not token.map or token.type not in {"fence", "code_block", "html_block", "inline"}:
            continue
        first, end = token.map
        if first < start:
            continue
        if first > start:
            parts.append(_inline("\n".join(lines[start:first])))
        block = "\n".join(lines[first:end])
        if token.type in {"fence", "code_block"}:
            parts.append(_characters(block, code=True))
        elif token.type == "html_block" and token.content.lstrip().startswith("<!--") and "-->" not in block:
            parts.append(" ")
        else:
            parts.append(_inline(block))
        start = end
    if start < len(lines):
        parts.append(_inline("\n".join(lines[start:])))
    return "\n".join(parts)


def visible_text(value: str, *, kind: Literal["plain", "markdown", "code"]) -> str:
    """Project GitHub text for display or task input before clipping or comparing it."""
    value = value.replace("\r\n", "\n").replace("\r", "\n")
    if kind != "markdown":
        return _characters(value, code=kind == "code")
    # Removing controls can reveal new Markdown delimiters. Bound reparsing of hostile input.
    for _ in range(4):
        cleaned = _markdown(value)
        if cleaned == value:
            return cleaned
        value = cleaned
    return ""


PlainText = Annotated[str, AfterValidator(lambda value: visible_text(value, kind="plain"))]
MarkdownText = Annotated[str, AfterValidator(lambda value: visible_text(value, kind="markdown"))]
CodeText = Annotated[str, AfterValidator(lambda value: visible_text(value, kind="code"))]
