"""Trace identity shared by the ledger, wire protocol and sanitized logs."""

import re
from secrets import token_hex
from typing import Annotated

from pydantic import AfterValidator, StrictStr


def valid_trace_id(value: object) -> bool:
    """Accept only the nonzero, lowercase hexadecimal representation of an OTel TraceId."""
    return isinstance(value, str) and value != "0" * 32 and re.fullmatch(r"[0-9a-f]{32}", value) is not None


def _validate(value: str) -> str:
    if not valid_trace_id(value):
        raise ValueError("invalid trace ID")
    return value


TraceId = Annotated[StrictStr, AfterValidator(_validate)]


def new_trace_id() -> TraceId:
    """Create an independent trace for a new Flow or a Job without an owning Flow."""
    while (value := token_hex(16)) == "0" * 32:
        continue
    return value
