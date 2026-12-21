"""Identity references identify recipients without granting access."""

from typing import Annotated

from pydantic import AfterValidator, Field


def _identity(value: str) -> str:
    kind, _, key = value.partition(":")
    if kind == "user" and key and key.isprintable() and not any(c.isspace() for c in key):
        return value
    if (kind == "flow" and len(key) <= 19 and key.isascii() and key.isdecimal()
            and key[0] != "0" and int(key) < 2**63):
        return value
    raise ValueError("expected user:<subject> or flow:<positive ID>")


IdentityRef = Annotated[
    str,
    Field(strict=True, description="user:<Access subject> or flow:<positive ID>. A reference grants no permissions."),
    AfterValidator(_identity),
]
