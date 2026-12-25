"""Read native coding-agent model metadata without opening a coding session."""

import asyncio
import json
from collections.abc import Callable

from app.contracts.catalog import CatalogModel
from app.worker.agents.cli_process import run_cli_process

_TIMEOUT = 15
_MAX_BYTES = 4 * 1024 * 1024  # Codex includes long instructions for each model.


class CatalogUnavailable(Exception):
    """The CLI did not return a complete, readable catalog within worker limits."""


async def read_catalog_output(command: list[str], env: dict[str, str]) -> bytes:
    async with asyncio.timeout(_TIMEOUT):
        result = await run_cli_process(
            command, cwd=None, env=env, max_stdout=_MAX_BYTES, discard_stderr=True, grace=0,
        )
    if result.overflow:
        raise CatalogUnavailable("catalog output exceeded byte limit")
    if result.exit_code:
        raise CatalogUnavailable("catalog command failed")
    return result.stdout


async def read_model_catalog(command: list[str], env: dict[str, str],
                             parse: Callable[[dict], CatalogModel | None]) -> list[CatalogModel]:
    """Read a bounded models array; the backend selects and decodes its own rows."""
    try:
        rows = json.loads(await read_catalog_output(command, env))["models"]
        if not isinstance(rows, list):
            raise TypeError
        return [model for row in rows if (model := parse(row)) is not None]
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        # Native diagnostics and validation inputs can contain configuration or credentials.
        raise CatalogUnavailable("model catalog unavailable") from None
