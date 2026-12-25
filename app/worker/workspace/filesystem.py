"""Anchored directory traversal and cancellation-safe filesystem operations."""

import asyncio
import os
from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from functools import partial
from pathlib import Path


async def filesystem_operation[**P, T](
    function: Callable[P, T], *args: P.args, **kwargs: P.kwargs,
) -> T:
    """Hold the worker root lock until a filesystem thread stops, even on cancellation."""
    operation = asyncio.get_running_loop().run_in_executor(None, partial(function, *args, **kwargs))
    try:
        return await asyncio.shield(operation)
    except asyncio.CancelledError:
        while not operation.done():
            try:
                await asyncio.shield(operation)
            except asyncio.CancelledError:
                continue
        operation.result()
        raise


_DIRECTORY = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY


class DirectoryChanged(OSError):
    """The opened directory no longer matches the inspected tree."""


@contextmanager
def open_directory(root: Path | int, path: Path, *, create: bool = False,
                   identity: tuple[int, int] | None = None, same_device: bool = False) -> Iterator[int]:
    """Walk from a pinned root without following links.

    A descriptor root is borrowed and takes a relative path. A path root takes
    a path beneath it. Identity pins the root, and same_device fences each hop.
    """
    with ExitStack() as stack:
        if isinstance(root, int):
            fd = root
            relative = path
        else:
            fd = os.open(root, _DIRECTORY)
            stack.callback(os.close, fd)
            relative = path.relative_to(root)
        if relative.is_absolute():
            raise ValueError("invalid directory")
        current = os.fstat(fd)
        if identity is not None and (current.st_dev, current.st_ino) != identity:
            raise DirectoryChanged("directory identity changed")
        for name in relative.parts:
            if name == "..":
                raise ValueError("invalid directory")
            if create:
                try:
                    os.mkdir(name, 0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            fd = os.open(name, _DIRECTORY, dir_fd=fd)
            stack.callback(os.close, fd)
            if same_device and os.fstat(fd).st_dev != current.st_dev:
                raise DirectoryChanged("directory device changed")
        yield fd
