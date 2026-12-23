"""Reclaim recognized generated files and homogeneous output directories."""

import os
import stat
import time
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path

from loguru import logger

from app.domain.models import WorkspaceBinding
from app.worker.state.database import KeyValue, transaction

_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_PROTECTED = {".git", ".jj", "received", ".venv", "node_modules", "fixtures", "snapshots"}
_OUTPUTS = {"__pycache__", "test-results", "build", "dist", "target"}


def _priority(path: Path) -> int | None:
    if _PROTECTED.intersection(path.parts):
        return None
    if path.parent.name == "__pycache__" and path.suffix == ".pyc":
        return 0
    if {"build", "target", "dist"}.intersection(path.parts) and path.suffix in {".o", ".obj", ".class"}:
        return 0
    if path.name == ".coverage" or ("test-results" in path.parts and path.suffix == ".tmp"):
        return 1
    if path.parts[-4:-1] == (".pytest_cache", "v", "cache") and path.name in {"lastfailed", "nodeids", "stepwise"}:
        return 1
    return None


def _access_key(binding: WorkspaceBinding, path: Path, device: int, inode: int) -> str:
    return f"access/{binding.workspace}/{binding.generation}/{device}/{inode}/{path}"


def record_access(root: Path, binding: WorkspaceBinding, path: Path, device: int, inode: int) -> None:
    """Remember successful reads even on volumes that suppress atime updates."""
    if _priority(path) is not None:
        KeyValue(root, _access_key(binding, path, device, inode)).set(str(time.time_ns()))


@dataclass(frozen=True)
class Artifact:
    binding: WorkspaceBinding
    directory: Path
    files: dict[str, os.stat_result]
    priority: int
    used: int
    whole: bool = False

    @property
    def target(self) -> Path:
        """Revalidate only the candidate, never its mixed parent directory."""
        return self.directory if self.whole else self.directory / next(iter(self.files))

    def order(self) -> tuple[int, int, str, Path]:
        return self.priority, self.used, self.binding.workspace, self.target


def scan(root: Path, directory: Path, binding: WorkspaceBinding | None,
         ignored: set[Path]) -> tuple[int, list[Artifact]]:
    """Group leaf outputs only if every entry is eligible at the same priority."""
    accesses = {}
    if binding and ignored:
        with transaction(root) as db:
            accesses = dict(db.execute("SELECT key,value FROM kv WHERE key GLOB ?",
                                       (f"access/{binding.workspace}/{binding.generation}/*",)))
    size = 0
    candidates: list[Artifact] = []
    device = directory.stat().st_dev
    for base, folders, files, fd in os.fwalk(directory):
        leaf = not folders
        folders[:] = [name for name in folders
                      if os.stat(name, dir_fd=fd, follow_symlinks=False).st_dev == device]
        relative = Path(base).relative_to(directory)
        group = []
        for name in sorted(files):
            info = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode):
                continue
            size += info.st_size
            path = relative / name
            if not binding or path not in ignored or info.st_dev != device or info.st_nlink != 1:
                continue
            priority = _priority(path)
            if priority is not None:
                last = int(accesses.get(_access_key(binding, path, info.st_dev, info.st_ino), 0))
                used = max(last, info.st_atime_ns, info.st_mtime_ns)
                group.append(Artifact(binding, relative, {name: info}, priority, used))
        if (binding and leaf and relative.name in _OUTPUTS and len(group) == len(files)
                and len({entry.priority for entry in group}) == 1):
            members = {name: info for entry in group for name, info in entry.files.items()}
            candidates.append(Artifact(binding, relative, members, group[0].priority,
                                       max(entry.used for entry in group), whole=True))
        else:
            candidates.extend(group)
    return size, candidates


def remove(directory: Path, identity: tuple[int, int], item: Artifact) -> int:
    """Unlink only inspected inodes, never recursively remove a directory."""
    freed = 0
    try:
        with ExitStack() as stack:
            fd = os.open(directory, _DIRECTORY)
            stack.callback(os.close, fd)
            current = os.fstat(fd)
            if (current.st_dev, current.st_ino) != identity:
                return 0
            parent = fd
            for part in item.directory.parts:
                parent = fd
                fd = os.open(part, _DIRECTORY, dir_fd=fd)
                stack.callback(os.close, fd)
                if os.fstat(fd).st_dev != current.st_dev:
                    return 0
            if item.whole and set(os.listdir(fd)) != item.files.keys():
                return 0
            for name, expected in item.files.items():
                info = os.stat(name, dir_fd=fd, follow_symlinks=False)
                if (info != expected or info.st_ctime_ns != expected.st_ctime_ns
                        or info.st_atime_ns != expected.st_atime_ns or info.st_nlink != 1):
                    return 0
            for name, info in item.files.items():
                os.unlink(name, dir_fd=fd)
                freed += info.st_size
            if item.whole:
                os.rmdir(item.directory.name, dir_fd=parent)
    except OSError:
        if not freed:
            raise
        # Completed unlinks still count toward the budget even if directory removal fails.
        logger.warning("Partial cleanup in workspace {} freed {} bytes", item.binding.workspace, freed)
    return freed
