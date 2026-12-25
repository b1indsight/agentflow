"""Worker-owned skill snapshots and the links installed for one Flow."""

from __future__ import annotations

import asyncio
import re
import shutil
import sqlite3
import tempfile
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from pathlib import Path
from typing import TYPE_CHECKING, Annotated
from xml.sax.saxutils import escape

import yaml
from loguru import logger
from pydantic import AliasChoices, AliasPath, BaseModel, Field, TypeAdapter

from app.contracts.protocol.workspace import SkillRepositorySource
from app.domain.vcs import is_commit_sha
from app.worker.state.database import KeyValue, transaction, write_private_record
from app.worker.workspace.credentials import repository_credential_environment
from app.worker.workspace.filesystem import filesystem_operation
from app.worker.workspace.vcs import (
    VcsVerificationError,
    _required_stdout,
    _run,
    _vcs_environment,
    git_args,
)

if TYPE_CHECKING:
    from app.worker.workspace.workspaces import RepositoryWorkspaces, WorkspaceCheckout

SkillName = Annotated[str, Field(pattern=r"^[a-z0-9]+(-[a-z0-9]+)*$", max_length=64)]
SKILL_LINKS = TypeAdapter(dict[SkillName, str])


def version_key(slot: str, repository: str) -> str:
    return f"skill/version/{slot}/{repository}"


def latest_key(slot: str) -> str:
    return f"skill/latest/{slot}"


def link_prefix(slot: str) -> str:
    return f"skill/link/{slot}/"


def pin_key(slot: str) -> str:
    return f"skill/pin/{slot}"


class SkillLinks:
    """Installed link targets and pinned snapshot for one workspace slot."""

    def __init__(self, root: Path, slot: str) -> None:
        self.root = root
        self.prefix = link_prefix(slot)
        self.pin_entry = pin_key(slot)
        # Bound the indexed prefix literally, even for names containing SQL wildcards.
        self.bounds = (self.prefix, self.prefix[:-1] + "0")

    def entries(self) -> dict[str, str]:
        with transaction(self.root) as db:
            return self._entries(db)

    def _entries(self, db: sqlite3.Connection) -> dict[str, str]:
        rows = db.execute("SELECT key,value FROM kv WHERE key>=? AND key<? ORDER BY rowid", self.bounds)
        return SKILL_LINKS.validate_python({key[len(self.prefix):]: value for key, value in rows})

    def _update(self, db: sqlite3.Connection, entries: dict[str, str]) -> None:
        KeyValue.set_many(db, {self.prefix + name: target for name, target in entries.items()})

    def pinned(self) -> str | None:
        sha = KeyValue(self.root, self.pin_entry).get()
        if sha is not None and not is_commit_sha(sha):
            raise VcsVerificationError("bootstrap", "invalid skill snapshot pin")
        return sha

    def directories(self, workspace: Path) -> tuple[Path, ...]:
        """Return verified real target directories for worker-installed skill links."""
        try:
            entries = self.entries()
        except ValueError as error:
            raise VcsVerificationError("bootstrap", "invalid skill link receipt") from error
        links = workspace / ".agents/skills"
        if _unsafe_links(links):
            return ()
        directories: list[Path] = []
        for name, target in entries.items():
            path = links / name
            if _matches(path, target):
                destination = Path(target)
                if destination.is_absolute() and not destination.is_symlink() and destination.is_dir():
                    directories.append(destination.resolve())
        return tuple(dict.fromkeys(directories))

    def optional_candidates(self, checkout: Path, workspace: Path) -> list[SkillMetadata]:
        """Return optional skills eligible for Ask selection (excluding always-on and project-owned entries)."""
        catalog = _catalog(checkout)
        links = workspace / ".agents/skills"
        if _unsafe_links(links):
            raise VcsVerificationError("bootstrap", "skill destination is a symlink")
        installed = self.entries()
        return [
            skill for name, (_, skill) in catalog.items()
            if not skill.always_on and (
                name in installed or (not (links / name).exists() and not (links / name).is_symlink())
            )
        ]

    def link_selected(self, checkout: Path, workspace: Path, selected: list[str]) -> None:
        """Link validated optional skills alongside always-on entries installed during INITIAL."""
        catalog = _catalog(checkout)
        with transaction(self.root, write=True) as db:
            installed = self._entries(db)
            links = workspace / ".agents/skills"
            if _unsafe_links(links):
                raise VcsVerificationError("bootstrap", "skill destination is a symlink")
            # On an Ask retry, keep always-on links and clear only prior optional worker links.
            stale = {
                name: target for name, target in installed.items()
                if (entry := catalog.get(name)) is None or not entry[1].always_on
            }
            if stale:
                _unlink_matching_links(links, stale)
                remaining = {name: target for name, target in installed.items() if name not in stale}
                db.execute("DELETE FROM kv WHERE key>=? AND key<?", self.bounds)
                if remaining:
                    self._update(db, remaining)
                    ignore = links / ".gitignore"
                    if not ignore.is_symlink() and ignore.is_file():
                        write_private_record(ignore, _ignore_text(list(remaining)))
                else:
                    _unlink_generated_ignore(links, installed)
                installed = remaining
            pending = self._record(db, links, installed, catalog, selected)
        _publish(links, installed, pending)

    def clear(self, workspace: Path) -> None:
        self.install_always_on(workspace, None)

    def install_always_on(self, workspace: Path, checkout: Path | None) -> list[str]:
        """Commit targets and pin before publication so interrupted links can be repaired."""
        catalog = _catalog(checkout) if checkout is not None else {}
        links = workspace / ".agents/skills"
        with transaction(self.root, write=True) as db:
            entries = self._entries(db)
            if entries and not _unsafe_links(links):
                _unlink_matching_links(links, entries)
                _unlink_generated_ignore(links, entries)
            db.execute("DELETE FROM kv WHERE key>=? AND key<?", self.bounds)
            if checkout is None:
                db.execute("DELETE FROM kv WHERE key=?", (self.pin_entry,))
                return []
            if _unsafe_links(links):
                raise VcsVerificationError("bootstrap", "skill destination is a symlink")
            if not is_commit_sha(checkout.name):
                raise VcsVerificationError("bootstrap", "invalid skill snapshot pin")
            names = [name for name, (_, skill) in catalog.items() if skill.always_on]
            pending = self._record(db, links, {}, catalog, names)
            KeyValue.set_many(db, {self.pin_entry: checkout.name})
        _publish(links, {}, pending)
        return list(pending)

    def _record(self, db: sqlite3.Connection, links: Path, installed: dict[str, str],
                catalog: dict[str, tuple[Path, SkillMetadata]], names: list[str]) -> dict[str, str]:
        to_install: dict[str, str] = {}
        for name in dict.fromkeys(names):
            entry = catalog.get(name)
            if entry is None:
                raise VcsVerificationError("bootstrap", "invalid skill selection")
            target = str(entry[0])
            link = links / name
            if name in installed:
                if installed[name] == target and _matches(link, target):
                    continue
                if link.exists() or link.is_symlink():
                    raise VcsVerificationError("bootstrap", "skill link destination conflict")
                to_install[name] = target
                continue
            if link.exists() or link.is_symlink():
                continue  # Preserve project-owned entries instead of overwriting them.
            to_install[name] = target
        if not to_install:
            return {}
        links.mkdir(parents=True, exist_ok=True)
        ignore = links / ".gitignore"
        if ignore.is_symlink():
            raise VcsVerificationError("bootstrap", "project owns the skill ignore file")
        if ignore.exists() and (not installed or not _is_generated_ignore(ignore.read_text(), installed)):
            raise VcsVerificationError("bootstrap", "project owns the skill ignore file")
        self._update(db, to_install)
        return to_install


class SkillMetadata(BaseModel):
    name: SkillName
    description: str = Field(min_length=1, max_length=1024)
    allowed_tools: str = Field(default="", alias="allowed-tools", max_length=512)
    always_on: bool = Field(default=False, validation_alias=AliasChoices(
        AliasPath("metadata", "always_on"), "always_on",
    ))

    def selection_entry(self) -> str:
        """Render only discovery metadata; tool declarations do not grant permissions."""
        description = escape(" ".join(self.description.split()))
        tools = escape(" ".join(self.allowed_tools.split()))
        policy = f"<allowed-tools>{tools}</allowed-tools>" if tools else ""
        return f"<skill><name>{self.name}</name><description>{description}</description>{policy}</skill>"


async def clone_skills(inference: Path, source: SkillRepositorySource) -> Path:
    """Publish by commit, so changing the configured repository never retargets live links."""
    if source.token is None:
        raise VcsVerificationError("bootstrap", "skill repository read credential unavailable")
    snapshots = inference / "skill-repositories"
    if snapshots.is_symlink():
        raise VcsVerificationError("bootstrap", "skill snapshot directory is a symlink")
    snapshots.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=snapshots) as temporary:
        checkout = Path(temporary) / "checkout"
        code, _, _ = await _run(
            *git_args(allow_credentials=True),
            "clone",
            "--depth=1",
            "--single-branch",
            "--",
            f"https://github.com/{source.repository}.git",
            str(checkout),
            cwd=Path(temporary),
            environment=_vcs_environment() | repository_credential_environment(source.repository, source.token),
            stage="bootstrap",
        )
        if code:
            raise VcsVerificationError("bootstrap", "skill repository clone failed")
        sha = await _required_stdout(
            "bootstrap", "git", "rev-parse", "--verify", "HEAD^{commit}", cwd=checkout
        )
        target = snapshots / sha
        if target.is_symlink():
            raise VcsVerificationError("bootstrap", "skill snapshot is a symlink")
        if not target.exists():
            checkout.rename(target)
        elif not _published_snapshot(target):
            raise VcsVerificationError("bootstrap", "skill snapshot ownership is unclear")
        return target


def _published_snapshot(path: Path) -> bool:
    """Recognize our depth-one clones, including those created before the latest record existed."""
    if not is_commit_sha(path.name):
        return False
    shallow = path / ".git/shallow"
    if any(p.is_symlink() for p in (path.parent, path, shallow.parent, shallow)) or not shallow.is_file():
        return False
    with shallow.open("rb") as handle:
        return handle.read(66) == path.name.encode() + b"\n"


class SkillService:
    """Publish local versions and pin one for each installation on the worker's event loop."""

    def __init__(self, root: Path, inference: Callable[[], Path], workspaces: Callable[[], Iterable[Path]]):
        self.root = root
        self._inference = inference
        self._workspaces = workspaces
        self._pins: Counter[Path] = Counter()
        self.repository: str | None = None
        self.pending: asyncio.Task[None] | None = None

    @classmethod
    def for_pool(cls, pool: RepositoryWorkspaces) -> SkillService:
        return cls(pool.root, lambda: pool.inference_path, pool.registered_paths)

    def for_workspace(self, workspace: WorkspaceCheckout) -> WorkspaceSkills:
        """Keep each ASK selection local even when two calls share a slot."""
        return WorkspaceSkills(self, workspace)

    def directories(self, workspace: WorkspaceCheckout) -> tuple[Path, ...]:
        """Expose only verified links of the live checkout."""
        return SkillLinks(self.root, workspace.binding.workspace).directories(workspace.path)

    def clear(self, slot: str, workspace: Path) -> None:
        SkillLinks(self.root, slot).clear(workspace)

    def install_always_on(self, slot: str, workspace: Path, checkout: Path | None) -> None:
        """Repair interrupted installs under the caller's checkout lock and snapshot pin."""
        SkillLinks(self.root, slot).install_always_on(workspace, checkout)

    def _checkout(self, sha: str) -> Path:
        checkout = self._inference() / "skill-repositories" / sha
        if not _published_snapshot(checkout):
            raise VcsVerificationError("bootstrap", "pinned skill snapshot unavailable")
        return checkout

    def reset(self) -> None:
        """Disable shared skills for new work without discarding local snapshots or live pins."""
        self.repository = None
        self.pending = None

    def sync(self, source: SkillRepositorySource | None) -> asyncio.Task[None]:
        self.repository = source.repository.casefold() if source else None
        self.pending = asyncio.create_task(self._refresh(source))
        return self.pending

    def _slot_id(self, inference: Path) -> str:
        path = inference.resolve()
        path.relative_to(self.root.resolve())
        return path.name

    def _version(self, inference: Path, repository: str | None) -> str | None:
        slot = self._slot_id(inference)
        key = latest_key(slot) if repository is None else version_key(slot, repository)
        sha = KeyValue(self.root, key).get()
        if sha is not None and not is_commit_sha(sha):
            raise VcsVerificationError("bootstrap", "invalid skill snapshot record")
        return sha

    async def _refresh(self, source: SkillRepositorySource | None) -> None:
        inference = self._inference()
        if source is not None:
            path = await clone_skills(inference, source)
            if self.pending is asyncio.current_task():  # Late completions may prune, but never retarget installs.
                slot = self._slot_id(inference)
                with transaction(self.root, write=True) as db:
                    KeyValue.set_many(db, {
                        version_key(slot, source.repository.casefold()): path.name,
                        latest_key(slot): path.name,
                    })
        try:
            await self._prune(inference)
        except (OSError, RuntimeError) as error:
            logger.warning("skipping skill snapshot cleanup: {}", type(error).__name__)

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[Path | None]:
        """Select at installation time; an existing local version never waits for a refresh."""
        path = None
        while self.repository is not None:
            inference = self._inference()
            sha = self._version(inference, self.repository)
            if sha is not None:
                candidate = inference / "skill-repositories" / sha
                if _published_snapshot(candidate):
                    path = candidate
                    self._pins[path] += 1
                    break
            pending = self.pending
            assert pending is not None
            if pending.done():
                pending.result()  # Surface a first-sync failure if there is no local version to use.
                raise VcsVerificationError("bootstrap", "synchronized skill snapshot unavailable")
            try:
                await asyncio.shield(pending)
            except (OSError, VcsVerificationError):
                if self.pending is pending:
                    raise
        try:
            yield path
        finally:
            if path is not None:
                self._pins[path] -= 1
                if not self._pins[path]:
                    del self._pins[path]

    async def _prune(self, inference: Path) -> None:
        root = inference / "skill-repositories"
        if root.is_symlink() or not root.is_dir():
            return
        snapshots = {p for p in root.iterdir() if _published_snapshot(p)}
        if len(snapshots) < 2:
            return
        last = root / (self._version(inference, None) or "")
        # On upgrade with no publication record, keep one even if all links are gone.
        keep = set(self._pins) | {last if last in snapshots else min(snapshots)}
        if self.repository is not None and (sha := self._version(inference, self.repository)):
            keep.add(root / sha)
        with transaction(self.root) as db:
            pinned_rows = db.execute("SELECT value FROM kv WHERE key GLOB 'skill/pin/*'").fetchall()
        for (sha,) in pinned_rows:
            if is_commit_sha(sha):
                keep.add(root / sha)
        for workspace in self._workspaces():
            links = workspace / ".agents/skills"
            if _unsafe_links(links):
                return  # Cannot account for these links without traversing a project symlink.
            if links.is_dir():
                for link in links.iterdir():
                    if link.is_symlink():
                        for target in (link.parent / link.readlink(), link.resolve()):
                            # A restart can reach the same worker root through a different ancestor symlink.
                            for ancestor in (target, *target.parents):
                                snapshot = root / ancestor.name
                                if snapshot in snapshots and snapshot.samefile(ancestor):
                                    keep.add(snapshot)
        obsolete = snapshots - keep
        if obsolete:
            # Detach before yielding: a concurrent sync of the same SHA can safely republish it.
            retired = Path(tempfile.mkdtemp(dir=root, prefix=".retired-"))
            try:
                for path in obsolete:
                    path.rename(retired / path.name)
            finally:
                await filesystem_operation(shutil.rmtree, retired)


class WorkspaceSkills:
    """Use the same pinned snapshot throughout one ASK turn."""

    def __init__(self, snapshots: SkillService, workspace: WorkspaceCheckout) -> None:
        self._snapshots = snapshots
        self._workspace = workspace
        self._receipt = SkillLinks(snapshots.root, workspace.binding.workspace)
        self._selection: Path | None = None

    def optional_candidates(self) -> list[SkillMetadata]:
        workspace = self._workspace.path
        self._selection = None
        sha = self._receipt.pinned()
        if sha is None:
            return []
        checkout = self._snapshots._checkout(sha)
        candidates = self._receipt.optional_candidates(checkout, workspace)
        self._selection = checkout
        return candidates

    def link_selected(self, selected: list[str]) -> None:
        workspace = self._workspace.path
        # The model turn may outlive the pin used when listing candidates.
        if self._selection is None or self._receipt.pinned() != self._selection.name:
            raise VcsVerificationError("bootstrap", "pinned skill snapshot changed")
        checkout = self._snapshots._checkout(self._selection.name)
        self._receipt.link_selected(checkout, workspace, selected)


def _catalog(checkout: Path) -> dict[str, tuple[Path, SkillMetadata]]:
    nested = checkout / ".agents/skills"
    root = nested if nested.is_dir() else checkout
    if checkout.is_symlink() or _unsafe_links(nested):
        raise VcsVerificationError("bootstrap", "skill directory is a symlink")
    catalog = {}
    for folder in sorted(root.iterdir()):
        path = folder / "SKILL.md"
        if folder.is_symlink() or path.is_symlink() or not path.is_file():
            continue
        try:
            header = re.split(r"^---[ \t]*$", path.read_text(), maxsplit=2, flags=re.MULTILINE)
            if len(header) != 3 or header[0]:
                raise ValueError
            skill = SkillMetadata.model_validate(yaml.safe_load(header[1]))
            if skill.name != folder.name:
                raise ValueError
        except (ValueError, yaml.YAMLError) as exc:
            raise VcsVerificationError("bootstrap", "invalid skill frontmatter") from exc
        catalog[skill.name] = folder, skill
    return catalog


def _ignore_text(names: list[str]) -> str:
    return "# FlowTool workspace links\n/.gitignore\n" + "".join(f"/{name}\n" for name in names)


def _is_generated_ignore(text: str, allowed: Iterable[str]) -> bool:
    names = [line.removeprefix("/") for line in text.splitlines()[2:]]
    return set(names) <= set(allowed) and text == _ignore_text(names)


def _matches(path: Path, target: str) -> bool:
    return path.is_symlink() and str(path.readlink()) == target


def _unsafe_links(links: Path) -> bool:
    return links.parent.is_symlink() or links.is_symlink()


def _unlink_matching_links(links: Path, entries: Mapping[str, str]) -> None:
    for name, target in entries.items():
        path = links / name
        if _matches(path, target):
            path.unlink()


def _unlink_generated_ignore(links: Path, allowed: Iterable[str]) -> None:
    ignore = links / ".gitignore"
    if not ignore.is_symlink() and ignore.is_file() and _is_generated_ignore(ignore.read_text(), allowed):
        # A crash may have recorded the optional choices before replacing the old ignore file.
        ignore.unlink()


def _publish(links: Path, installed: dict[str, str], pending: dict[str, str]) -> None:
    if not pending:
        return
    write_private_record(links / ".gitignore", _ignore_text(list(installed | pending)))
    for name, target in pending.items():
        (links / name).symlink_to(target, target_is_directory=True)
