"""Worker-owned skill snapshots and the links installed for one Flow."""

from __future__ import annotations

import asyncio
import re
import shutil
import tempfile
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from contextlib import asynccontextmanager
from functools import cache
from pathlib import Path
from typing import TYPE_CHECKING, Annotated
from xml.sax.saxutils import escape

import yaml
from loguru import logger
from pydantic import AliasChoices, AliasPath, BaseModel, Field, TypeAdapter

from app.contracts.protocol.workspace import SkillRepositorySource
from app.domain.vcs import is_commit_sha
from app.worker.errors import VcsVerificationError
from app.worker.state.database import KeyValue, transaction, write_private_record
from app.worker.workspace import vcs_cmd
from app.worker.workspace.credentials import repository_credential_environment
from app.worker.workspace.filesystem import filesystem_operation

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


def _validate_sha(sha: str | None, message: str) -> str | None:
    if sha is not None and not is_commit_sha(sha):
        raise VcsVerificationError("bootstrap", message)
    return sha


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
            rows = db.execute("SELECT key,value FROM kv WHERE key>=? AND key<? ORDER BY rowid", self.bounds)
            raw = {key[len(self.prefix):]: value for key, value in rows}
        try:
            return SKILL_LINKS.validate_python(raw)
        except ValueError as error:
            raise VcsVerificationError("bootstrap", "invalid skill link receipt") from error

    def pinned(self) -> str | None:
        return _validate_sha(KeyValue(self.root, self.pin_entry).get(), "invalid skill snapshot pin")

    def directories(self, workspace: Path) -> tuple[Path, ...]:
        """Return verified real target directories for worker-installed skill links."""
        entries = self.entries()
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
            if name not in _builtins() and not skill.always_on and _available(links / name, installed)
        ]

    def link_selected(self, checkout: Path, workspace: Path, selected: list[str]) -> None:
        """Replace optional links while retaining the installed always-on entries."""
        self._replace(workspace, checkout, selected)

    def clear(self, workspace: Path) -> None:
        """Forget this slot and remove only links still owned by the worker."""
        previous = self.entries()
        links = workspace / ".agents/skills"
        if previous and not _unsafe_links(links):
            _unlink_matching_links(links, previous)
            _unlink_generated_ignore(links, previous)
        with transaction(self.root, write=True) as db:
            db.execute("DELETE FROM kv WHERE key>=? AND key<?", self.bounds)
            db.execute("DELETE FROM kv WHERE key=?", (self.pin_entry,))

    def install_always_on(self, workspace: Path, checkout: Path | None) -> list[str]:
        """Built-ins are local to the Worker. Only the shared source gets a snapshot pin."""
        if checkout is None:
            self.clear(workspace)
            return self.ensure_builtins(workspace)
        _validate_sha(checkout.name, "invalid skill snapshot pin")
        return self._replace(workspace, checkout, None)

    def ensure_builtins(self, workspace: Path) -> list[str]:
        """Backfill ready workspaces on upgrade without reselecting shared skills."""
        links = workspace / ".agents/skills"
        if _unsafe_links(links) or any(p.exists() and not p.is_dir() for p in (links.parent, links)):
            return []
        previous = self.entries()
        targets = {
            name: target for name, target in _builtins().items()
            if _available(links / name, previous)
            and (previous.get(name) != target or not _matches(links / name, target))
        }
        if not targets:
            return []
        ignore = links / ".gitignore"
        if (ignore.is_symlink() or ignore.exists()) and not _is_generated_ignore(ignore, previous):
            return []  # Use the packaged skills directly without changing project rules.
        retained = {name: target for name, target in previous.items() if name not in targets}
        return self._publish(links, previous, retained, targets)

    def _replace(self, workspace: Path, checkout: Path, selected: list[str] | None) -> list[str]:
        links = workspace / ".agents/skills"
        if _unsafe_links(links):
            raise VcsVerificationError("bootstrap", "skill destination is a symlink")
        catalog = _catalog(checkout)
        previous = self.entries()
        always = [name for name, (_, skill) in catalog.items() if skill.always_on]
        targets = _builtins().copy()
        if selected is None:
            names = always
            retained: dict[str, str] = {}
        else:
            names = selected
            keep = targets.keys() | set(always)
            retained = {name: target for name, target in previous.items() if name in keep}
        for name in names:
            if name not in catalog:
                raise VcsVerificationError("bootstrap", "invalid skill selection")
            targets.setdefault(name, str(catalog[name][0]))
        return self._publish(links, previous, retained, targets, pin=checkout.name if selected is None else None)

    def _publish(
        self, links: Path, previous: dict[str, str], retained: dict[str, str], targets: dict[str, str],
        *, pin: str | None = None,
    ) -> list[str]:
        stale = {name: target for name, target in previous.items() if name not in retained}
        pending: dict[str, str] = {}
        for name, target in targets.items():
            link = links / name
            if name in retained:
                if retained[name] == target and _matches(link, target):
                    continue
                if link.exists() or link.is_symlink():
                    raise VcsVerificationError("bootstrap", "skill link destination conflict")
            elif (link.exists() or link.is_symlink()) and not (name in stale and _matches(link, stale[name])):
                continue  # A project-owned entry survives removal of the old worker links.
            pending[name] = target

        final = retained | pending
        ignore = links / ".gitignore"
        if final and (ignore.is_symlink() or ignore.exists()) and not _is_generated_ignore(ignore, previous):
            if retained or final.keys() - _builtins().keys():
                raise VcsVerificationError("bootstrap", "project owns the skill ignore file")
            # A configured source can have zero shared skills to install.
            final.clear()
            pending.clear()

        # Keep both sets of names until the old ignore file and links are gone.
        # A name shared by two snapshots can hold only one target. Keep the old
        # target until unlink succeeds, then record its replacement before linking.
        changed = {name: target for name, target in pending.items() if name in stale and stale[name] != target}
        if pending or pin is not None:
            with transaction(self.root, write=True) as db:
                KeyValue.set_many(db, {self.prefix + name: target for name, target in pending.items()
                                       if name not in changed})
                if pin is not None:
                    KeyValue.set_many(db, {self.pin_entry: pin})

        _unlink_matching_links(links, stale)
        if changed:
            with transaction(self.root, write=True) as db:
                KeyValue.set_many(db, {self.prefix + name: target for name, target in changed.items()})
        if final:
            write_private_record(ignore, _ignore_text(list(final)))
        elif previous:
            _unlink_generated_ignore(links, previous)
        for name, target in pending.items():
            (links / name).symlink_to(target, target_is_directory=True)
        obsolete = stale.keys() - final.keys()
        if obsolete:
            with transaction(self.root, write=True) as db:
                db.executemany("DELETE FROM kv WHERE key=?", ((self.prefix + name,) for name in obsolete))
        return list(pending)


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
        await vcs_cmd.vcs_stdout(
            "bootstrap",
            "git",
            "clone",
            "--depth=1",
            "--single-branch",
            "--",
            f"https://github.com/{source.repository}.git",
            str(checkout),
            cwd=Path(temporary),
            environment=vcs_cmd.vcs_environment() | repository_credential_environment(source.repository, source.token),
            allow_credentials=True,
            error_message="skill repository clone failed",
        )
        sha = await vcs_cmd.vcs_stdout(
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
        """Expose packaged skills and verified shared links of the live checkout."""
        receipt = SkillLinks(self.root, workspace.binding.workspace)
        path = workspace.path
        receipt.ensure_builtins(path)
        return tuple(dict.fromkeys((*map(Path, _builtins().values()), *receipt.directories(path))))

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
        return _validate_sha(KeyValue(self.root, key).get(), "invalid skill snapshot record")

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
        slot = self._slot_id(inference)
        latest = latest_key(slot)
        repo_key = version_key(slot, self.repository) if self.repository is not None else None
        with transaction(self.root) as db:
            keys = (latest, repo_key) if repo_key is not None else (latest,)
            placeholders = ",".join("?" for _ in keys)
            versions = dict(db.execute(f"SELECT key,value FROM kv WHERE key IN ({placeholders})", keys))
            pinned_rows = db.execute("SELECT value FROM kv WHERE key GLOB 'skill/pin/*'").fetchall()
        last = root / (_validate_sha(versions.get(latest), "invalid skill snapshot record") or "")
        # On upgrade with no publication record, keep one even if all links are gone.
        keep = set(self._pins) | {last if last in snapshots else min(snapshots)}
        if repo_key is not None and (sha := _validate_sha(versions.get(repo_key), "invalid skill snapshot record")):
            keep.add(root / sha)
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


@cache
def _builtins() -> dict[str, str]:
    """Packaged skill names take precedence over matching shared repository names."""
    root = Path(__file__).resolve().with_name("builtin_skills")
    return {name: str(folder) for name, (folder, _) in _catalog(root).items()}


def unlinked_builtins(workspace: Path) -> list[Path]:
    """Allow workspace-scanning backends to find skills even at project-owned destinations."""
    links = workspace / ".agents/skills"
    return [
        Path(target) / "SKILL.md" for name, target in _builtins().items()
        if _unsafe_links(links) or not _matches(links / name, target)
    ]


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


def _is_generated_ignore(ignore: Path, allowed: Mapping[str, str]) -> bool:
    if not allowed or ignore.is_symlink() or not ignore.is_file():
        return False
    text = ignore.read_text()
    names = [line.removeprefix("/") for line in text.splitlines()[2:]]
    return set(names) <= set(allowed) and text == _ignore_text(names)


def _available(path: Path, installed: Mapping[str, str]) -> bool:
    return path.name in installed or (not path.is_symlink() and not path.exists())


def _matches(path: Path, target: str) -> bool:
    return path.is_symlink() and str(path.readlink()) == target


def _unsafe_links(links: Path) -> bool:
    return links.parent.is_symlink() or links.is_symlink()


def _unlink_matching_links(links: Path, entries: Mapping[str, str]) -> None:
    for name, target in entries.items():
        path = links / name
        if _matches(path, target):
            path.unlink()


def _unlink_generated_ignore(links: Path, allowed: Mapping[str, str]) -> None:
    ignore = links / ".gitignore"
    if _is_generated_ignore(ignore, allowed):
        # A crash may have recorded the optional choices before replacing the old ignore file.
        ignore.unlink()
