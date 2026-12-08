"""Worker-owned skill snapshots and the links installed for one Flow."""

import asyncio
import re
import shutil
import tempfile
from collections import Counter
from collections.abc import AsyncIterator, Callable, Iterable
from contextlib import asynccontextmanager
from pathlib import Path

import yaml
from loguru import logger
from pydantic import AliasChoices, AliasPath, BaseModel, Field, TypeAdapter

from app.contracts.protocol import (
    SkillCandidate,
    SkillRepositorySource,
    SkillSelection,
    WorkspaceSkillCatalog,
)
from app.domain.inference_models import SkillName
from app.domain.models import VcsKind
from app.worker.execution.credentials import repository_credential_environment
from app.worker.execution.vcs import (
    VcsVerificationError,
    _required_stdout,
    _run,
    _vcs_environment,
    filesystem_operation,
)
from app.worker.state.database import KeyValue, transaction
from app.worker.state.files import write_private_record

SKILL_LINKS = TypeAdapter(dict[SkillName, str])
SKILL_COMMIT = re.compile(r"[0-9a-f]{40}(?:[0-9a-f]{24})?")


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
            rows = db.execute("SELECT key,value FROM kv WHERE key>=? AND key<? ORDER BY rowid",
                              self.bounds)
            return SKILL_LINKS.validate_python({key[len(self.prefix):]: value for key, value in rows})

    def update(self, entries: dict[str, str]) -> None:
        with transaction(self.root, write=True) as db:
            KeyValue.set_many(db, {self.prefix + name: target for name, target in entries.items()})

    def delete(self) -> None:
        with transaction(self.root, write=True) as db:
            db.execute("DELETE FROM kv WHERE key>=? AND key<?", self.bounds)

    def pinned(self) -> str | None:
        sha = KeyValue(self.root, self.pin_entry).get()
        if sha is not None and not SKILL_COMMIT.fullmatch(sha):
            raise VcsVerificationError("bootstrap", "invalid skill snapshot pin")
        return sha

    def pin(self, sha: str) -> None:
        if not SKILL_COMMIT.fullmatch(sha):
            raise VcsVerificationError("bootstrap", "invalid skill snapshot pin")
        KeyValue(self.root, self.pin_entry).set(sha)

    def unpin(self) -> None:
        with transaction(self.root, write=True) as db:
            db.execute("DELETE FROM kv WHERE key=?", (self.pin_entry,))


class _Skill(BaseModel):
    name: SkillName
    description: str = Field(min_length=1, max_length=1024)
    allowed_tools: str = Field(default="", alias="allowed-tools", max_length=512)
    always_on: bool = Field(default=False, validation_alias=AliasChoices(
        AliasPath("metadata", "always_on"), "always_on",
    ))

    def candidate(self) -> SkillCandidate:
        """Render only discovery metadata; tool declarations do not grant permissions."""
        return SkillCandidate(
            name=self.name,
            description=" ".join(self.description.split()),
            allowed_tools=" ".join(self.allowed_tools.split()),
        )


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
            "git",
            "-c",
            "core.hooksPath=/dev/null",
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
    if not SKILL_COMMIT.fullmatch(path.name):
        return False
    shallow = path / ".git/shallow"
    if any(p.is_symlink() for p in (path.parent, path, shallow.parent, shallow)) or not shallow.is_file():
        return False
    with shallow.open("rb") as handle:
        return handle.read(66) == path.name.encode() + b"\n"


class SkillSnapshots:
    """Publish local versions and pin one for each installation on the worker's event loop."""

    def __init__(self, root: Path, inference: Callable[[], Path], workspaces: Callable[[], Iterable[Path]]):
        self.root = root
        self._inference = inference
        self._workspaces = workspaces
        self._pins: Counter[Path] = Counter()
        self.repository: str | None = None
        self.pending: asyncio.Task[None] | None = None

    async def prepare_workspace(self, workspace: Path, receipt: SkillLinks) -> WorkspaceSkillCatalog | None:
        """Pin the current snapshot, eagerly link always-on skills, and report optional candidates."""
        clear_skill_links(workspace, receipt)
        receipt.unpin()
        async with self.acquire() as checkout:
            if checkout is None:
                return None
            discovered = discover_workspace_skills(checkout, workspace, receipt)
            # Persist the slot pin before releasing the in-memory pin so pruning across RPCs keeps it.
            receipt.pin(checkout.name)
            return discovered

    async def install_selected(self, workspace: Path, selection: SkillSelection, receipt: SkillLinks) -> None:
        """Link controller-selected optional skills from the pinned snapshot without model calls."""
        if not selection.skills:
            return
        candidate = self._inference() / "skill-repositories" / selection.snapshot_sha
        if not _published_snapshot(candidate):
            raise VcsVerificationError("bootstrap", "pinned skill snapshot unavailable")
        self._pins[candidate] += 1
        try:
            link_selected_skills(candidate, workspace, selection.skills, receipt)
        finally:
            self._pins[candidate] -= 1
            if not self._pins[candidate]:
                del self._pins[candidate]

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
        if sha is not None and not SKILL_COMMIT.fullmatch(sha):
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
            if isinstance(sha, str) and SKILL_COMMIT.fullmatch(sha):
                keep.add(root / sha)
        for workspace in self._workspaces():
            links = workspace / ".agents/skills"
            if links.is_symlink() or links.parent.is_symlink():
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


def _catalog(checkout: Path) -> dict[str, tuple[Path, _Skill]]:
    nested = checkout / ".agents/skills"
    root = nested if nested.is_dir() else checkout
    if checkout.is_symlink() or (checkout / ".agents").is_symlink() or nested.is_symlink():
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
            skill = _Skill.model_validate(yaml.safe_load(header[1]))
            if skill.name != folder.name:
                raise ValueError
        except (ValueError, yaml.YAMLError) as exc:
            raise VcsVerificationError("bootstrap", "invalid skill frontmatter") from exc
        catalog[skill.name] = folder, skill
    return catalog


def _ignore_text(names: list[str]) -> str:
    return "# FlowTool workspace links\n/.gitignore\n" + "".join(f"/{name}\n" for name in names)


def clear_skill_links(workspace: Path, receipt: SkillLinks) -> None:
    """Before slot reuse, remove only entries still matching the worker's installation."""
    entries = receipt.entries()
    if not entries:
        return
    links = workspace / ".agents/skills"
    if not (workspace / ".agents").is_symlink() and not links.is_symlink():
        for name, target in entries.items():
            path = links / name
            if path.is_symlink() and str(path.readlink()) == target:
                path.unlink()
        ignore = links / ".gitignore"
        if not ignore.is_symlink() and ignore.is_file():
            # A crash may have recorded the optional choices before replacing the old ignore file.
            text = ignore.read_text()
            names = [line.removeprefix("/") for line in text.splitlines()[2:]]
            if set(names) <= entries.keys() and text == _ignore_text(names):
                ignore.unlink()
    receipt.delete()


def skill_link_dirs(workspace: Path, receipt: SkillLinks) -> tuple[Path, ...]:
    """Return verified real target directories for worker-installed skill links."""
    try:
        entries = receipt.entries()
    except ValueError as error:
        raise VcsVerificationError("bootstrap", "invalid skill link receipt") from error
    links = workspace / ".agents/skills"
    if (workspace / ".agents").is_symlink() or links.is_symlink():
        return ()
    directories: list[Path] = []
    for name, target in entries.items():
        path = links / name
        if path.is_symlink() and str(path.readlink()) == target:
            destination = Path(target)
            if destination.is_absolute() and not destination.is_symlink() and destination.is_dir():
                directories.append(destination.resolve())
    return tuple(dict.fromkeys(directories))


def _detect_vcs(workspace: Path) -> VcsKind:
    return VcsKind.JJ if (workspace / ".jj").exists() else VcsKind.GIT


def _project_skill_names(workspace: Path) -> list[str]:
    links = workspace / ".agents/skills"
    if (workspace / ".agents").is_symlink() or links.is_symlink():
        raise VcsVerificationError("bootstrap", "skill destination is a symlink")
    if not links.is_dir():
        return []
    names: list[str] = []
    for entry in sorted(links.iterdir()):
        if entry.name.startswith(".") or len(entry.name) > 64:
            continue
        try:
            has_skill = (entry / "SKILL.md").is_file()
        except OSError:
            continue
        if has_skill:
            names.append(entry.name)
    return names[:128]


def _install_links(
    workspace: Path,
    catalog: dict[str, tuple[Path, _Skill]],
    names: list[str],
    receipt: SkillLinks,
) -> None:
    links = workspace / ".agents/skills"
    if (workspace / ".agents").is_symlink() or links.is_symlink():
        raise VcsVerificationError("bootstrap", "skill destination is a symlink")
    installed = receipt.entries()
    to_install: dict[str, str] = {}
    for name in dict.fromkeys(names):
        entry = catalog.get(name)
        if entry is None:
            raise VcsVerificationError("bootstrap", "invalid skill selection")
        target = str(entry[0])
        link = links / name
        if name in installed:
            if installed[name] == target and link.is_symlink() and str(link.readlink()) == target:
                continue
            if link.exists() or link.is_symlink():
                raise VcsVerificationError("bootstrap", "skill link destination conflict")
            to_install[name] = target
            continue
        if link.exists() or link.is_symlink():
            continue  # Preserve project-owned entries instead of overwriting them.
        to_install[name] = target
    if not to_install:
        return
    links.mkdir(parents=True, exist_ok=True)
    ignore = links / ".gitignore"
    if ignore.is_symlink():
        raise VcsVerificationError("bootstrap", "project owns the skill ignore file")
    if ignore.exists():
        text = ignore.read_text()
        existing_ignored = [line.removeprefix("/") for line in text.splitlines()[2:]]
        if not installed or not (set(existing_ignored) <= installed.keys()) or text != _ignore_text(existing_ignored):
            raise VcsVerificationError("bootstrap", "project owns the skill ignore file")
    updated = {**installed, **to_install}
    receipt.update(to_install)
    write_private_record(ignore, _ignore_text(list(updated)))
    for name, target in to_install.items():
        (links / name).symlink_to(target, target_is_directory=True)


def discover_workspace_skills(
    checkout: Path, workspace: Path, receipt: SkillLinks,
) -> WorkspaceSkillCatalog:
    """Validate snapshot skills, eagerly link always-on entries, and return optional candidates."""
    catalog = _catalog(checkout)
    links = workspace / ".agents/skills"
    project_skills = _project_skill_names(workspace)
    available = {
        name: skill
        for name, (_, skill) in catalog.items()
        if not (links / name).exists() and not (links / name).is_symlink()
    }
    always_on = [name for name, skill in available.items() if skill.always_on]
    _install_links(workspace, catalog, always_on, receipt)
    candidates = [skill.candidate() for skill in available.values() if not skill.always_on]
    installed = list(dict.fromkeys([*project_skills, *always_on]))[:128]
    return WorkspaceSkillCatalog(
        snapshot_sha=checkout.name,
        candidates=candidates[:128],
        installed_skills=installed,
        vcs=_detect_vcs(workspace),
    )


def link_selected_skills(
    checkout: Path, workspace: Path, selected: list[str], receipt: SkillLinks,
) -> None:
    """Link validated optional skills alongside any always-on entries installed during INITIAL."""
    catalog = _catalog(checkout)
    _install_links(workspace, catalog, selected, receipt)
