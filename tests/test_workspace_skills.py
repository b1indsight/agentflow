from pathlib import Path
from unittest.mock import Mock

import pytest

from app.worker.errors import VcsVerificationError
from app.worker.state.database import KeyValue
from app.worker.workspace import skill
from app.worker.workspace.skill import (
    SkillLinks,
    SkillService,
    latest_key,
    pin_key,
    version_key,
)
from app.worker.workspace.vcs_cmd import vcs_stdout
from tests.test_vcs import _git_fixture

BUILTIN_ROOT = Path(skill.__file__).resolve().with_name("builtin_skills")
BUILTINS = {name: str(BUILTIN_ROOT / name) for name in ("agentflow-artifact", "agentflow-style-guide")}
BUILTIN_DIRS = tuple(map(Path, BUILTINS.values()))


async def test_builtins_without_shared_source_and_after_upgrade(tmp_path):
    workspace, _ = _git_fixture(tmp_path)
    receipt = SkillLinks(tmp_path, "slot")
    service = SkillService(tmp_path, lambda: tmp_path, lambda: [workspace])
    allocation = Mock(path=workspace)
    allocation.binding.workspace = "slot"
    # A checkout already marked ready by an older Worker has no receipts.
    assert service.directories(allocation) == BUILTIN_DIRS
    assert receipt.entries() == BUILTINS
    assert receipt.pinned() is None
    assert service.for_workspace(allocation).optional_candidates() == []
    assert skill.unlinked_builtins(workspace) == []
    links = workspace / ".agents/skills"
    for name in BUILTINS:
        assert (links / name).is_symlink()
        assert (links / name / "SKILL.md").is_file()
    (links / "agentflow-artifact").unlink()
    assert service.directories(allocation) == BUILTIN_DIRS
    assert not await vcs_stdout("workspace", "git", "status", "--porcelain", cwd=workspace)

    receipt.clear(workspace)
    assert not list(links.iterdir())
    receipt.install_always_on(workspace, None)
    assert receipt.entries() == BUILTINS
    assert receipt.pinned() is None


@pytest.mark.parametrize("obstacle", ["ignore", "symlink", "file"])
def test_project_owned_skill_destination_does_not_block_builtins(tmp_path, obstacle):
    workspace = tmp_path / "project"
    workspace.mkdir()
    links = workspace / ".agents/skills"
    if obstacle == "ignore":
        links.mkdir(parents=True)
        (links / ".gitignore").write_text("project rules")
    elif obstacle == "symlink":
        (workspace / ".agents").symlink_to(tmp_path, target_is_directory=True)
    else:
        (workspace / ".agents").write_text("project file")
    service = SkillService(tmp_path, lambda: tmp_path, lambda: [workspace])
    allocation = Mock(path=workspace)
    allocation.binding.workspace = "slot"
    service.install_always_on("slot", workspace, None)
    assert service.directories(allocation) == BUILTIN_DIRS
    assert skill.unlinked_builtins(workspace) == [folder / "SKILL.md" for folder in BUILTIN_DIRS]
    assert not SkillLinks(tmp_path, "slot").entries()
    if obstacle == "ignore":
        assert (links / ".gitignore").read_text() == "project rules"
        empty = tmp_path / ("a" * 40)
        empty.mkdir()
        service.install_always_on("slot", workspace, empty)
        assert SkillLinks(tmp_path, "slot").pinned() == empty.name
        assert (links / ".gitignore").read_text() == "project rules"
    elif obstacle == "symlink":
        assert not (tmp_path / "skills").exists()
    else:
        assert (workspace / ".agents").read_text() == "project file"


def test_builtins_override_shared_names_and_preserve_project_files(tmp_path):
    workspace = tmp_path / "project"
    checkout = tmp_path / ("a" * 40)
    for name in BUILTINS:
        (checkout / name).mkdir(parents=True)
        (checkout / name / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: Shared\nalways_on: {str(name == 'agentflow-artifact').lower()}\n---\n"
        )
    local = workspace / ".agents/skills/agentflow-style-guide"
    local.mkdir(parents=True)
    (local / "SKILL.md").write_text("project")
    receipt = SkillLinks(tmp_path, "slot")
    receipt.install_always_on(workspace, checkout)
    assert receipt.pinned() == checkout.name
    assert receipt.optional_candidates(checkout, workspace) == []
    receipt.link_selected(checkout, workspace, [])
    assert receipt.directories(workspace) == (BUILTIN_ROOT / "agentflow-artifact",)
    assert skill.unlinked_builtins(workspace) == [BUILTIN_ROOT / "agentflow-style-guide/SKILL.md"]
    receipt.install_always_on(workspace, None)
    assert receipt.pinned() is None
    assert (local / "SKILL.md").read_text() == "project"


async def test_flow_links_only_always_on_and_selected_skills(tmp_path: Path):
    workspace, _ = _git_fixture(tmp_path)
    sha = "a" * 40
    checkout = tmp_path / sha
    for name in ("style", "database", "ui", "local-owned"):
        skill = checkout / name
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: For {name} tasks & reviews\nallowed-tools: Read Grep\n"
            f"metadata:\n  always_on: {str(name == 'style').lower()}\n  author: PRIVATE AUTHOR\n---\nPRIVATE BODY"
        )
    links = workspace / ".agents/skills"
    (links / "local-owned").mkdir(parents=True)
    (links / "local-owned" / "SKILL.md").write_text("---\nname: local-owned\ndescription: Repo skill\n---\n")
    await vcs_stdout("workspace", "git", "add", ".agents/skills/local-owned/SKILL.md", cwd=workspace)
    await vcs_stdout("workspace", "git", "commit", "-m", "track repo skill", cwd=workspace)

    receipt = SkillLinks(tmp_path, "test-slot")
    assert receipt.directories(workspace) == ()
    assert receipt.install_always_on(workspace, checkout) == [*BUILTINS, "style"]
    candidates = receipt.optional_candidates(checkout, workspace)
    assert [item.name for item in candidates] == ["database", "ui"]
    assert "<skill><name>database</name><description>For database tasks &amp; reviews</description><allowed-tools>Read Grep</allowed-tools></skill>" == candidates[0].selection_entry()
    assert "PRIVATE" not in candidates[0].selection_entry()
    # Always-on skills are linked eagerly during INITIAL while optional skills await Ask selection.
    assert (links / "style").resolve() == checkout / "style"
    assert not (links / "database").exists() and not (links / "ui").exists()
    assert not (links / "local-owned").is_symlink()

    receipt.link_selected(checkout, workspace, ["database"])
    # Re-selecting on an Ask retry replaces stale optional links while preserving always-on skills.
    receipt.link_selected(checkout, workspace, ["ui"])
    assert not (links / "database").exists() and (links / "ui").resolve() == checkout / "ui"
    receipt.link_selected(checkout, workspace, ["database"])
    assert (links / "database").resolve() == checkout / "database"
    assert not (links / "ui").exists()
    # A new Worker installation may move its package. Repair only its links on resume.
    (links / "agentflow-artifact").unlink()
    receipt.ensure_builtins(workspace)
    assert receipt.pinned() == sha
    assert receipt.directories(workspace) == (
        *BUILTIN_DIRS,
        (checkout / "style").resolve(),
        (checkout / "database").resolve(),
    )
    assert not await vcs_stdout("workspace", "git", "status", "--porcelain", cwd=workspace)
    # Retargeting an installed symlink drops it instead of authorizing the new destination.
    outside = tmp_path / "outside"
    outside.mkdir()
    (links / "database").unlink()
    (links / "database").symlink_to(outside, target_is_directory=True)
    assert receipt.directories(workspace) == (*BUILTIN_DIRS, (checkout / "style").resolve())
    (links / "database").unlink()
    receipt.clear(workspace)
    assert sorted(p.name for p in links.iterdir()) == ["local-owned"]
    assert receipt.directories(workspace) == ()

    # Unknown names and traversal paths are rejected locally, never passed to symlink().
    with pytest.raises(VcsVerificationError, match="invalid skill selection"):
        receipt.link_selected(checkout, workspace, ["../outside"])

    KeyValue(tmp_path, receipt.prefix + "../invalid").set("target")
    with pytest.raises(VcsVerificationError):
        receipt.directories(workspace)


def pin_style_skill(root: Path, inference: Path, slot: str, sha: str) -> Path:
    """Publish a minimal shallow snapshot and pin it for a workspace."""
    checkout = inference / "skill-repositories" / sha
    (checkout / ".git").mkdir(parents=True)
    (checkout / ".git/shallow").write_text(sha + "\n")
    (checkout / "style").mkdir()
    (checkout / "style/SKILL.md").write_text("---\nname: style\ndescription: Code style\n---\n")
    KeyValue(root, pin_key(slot)).set(sha)
    return (checkout / "style").resolve()


def test_ask_selection_stays_with_the_snapshot_shown_to_each_turn(tmp_path: Path):
    # A delayed ASK must not replace links installed after the same slot was pinned again.
    workspace = tmp_path / "project"
    workspace.mkdir()
    snapshots = SkillService(tmp_path, lambda: tmp_path, lambda: [workspace])
    receipt = SkillLinks(tmp_path, "slot")
    allocation = Mock(path=workspace)
    allocation.binding.workspace = "slot"
    earlier = snapshots.for_workspace(allocation)
    current = snapshots.for_workspace(allocation)
    pin_style_skill(tmp_path, tmp_path, "slot", "a" * 40)
    assert [item.name for item in earlier.optional_candidates()] == ["style"]
    style = pin_style_skill(tmp_path, tmp_path, "slot", "b" * 40)
    assert [item.name for item in current.optional_candidates()] == ["style"]
    current.link_selected(["style"])
    assert snapshots.directories(allocation) == (*BUILTIN_DIRS, style,)
    with pytest.raises(VcsVerificationError, match="pinned skill snapshot changed"):
        earlier.link_selected([])
    assert snapshots.directories(allocation) == (*BUILTIN_DIRS, style,)
    assert receipt.pinned() == "b" * 40


@pytest.fixture
def installed_skills(tmp_path):
    workspace = tmp_path / "project"
    receipt = SkillLinks(tmp_path, "slot")
    checkout = tmp_path / ("a" * 40)
    for name in ("style", "optional", "new"):
        (checkout / name).mkdir(parents=True)
        (checkout / name / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: Example\nalways_on: {str(name == 'style').lower()}\n---\n"
        )
    receipt.install_always_on(workspace, checkout)
    receipt.link_selected(checkout, workspace, ["optional"])
    links = workspace / ".agents/skills"
    return workspace, receipt, checkout, links


@pytest.mark.parametrize("failure", ["unknown", "invalid-pin", "project-ignore", "optional-ignore"])
def test_rejected_skill_update_preserves_installed_links_and_pin(tmp_path, installed_skills, failure):
    # A failed ASK retry or INITIAL must not unlink files whose receipt survives rollback.
    workspace, receipt, checkout, links = installed_skills
    ignore = links / ".gitignore"
    if failure.endswith("-ignore"):
        ignore.write_text("project rules\n")
    original = ignore.read_bytes()
    entries = receipt.entries()
    if failure == "unknown":
        with pytest.raises(VcsVerificationError, match="invalid skill selection"):
            receipt.link_selected(checkout, workspace, ["unknown"])
    elif failure == "optional-ignore":
        with pytest.raises(VcsVerificationError, match="project owns"):
            receipt.link_selected(checkout, workspace, [])
    elif failure == "invalid-pin":
        invalid = tmp_path / "invalid"
        invalid.mkdir()
        with pytest.raises(VcsVerificationError, match="invalid skill snapshot pin"):
            receipt.install_always_on(workspace, invalid)
    else:
        with pytest.raises(VcsVerificationError, match="project owns"):
            receipt.install_always_on(workspace, checkout)
    assert receipt.entries() == entries
    assert receipt.pinned() == checkout.name
    assert ignore.read_bytes() == original
    for name in ("style", "optional"):
        assert (links / name).readlink() == checkout / name


def test_interrupted_clear_keeps_receipts_until_disk_cleanup(tmp_path, installed_skills, monkeypatch):
    # Slot reuse can stop after the first unlink, before the remaining links and ignore file.
    workspace, receipt, checkout, links = installed_skills
    previous = receipt.entries()
    unlink = Path.unlink

    def interrupt(path):
        unlink(path)
        raise OSError("interrupted clear")

    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", interrupt)
        with pytest.raises(OSError, match="interrupted clear"):
            receipt.clear(workspace)

    restarted = SkillLinks(tmp_path, "slot")
    assert restarted.entries() == previous
    assert restarted.pinned() == checkout.name
    assert (links / "optional").is_symlink()
    assert (links / ".gitignore").is_file()
    restarted.clear(workspace)
    assert not list(links.iterdir())
    assert restarted.entries() == {}
    assert restarted.pinned() is None


@pytest.mark.parametrize("failure", ["unlink", "ignore"])
def test_interrupted_selection_keeps_both_receipts_until_publication(tmp_path, installed_skills, monkeypatch, failure):
    # The old ignore file can still list the previous choice even after its link is gone.
    workspace, receipt, checkout, links = installed_skills
    original = (links / ".gitignore").read_bytes()
    with monkeypatch.context() as patch:
        operation = "_unlink_matching_links" if failure == "unlink" else "write_private_record"
        patch.setattr(f"app.worker.workspace.skill.{operation}", Mock(side_effect=OSError("interrupted selection")))
        with pytest.raises(OSError, match="interrupted selection"):
            receipt.link_selected(checkout, workspace, ["new"])

    restarted = SkillLinks(tmp_path, "slot")
    assert set(restarted.entries()) == {*BUILTINS, "style", "optional", "new"}
    assert (links / "optional").is_symlink() == (failure == "unlink")
    assert (links / ".gitignore").read_bytes() == original
    restarted.link_selected(checkout, workspace, ["new"])
    assert restarted.entries() == BUILTINS | {name: str(checkout / name) for name in ("style", "new")}
    assert restarted.pinned() == checkout.name
    assert not (links / "optional").is_symlink()
    assert (links / "new").readlink() == checkout / "new"
    assert (links / ".gitignore").read_text().splitlines()[2:] == [*(f"/{name}" for name in BUILTINS), "/style", "/new"]


def test_interrupted_snapshot_change_retains_the_old_target(tmp_path, installed_skills, monkeypatch):
    # Two snapshots use the same receipt key for the same always-on name.
    workspace, receipt, checkout, links = installed_skills
    replacement = tmp_path / ("b" * 40)
    (replacement / "style").mkdir(parents=True)
    (replacement / "style/SKILL.md").write_bytes((checkout / "style/SKILL.md").read_bytes())
    with monkeypatch.context() as patch:
        patch.setattr(Path, "unlink", Mock(side_effect=OSError("interrupted switch")))
        with pytest.raises(OSError, match="interrupted switch"):
            receipt.install_always_on(workspace, replacement)
    restarted = SkillLinks(tmp_path, "slot")
    assert restarted.entries()["style"] == str((links / "style").readlink())
    restarted.install_always_on(workspace, replacement)
    assert (links / "style").readlink() == replacement / "style"
    assert restarted.entries() == BUILTINS | {"style": str(replacement / "style")}
    assert restarted.pinned() == replacement.name


async def test_corrupted_skill_receipt_raises_vcs_error_and_prune_uses_single_transaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    KeyValue(tmp_path, "skill/link/bad-slot/INVALID_UPPER").set("/tmp/target")
    with pytest.raises(VcsVerificationError, match="invalid skill link receipt") as error:
        SkillLinks(tmp_path, "bad-slot").entries()
    assert error.value.stage == "bootstrap"

    inference = tmp_path / "inference" / ("1" * 32)
    snapshots = inference / "skill-repositories"
    keep_sha, drop_sha = "a" * 40, "b" * 40
    for sha in (keep_sha, drop_sha):
        git_dir = snapshots / sha / ".git"
        git_dir.mkdir(parents=True)
        (git_dir / "shallow").write_text(f"{sha}\n")
    KeyValue(tmp_path, latest_key(inference.name)).set(keep_sha)
    KeyValue(tmp_path, version_key(inference.name, "owner/skills")).set(keep_sha)

    service = SkillService(tmp_path, lambda: inference, lambda: ())
    service.repository = "owner/skills"
    transactions = 0
    original_tx = skill.transaction

    def counting_tx(*args, **kwargs):
        nonlocal transactions
        transactions += 1
        return original_tx(*args, **kwargs)

    monkeypatch.setattr(skill, "transaction", counting_tx)
    await service._prune(inference)
    assert transactions == 1
    assert (snapshots / keep_sha).is_dir()
    assert not (snapshots / drop_sha).exists()
