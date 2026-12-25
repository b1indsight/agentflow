from pathlib import Path
from unittest.mock import Mock

import pytest

from app.worker.state.database import KeyValue
from app.worker.workspace.skill import (
    SkillLinks,
    SkillService,
    pin_key,
)
from app.worker.workspace.vcs import VcsVerificationError, _required_stdout
from tests.test_vcs import _git_fixture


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
    await _required_stdout("workspace", "git", "add", ".agents/skills/local-owned/SKILL.md", cwd=workspace)
    await _required_stdout("workspace", "git", "commit", "-m", "track repo skill", cwd=workspace)

    receipt = SkillLinks(tmp_path, "test-slot")
    assert receipt.directories(workspace) == ()
    assert receipt.install_always_on(workspace, checkout) == ["style"]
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
    assert receipt.directories(workspace) == (
        (checkout / "style").resolve(),
        (checkout / "database").resolve(),
    )
    assert not await _required_stdout("workspace", "git", "status", "--porcelain", cwd=workspace)
    # Retargeting an installed symlink drops it instead of authorizing the new destination.
    outside = tmp_path / "outside"
    outside.mkdir()
    (links / "database").unlink()
    (links / "database").symlink_to(outside, target_is_directory=True)
    assert receipt.directories(workspace) == ((checkout / "style").resolve(),)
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
    assert snapshots.directories(allocation) == (style,)
    with pytest.raises(VcsVerificationError, match="pinned skill snapshot changed"):
        earlier.link_selected([])
    assert snapshots.directories(allocation) == (style,)
    assert receipt.pinned() == "b" * 40


@pytest.mark.parametrize("failure", ["unknown", "invalid-pin", "project-ignore", "optional-ignore"])
def test_rejected_skill_update_preserves_installed_links_and_pin(tmp_path, failure):
    # A failed ASK retry or INITIAL must not unlink files whose receipt survives rollback.
    workspace = tmp_path / "project"
    receipt = SkillLinks(tmp_path, "slot")
    checkout = tmp_path / ("a" * 40)
    for name in ("style", "optional"):
        (checkout / name).mkdir(parents=True)
        (checkout / name / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: Example\nalways_on: {str(name == 'style').lower()}\n---\n"
        )
    receipt.install_always_on(workspace, checkout)
    receipt.link_selected(checkout, workspace, ["optional"])
    links = workspace / ".agents/skills"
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
