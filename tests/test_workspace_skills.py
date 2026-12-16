from pathlib import Path
from unittest.mock import Mock

import pytest

from app.worker.state.database import KeyValue
from app.worker.workspace.skill import (
    SkillLinks,
    SkillService,
    clear_skill_links,
    link_always_on_skills,
    link_selected_skills,
    list_optional_skills,
    skill_link_dirs,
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
    assert skill_link_dirs(workspace, receipt) == ()
    assert link_always_on_skills(checkout, workspace, receipt) == ["style"]
    candidates = list_optional_skills(checkout, workspace, receipt)
    assert [item.name for item in candidates] == ["database", "ui"]
    assert "<skill><name>database</name><description>For database tasks &amp; reviews</description><allowed-tools>Read Grep</allowed-tools></skill>" == candidates[0].selection_entry()
    assert "PRIVATE" not in candidates[0].selection_entry()
    # Always-on skills are linked eagerly during INITIAL while optional skills await Ask selection.
    assert (links / "style").resolve() == checkout / "style"
    assert not (links / "database").exists() and not (links / "ui").exists()
    assert not (links / "local-owned").is_symlink()

    link_selected_skills(checkout, workspace, ["database"], receipt)
    # Re-selecting on an Ask retry replaces stale optional links while preserving always-on skills.
    link_selected_skills(checkout, workspace, ["ui"], receipt)
    assert not (links / "database").exists() and (links / "ui").resolve() == checkout / "ui"
    link_selected_skills(checkout, workspace, ["database"], receipt)
    assert (links / "database").resolve() == checkout / "database"
    assert not (links / "ui").exists()
    assert skill_link_dirs(workspace, receipt) == (
        (checkout / "style").resolve(),
        (checkout / "database").resolve(),
    )
    assert not await _required_stdout("workspace", "git", "status", "--porcelain", cwd=workspace)
    # Retargeting an installed symlink drops it instead of authorizing the new destination.
    outside = tmp_path / "outside"
    outside.mkdir()
    (links / "database").unlink()
    (links / "database").symlink_to(outside, target_is_directory=True)
    assert skill_link_dirs(workspace, receipt) == ((checkout / "style").resolve(),)
    (links / "database").unlink()
    clear_skill_links(workspace, receipt)
    assert sorted(p.name for p in links.iterdir()) == ["local-owned"]
    assert skill_link_dirs(workspace, receipt) == ()

    KeyValue(tmp_path, receipt.prefix + "../invalid").set("target")
    with pytest.raises(VcsVerificationError):
        skill_link_dirs(workspace, receipt)
    receipt.delete()

    # Unknown names and traversal paths are rejected locally, never passed to symlink().
    with pytest.raises(VcsVerificationError, match="invalid skill selection"):
        link_selected_skills(checkout, workspace, ["../outside"], receipt)


def pin_style_skill(root: Path, inference: Path, slot: str, sha: str) -> Path:
    """Publish a minimal shallow snapshot and pin it for a workspace."""
    checkout = inference / "skill-repositories" / sha
    (checkout / ".git").mkdir(parents=True)
    (checkout / ".git/shallow").write_text(sha + "\n")
    (checkout / "style").mkdir()
    (checkout / "style/SKILL.md").write_text("---\nname: style\ndescription: Code style\n---\n")
    SkillLinks(root, slot).pin(sha)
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
    assert current.directories() == (style,)
    with pytest.raises(VcsVerificationError, match="pinned skill snapshot changed"):
        earlier.link_selected([])
    assert current.directories() == (style,)
    assert receipt.pinned() == "b" * 40
