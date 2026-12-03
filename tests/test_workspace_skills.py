import json
from pathlib import Path
from unittest.mock import AsyncMock

import pytest

from app.domain.models import CodingExecutionResult
from app.worker.execution.skills import clear_skill_links, link_skills, skill_link_dirs
from app.worker.execution.vcs import VcsVerificationError, _required_stdout
from tests.test_vcs import _git_fixture


async def test_flow_links_only_always_on_and_selected_skills(tmp_path: Path):
    workspace, _ = _git_fixture(tmp_path)
    checkout = tmp_path / "snapshot"
    for name in ("style", "database", "ui"):
        skill = checkout / name
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: For {name} tasks & reviews\nallowed-tools: Read Grep\n"
            f"always_on: {str(name == 'style').lower()}\nmetadata:\n  author: PRIVATE AUTHOR\n---\nPRIVATE BODY"
        )
    links = workspace / ".agents/skills"

    async def choose(prompt, cwd, **kwargs):
        assert (links / "style").resolve() == checkout / "style"
        assert "<name>database</name><description>For database tasks &amp; reviews</description>" in prompt
        assert "<allowed-tools>Read Grep</allowed-tools>" in prompt and "PRIVATE" not in prompt
        assert "For style tasks" not in prompt
        return CodingExecutionResult("selection", json.dumps({"skills": ["database"]}), 0)

    agent = AsyncMock()
    agent.start.side_effect = choose
    receipt = tmp_path / "receipt"
    assert skill_link_dirs(workspace, receipt) == ()
    await link_skills(checkout, workspace, "Change the schema", agent, None, None, receipt)
    assert (links / "database").resolve() == checkout / "database"
    assert not (links / "ui").exists()
    assert skill_link_dirs(workspace, receipt) == (
        (checkout / "style").resolve(),
        (checkout / "database").resolve(),
    )
    assert not await _required_stdout("workspace", "git", "status", "--porcelain", cwd=workspace)
    clear_skill_links(workspace, receipt)
    assert not list(links.iterdir())
    assert skill_link_dirs(workspace, receipt) == ()

    # A model response is data, not a filesystem path supplied to symlink().
    agent.start.side_effect = None
    agent.start.return_value = CodingExecutionResult("selection", '{"skills":["../outside"]}', 0)
    with pytest.raises(VcsVerificationError):
        await link_skills(checkout, workspace, "New task", agent, None, None, receipt)


async def test_skill_link_dirs_verifies_targets_and_rejects_tampered_links(tmp_path: Path):
    workspace, _ = _git_fixture(tmp_path)
    checkout = tmp_path / "snapshot"
    nested = checkout / ".agents/skills"
    for name in ("style", "ui"):
        skill = nested / name
        skill.mkdir(parents=True)
        (skill / "SKILL.md").write_text(
            f"---\nname: {name}\ndescription: {name}\nalways_on: {str(name == 'style').lower()}\n---\n"
        )
    outside = tmp_path / "outside-skill"
    outside.mkdir()
    links = workspace / ".agents/skills"
    links.mkdir(parents=True)
    # A repository-owned external symlink is not authorized by the worker's receipt.
    (links / "project-owned").symlink_to(outside, target_is_directory=True)
    agent = AsyncMock()
    agent.start.return_value = CodingExecutionResult("selection", '{"skills":[]}', 0)
    receipt = tmp_path / "receipt.json"
    await link_skills(checkout, workspace, "Task", agent, None, None, receipt)
    assert skill_link_dirs(workspace, receipt) == ((nested / "style").resolve(),)

    # Retargeting an installed symlink drops it instead of authorizing the new destination.
    (links / "style").unlink()
    (links / "style").symlink_to(outside, target_is_directory=True)
    assert skill_link_dirs(workspace, receipt) == ()

    bad_receipt = tmp_path / "bad-receipt.json"
    bad_receipt.write_text("not json")
    with pytest.raises(VcsVerificationError, match="invalid skill link receipt"):
        skill_link_dirs(workspace, bad_receipt)
    symlink_receipt = tmp_path / "symlink-receipt.json"
    symlink_receipt.symlink_to(receipt)
    with pytest.raises(VcsVerificationError, match="invalid skill link receipt"):
        skill_link_dirs(workspace, symlink_receipt)
