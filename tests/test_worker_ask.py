"""Agent call boundaries shared by preparation and standalone inference."""

import asyncio
import json
from unittest.mock import AsyncMock, Mock

import pytest

from app.contracts.protocol.ask import WorkspaceAskInput, WorkspaceAskOutput
from app.contracts.protocol.execution import PreparationInput, PreparationOutput
from app.domain.ask import AskMessage
from app.domain.inference_models import InferenceTask
from app.domain.models import CodingExecutionContext, CodingExecutionResult
from app.worker.execution.ask import AskRunner
from app.worker.execution.preparation import apply_preparation, preparation_request
from app.worker.workspace.skill import SkillMetadata, WorkspaceSkills
from app.worker.workspace.vcs import VcsVerificationError
from tests.flow_fixtures import PNG_IMAGE


@pytest.mark.parametrize("cancel", [False, True])
async def test_workspace_ask_keeps_schema_outside_checkout_and_cleans_up(tmp_path, cancel):
    skills = (tmp_path / "skills",)
    request = WorkspaceAskInput(
        messages=[AskMessage(role="user", content="Choose skills")], images=[PNG_IMAGE],
        output_schema={"type": "object"}, max_output_bytes=123, timeout_seconds=12,
    )

    async def start(prompt, cwd, *, output_schema, context, **settings):
        assert prompt == "Choose skills" and cwd == tmp_path
        assert context == CodingExecutionContext(
            images=(PNG_IMAGE,), skill_dirs=skills, keep_session=False, read_only=True,
        )
        assert settings == {"model": "utility", "effort": "low", "max_output_bytes": 123, "timeout_seconds": 12}
        assert not output_schema.is_relative_to(cwd)
        assert json.loads(output_schema.read_text()) == request.output_schema
        if cancel:
            raise asyncio.CancelledError
        return CodingExecutionResult("workspace-session", "{}", 0, model="actual")

    agent = AsyncMock()
    agent.adapter_version = "test/v1"
    agent.start.side_effect = start
    call = AskRunner().ask(request, agent=agent, cwd=tmp_path, model="utility", effort="low", skill_dirs=skills)
    if cancel:
        with pytest.raises(asyncio.CancelledError):
            await call
    else:
        output = await call
        assert isinstance(output, WorkspaceAskOutput)
        assert output.parse_for(request) == {}
        assert output.session_id == "workspace-session" and output.model == "actual"
    assert not agent.start.await_args.kwargs["output_schema"].parent.exists()


async def test_single_message_inference_keeps_role_and_has_no_workspace_context(tmp_path):
    request = InferenceTask(messages=[AskMessage(role="user", content="Summarize")])
    agent = AsyncMock()
    agent.adapter_version = "test/v1"
    agent.start.return_value = CodingExecutionResult(None, "answer", 0)
    output = await AskRunner(lambda *_: (agent, tmp_path)).ask(request, model=None, effort=None)
    output.validate_for(request)
    agent.start.assert_awaited_once_with(
        request.messages, tmp_path, context=None, output_schema=None, model=None, effort=None,
        timeout_seconds=request.timeout_seconds, max_output_bytes=request.max_output_bytes,
    )


def test_existing_branch_preparation_only_selects_local_candidates():
    task = PreparationInput(issue_number=None, task_content="Check changes", need_naming=False)
    candidates = [SkillMetadata(name="review", description="Review code")]
    skills = Mock(spec=WorkspaceSkills)
    request = preparation_request(task, candidates)
    assert request is not None and request.output_schema is not None
    assert request.output_schema["required"] == ["skills"]

    # A hallucinated name must not leave even the valid part of the selection linked.
    with pytest.raises(VcsVerificationError, match="invalid skill selection"):
        apply_preparation(task, candidates, skills, {"skills": ["review", "unknown"]}, "session")
    skills.link_selected.assert_not_called()
    result = apply_preparation(task, candidates, skills, {"skills": ["review"]}, "session")
    skills.link_selected.assert_called_once_with(["review"])
    assert result == PreparationOutput(session_id="session")


def test_preparation_request_includes_unavailable_branches_feedback_only_when_naming():
    naming = PreparationInput(
        issue_number=None, task_content="Add cache", need_naming=True,
        unavailable_branches=["feat/add-cache", "feat/cache-layer"],
    )
    request = preparation_request(naming, [])
    assert request is not None
    content = request.messages[0].content
    assert "<unavailable_branches>\nfeat/add-cache\nfeat/cache-layer\n</unavailable_branches>" in content
    assert "do not reuse them" in content

    existing = PreparationInput(
        issue_number=None, task_content="Add cache", need_naming=False,
        unavailable_branches=["feat/add-cache"],
    )
    assert preparation_request(existing, []) is None
