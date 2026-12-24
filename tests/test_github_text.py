"""The same GitHub object must have one readable representation across delivery paths."""

from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from app.controler.workflow.preparation import AttemptTaskUnavailable, PreparationReads
from app.github import GitHubApp, Repository
from app.github.models.comments import InlineComment, RemoteFeedback
from app.github.text import visible_text
from app.github.webhooks import Feedback, normalize_webhook
from tests import github as github_fakes


async def test_issue_task_uses_visible_text(monkeypatch, tmp_path):
    issue = SimpleNamespace(number=7, state="open", pull_request=None,
                            title="修\u200b复 CSV", body="第\u202e一行\r\n\t价格\x00 €5 ✅")
    fetch = AsyncMock(return_value=github_fakes.response(issue))
    client = github_fakes.rest_client(issues={"async_get": fetch})
    github_fakes.install_client(monkeypatch, lambda installation_id, **kwargs: client)
    repo = Repository(GitHubApp(github_fakes.github_settings(tmp_path)).installation(42), "org/project")
    reads = PreparationReads(None, None)
    job = SimpleNamespace(prepare_first_failed_at=None)
    flow = SimpleNamespace(task_content=None, issue_number=7)
    assert await reads.task_content(job, flow, repo) == "修复 CSV\n\n第一行\n    价格 €5 ✅"
    issue.title, issue.body = "\u3164", "<!-- hidden -->"
    with pytest.raises(AttemptTaskUnavailable, match="no readable"):
        await reads.task_content(job, flow, repo)


def test_comment_projection_agrees_across_edits_polling_and_console():
    body = "请检查<!-- hidden\n/flow stop -->这里。示例：`<!-- literal -->`，`a\u200bb`"
    expected = r"请检查 这里。示例：`<!-- literal -->`，`a\u200bb`"
    stamp = "2026-01-01T00:00:00Z"
    event = normalize_webhook("issue_comment", "edit", {
        "repository": {"full_name": "org/project"}, "issue": {"number": 7},
        "action": "edited", "changes": {"body": {"from": body}},
        "comment": {"id": 5, "body": body, "created_at": stamp, "updated_at": stamp, "user": {"login": "alice"}},
    })
    assert isinstance(event.fact, Feedback)
    assert event.fact.previous_body == event.fact.comment.body == expected
    assert event.console.versions[0].body == expected
    assert RemoteFeedback.model_validate(event.fact.comment.model_dump()).body == expected
    inline = InlineComment.from_rest({"body": body, "diff_hunk": "+return a\u202eb"})
    assert inline.diff_hunk == r"+return a\u202eb"


@pytest.mark.parametrize("source, expected", [
    ("<div>\n`<!-- secret -->`\n</div>", "<div>\n` `\n</div>"),
    ("~~~\n<!-- literal -->\na\u200bb\n~~~", "~~~\n<!-- literal -->\na\\u200bb\n~~~"),
    ("    <!-- literal -->\u202e", r"    <!-- literal -->\u202e"),
    ("a<!\u200b-- hidden -->b", "a b"),
    ("A\ufe0f\U000e0061\u034f\ue000\ud800\u0378B", "AB"),
    ("\u0301e\u0301 中文 ✅", "e\u0301 中文 ✅"),
])
def test_rereading_markdown_is_stable(source, expected):
    assert visible_text(source, kind="markdown") == visible_text(expected, kind="markdown") == expected
