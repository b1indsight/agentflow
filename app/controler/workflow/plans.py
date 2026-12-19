"""Shared result-plan construction, without effect execution or transaction ownership."""

from collections.abc import Sequence
from typing import Literal

from app.contracts.protocol.execution import CodingResult, Succeeded
from app.contracts.result_models import Effect, LabelEffect, ResultPlan, ReviewersEffect
from app.domain.models import Flow, FlowState, Job, JobState


def observed_session_error(job: Job, message: Succeeded) -> str | None:
    """Reject a mismatched or missing terminal ID before applying or reopening a delivery."""
    result = message.result
    if isinstance(result, CodingResult) and job.observed_session_id and result.session_id != job.observed_session_id:
        return "coding result does not match the observed session"
    return None


def failed_plan(base: ResultPlan, reason: str) -> ResultPlan:
    """Block the Flow while preserving the result's frozen identity and execution facts."""
    return base.model_copy(
        update={
            "state": JobState.FAILED,
            "flow_state": FlowState.BLOCKED,
            "error": reason,
        }
    )


def review_effects(
    flow: Flow, number: int | Literal["created_pr"], *,
    in_review_label: str, reviewers: Sequence[str],
) -> list[Effect]:
    """Freeze the ordered review notification for a newly published delivery."""
    effects: list[Effect] = [
        LabelEffect(
            key="labels",
            installation_id=installation_id(flow),
            repo=flow.repo,
            number=number,
            label=in_review_label,
            present=True,
        )
    ]
    if reviewers:
        effects.append(
            ReviewersEffect(
                key="reviewers",
                installation_id=installation_id(flow),
                repo=flow.repo,
                number=number,
                reviewers=list(reviewers),
            )
        )
    return effects


def installation_id(flow: Flow) -> int:
    """Require the installation that authorizes a frozen GitHub effect."""
    if flow.installation_id is None:
        raise ValueError("Flow has no GitHub installation")
    return flow.installation_id
