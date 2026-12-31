"""Native agent history identifiers stay within this Worker."""

from typing import Annotated, Self

from pydantic import Field, model_validator

from app.contracts.conversation import ConversationFailure, HistoryPosition, HistoryRecords
from app.contracts.conversation import HistoryPage as AttemptPage

CODEX_THREAD_ID = r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
AMP_THREAD_PATTERN = rf"^T-{CODEX_THREAD_ID}$"
SessionId = Annotated[
    str,
    Field(pattern=rf"^(?:T-|agy-)?{CODEX_THREAD_ID}$"),
]


class HistoryQuery(HistoryPosition):
    session_id: SessionId | None
    attempt_id: int | None = Field(default=None, gt=0)

    @model_validator(mode="after")
    def _source(self) -> Self:
        if self.session_id is None and self.attempt_id is None:
            raise ValueError("missing history source")
        return self

    @property
    def scope(self) -> int | str:
        return self.attempt_id or self.session_id or ""


class HistoryPage(HistoryRecords):
    session_id: SessionId | None

    def for_attempt(self, query: HistoryQuery) -> AttemptPage:
        """Replace the private prefix before crossing the Worker boundary."""
        if query.attempt_id is None or self.session_id != query.session_id:
            raise ConversationFailure("invalid_response")
        prefix = f"{self.session_id or query.attempt_id}:"
        items = []
        for item in self.items:
            if not item.id.startswith(prefix) or len(item.id) == len(prefix):
                raise ConversationFailure("invalid_response")
            public_id = f"{query.attempt_id}:{item.id.removeprefix(prefix)}"
            items.append(item.model_copy(update={"id": public_id}))
        return AttemptPage(
            attempt_id=query.attempt_id, items=items, next_cursor=self.next_cursor,
            has_more=self.has_more, status=self.status,
        )
