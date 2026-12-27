"""Shared review batch eligibility for Ask and coding jobs."""

from app.domain.review_models import ReviewBatch
from app.persistence.database import LIVE_FLOW_SQL, Repository

_BATCH_COLUMNS = ",".join(f"b.{name}" for name in ReviewBatch.model_fields)

_REVIEWABLE = f"{LIVE_FLOW_SQL} AND a.delivery_state='open' AND NOT a.awaiting_input"
_TRIAGE_FROM = (
    " FROM review_batches b JOIN flows f ON f.id=b.flow_id JOIN attempts a ON a.id=f.current_attempt_id"
    f" WHERE b.attempt_id=a.id AND b.state='ready' AND b.job_id IS NULL AND {_REVIEWABLE}"
)


class BatchReader(Repository):
    def pending_triage(self) -> list[ReviewBatch]:
        """Read unfinished prerequisites; they have no job or execution ownership."""
        return self._db.all(f"SELECT {_BATCH_COLUMNS}{_TRIAGE_FROM} ORDER BY b.id", model=ReviewBatch)

    def current(self, batch: ReviewBatch) -> bool:
        """Recheck the same eligibility under the workflow lock after remote I/O."""
        return self._db.exists(
            f"SELECT 1{_TRIAGE_FROM} AND b.id=%s AND b.flow_id=%s AND b.attempt_id=%s",
            (batch.id, batch.flow_id, batch.attempt_id),
        )

    def get_batch(self, batch_id: int) -> ReviewBatch:
        """Load persisted input content, never the live item projection."""
        batch = self._db.one(
            f"SELECT {_BATCH_COLUMNS} FROM review_batches b WHERE b.id=%s", (batch_id,), model=ReviewBatch,
        )
        if batch is None:
            raise ValueError(f"review batch {batch_id} does not exist")
        return batch
