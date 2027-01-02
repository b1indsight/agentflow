"""Read operational facts on a dedicated, read-only connection off the event loop."""

from __future__ import annotations

import psycopg

from app.persistence.database import stored_job_kind
from app.persistence.github_sync import PR_RECONCILE_ELIGIBLE, PR_SOURCE
from app.telemetry.metrics import Sample, Snapshot

SNAPSHOT_TIMEOUT_MS = 2000

# One statement gives a consistent snapshot and one total SQL execution budget.
SNAPSHOT_SQL = f"""
WITH due_reconcile AS (
 SELECT r.next_at FROM github_sync_state r JOIN flows f ON f.id=r.flow_id JOIN attempts a ON a.id=f.current_attempt_id
 WHERE r.pending AND r.source='{PR_SOURCE}' AND r.next_at<=now() AND {PR_RECONCILE_ELIGIBLE}
), ages AS (
 SELECT 'inbox' AS queue, min(received_at) AS oldest FROM events
 WHERE inbox_position IS NOT NULL AND processed_at IS NULL
 UNION ALL SELECT 'jobs', min(created_at) FROM jobs WHERE state='queued'
 UNION ALL SELECT 'recovery', min(result_received_at) FROM jobs
   WHERE result_received_at IS NOT NULL AND result_applied_at IS NULL
 UNION ALL SELECT 'archive', min(created_at) FROM jobs WHERE kind='archive' AND state IN ('queued','running','failed')
 UNION ALL SELECT 'reconcile', min(next_at) FROM due_reconcile
 UNION ALL SELECT 'projects', min(next_at) FROM project_projections WHERE desired_version > synced_version
)
SELECT 'inbox' AS family, state AS a, '' AS b, count(*)::float8 AS value FROM events
 WHERE inbox_position IS NOT NULL AND processed_at IS NULL GROUP BY state
UNION ALL SELECT 'inbox', 'done', '', count(*) FROM events WHERE processed_at IS NOT NULL HAVING count(*) > 0
UNION ALL SELECT 'jobs', kind, state, count(*) FROM jobs GROUP BY kind,state
UNION ALL SELECT 'workers', status, '', count(*) FROM workers WHERE repository IS NULL GROUP BY status
UNION ALL SELECT 'bindings_active', '', '', count(*) FROM flow_executions WHERE released_at IS NULL
UNION ALL SELECT 'archive_pending_age_seconds', '', '',
 COALESCE(GREATEST(0,extract(epoch FROM now()-min(j.created_at))),0)
 FROM jobs j JOIN flows f ON f.id=j.flow_id
 JOIN flow_executions e ON e.flow_id=f.id AND e.released_at IS NULL
 WHERE f.state IN ('finalizing','blocked') AND j.kind='archive' AND j.state IN ('queued','running','failed')
 AND NOT EXISTS (SELECT 1 FROM jobs newer WHERE newer.flow_id=j.flow_id
                 AND newer.kind='archive' AND newer.id>j.id)
UNION ALL SELECT 'recovery_pending', '', '', count(*) FROM jobs
 WHERE result_received_at IS NOT NULL AND result_applied_at IS NULL
UNION ALL SELECT 'effects', state, '', count(*) FROM result_effects GROUP BY state
UNION ALL SELECT 'projects', CASE WHEN blocked THEN 'blocked' ELSE 'pending' END, '', count(*)
 FROM project_projections WHERE desired_version > synced_version GROUP BY blocked
UNION ALL SELECT 'reconcile_due', '', '', count(*) FROM due_reconcile
UNION ALL SELECT 'oldest_age_seconds', queue, '', COALESCE(GREATEST(0,extract(epoch FROM now()-oldest)),0) FROM ages
UNION ALL SELECT 'execution_receipts', kind, '', count(*) FROM jobs
 WHERE started_at IS NOT NULL AND result_received_at IS NOT NULL GROUP BY kind
UNION ALL SELECT 'execution_elapsed_seconds', kind, '', sum(GREATEST(0,extract(epoch FROM result_received_at-started_at)))
 FROM jobs WHERE started_at IS NOT NULL AND result_received_at IS NOT NULL GROUP BY kind
"""


def read_snapshot(database_url: str) -> Snapshot:
    """Never borrow dispatcher pool slots; connect <=2s, SQL statement <=2s."""
    with psycopg.connect(database_url, connect_timeout=2) as conn:
        conn.read_only = True
        conn.execute(f"SET LOCAL statement_timeout = {SNAPSHOT_TIMEOUT_MS}")
        rows = conn.execute(SNAPSHOT_SQL).fetchall()
    samples = []
    for family, first, second, value in rows:
        if family in {"jobs", "execution_receipts", "execution_elapsed_seconds"}:
            first = stored_job_kind(first)
        samples.append(Sample(family=family, labels=[v for v in (first, second) if v], value=value))
    return Snapshot(samples=samples)
