"""Upgrade v72 controller data in the startup transaction, without access to Worker storage."""

from typing import Any

from psycopg import Connection, sql
from psycopg.types.json import Jsonb

from app.contracts.protocol.execution import matches_terminal_digest, terminal_digest
from app.contracts.receipts import decode_result_inbox
from app.persistence.console_schema import CONSOLE_FACTS_VIEW
from app.persistence.schema import ATTEMPT_ARCHIVE_INDEX, COLUMN_ADDITIONS, JOB_KIND_CONSTRAINT


def _remove_session_fields(result: dict[str, Any]) -> None:
    result.pop("session_id", None)
    if isinstance(result.get("output"), dict):
        result["output"].pop("session_id", None)
    if result.get("kind") == "revision":
        result.pop("previous_session_id", None)
        result.pop("session_generation", None)
        for invocation in result.get("invocations", []):
            invocation.pop("session_id", None)


def convert_receipt(inbox: dict[str, Any], digest: str) -> str:
    """Verify the original receipt before removing private fields and recomputing its checksum."""
    old = inbox.get("terminal", inbox)
    terminal = {k: v for k, v in old.items() if k not in ("connection_epoch", "protocol_version")}
    if not matches_terminal_digest(terminal, digest):
        raise ValueError("old receipt checksum mismatch")
    result = terminal["result"]
    _remove_session_fields(result)
    # Before v69, Ask stored preparation fields directly on the result.
    if result.get("kind") == "ask" and result.keys() == {"kind", "title", "branch_slug"}:
        result["output"] = {"title": result.pop("title"), "branch_slug": result.pop("branch_slug")}
    return terminal_digest(terminal)


def _receipts(c: Connection[dict[str, Any]]) -> None:
    # Bound memory even when the database contains many years of tool output.
    with c.cursor(name="attempt_receipts") as rows:
        rows.itersize = 64
        rows.execute("""
            SELECT id,assignment_token,result_payload,result_digest,plan,digest
            FROM jobs LEFT JOIN result_applications ON job_id=id
            WHERE coalesce(result_payload->'terminal',result_payload)->'result' ? 'session_id'
               OR coalesce(result_payload->'terminal',result_payload)#>'{result,output}' ? 'session_id'
        """)
        for row in rows:
            job, data, old = row["id"], row["result_payload"], row["result_digest"]
            digest = convert_receipt(data, old)
            decode_result_inbox(data, job_id=job, assignment_token=row["assignment_token"], result_digest=digest)
            c.execute("UPDATE jobs SET result_payload=%s,result_digest=%s WHERE id=%s", (Jsonb(data), digest, job))
            if (plan := row["plan"]) is not None:
                if plan["digest"] != old or row["digest"] != old or plan["job_id"] != job:
                    raise ValueError("result plan conflicts with inbox")
                for key in ("run", "pr_turn", "revision"):
                    if plan.get(key):
                        _remove_session_fields(plan[key])
                plan["digest"] = digest
                c.execute("UPDATE result_applications SET plan=%s,digest=%s WHERE job_id=%s", (Jsonb(plan), digest, job))


_CUTOVER = """
ALTER TABLE jobs DROP CONSTRAINT ck_jobs_kind_fields;
DROP INDEX IF EXISTS worker_archive_job_identity;
UPDATE console_flows SET facts=facts-'codex_session_id'-'session_generation';
UPDATE console_activity SET body=(body::jsonb #- '{before,codex_session_id}' #- '{after,codex_session_id}'
    #- '{before,session_generation}' #- '{after,session_generation}')::text
 WHERE source='flow' AND kind IN ('baseline','state') AND body LIKE '%"codex_session_id"%';
UPDATE console_activity SET
    digest=coalesce(metadata#>>'{_history,sha256}',digest),
    key=regexp_replace(key, '^worker:([0-9]+):[0-9]+:[^:]+:', 'worker:\\1:'),
    metadata=(metadata-'session_id'-'session_generation') ||
        CASE WHEN metadata ? 'record_id' THEN jsonb_build_object('record_id',
             attempt_id || ':' || CASE WHEN starts_with(metadata->>'record_id',(metadata->>'session_id')||':')
                THEN substr(metadata->>'record_id',length(metadata->>'session_id')+2)
                ELSE metadata->>'record_id' END)
             ELSE '{}'::jsonb END
 WHERE source='worker' AND metadata ? 'session_id';
-- Session rows and an Attempt checkpoint can coexist. A shorter checkpoint would
-- truncate already published history on the next append. Keep its scan state together.
WITH checkpoints AS (
    SELECT flow_id,source,row_number() OVER (
        PARTITION BY flow_id,split_part(source,':',2)
        ORDER BY CASE WHEN cursor ~ '^[0-9]+$' THEN cursor::numeric END DESC NULLS LAST,
                 last_success_at DESC NULLS LAST,source
    ) AS priority FROM console_sync WHERE source LIKE 'worker:%'
)
DELETE FROM console_sync s USING checkpoints c
 WHERE (s.flow_id,s.source)=(c.flow_id,c.source) AND c.priority>1;
UPDATE console_sync SET source=split_part(source,':',1)||':'||split_part(source,':',2)
 WHERE source LIKE 'worker:%:%';
UPDATE console_sync SET cursor=NULL,reason=CASE WHEN reason='no_session' THEN 'no_attempt' ELSE reason END
 WHERE source='worker';
UPDATE review_batches SET decision=(decision-'session_id') || jsonb_build_object('request_id',decision->'session_id')
 WHERE decision ? 'session_id';
UPDATE jobs SET payload=jsonb_set(payload,'{coding}', ((payload->'coding')-'resume_session_id') ||
    CASE WHEN payload#>>'{coding,resume_session_id}' IS NOT NULL THEN '{"continue_attempt":true}'::jsonb
    ELSE '{}'::jsonb END) WHERE payload->'coding' ? 'resume_session_id';
-- A late result could enqueue another cleanup after the first had already settled.
-- Keep both receipts and reserve the unique queue key for the most recent live request.
WITH ranked AS (
    SELECT id,first_value(id) OVER (PARTITION BY target_worker_id,payload->>'attempt_id'
        ORDER BY (state='queued') DESC,id DESC) AS latest
    FROM jobs WHERE kind='session_archive' AND payload->>'attempt_id' IS NOT NULL
)
UPDATE jobs SET payload=payload || jsonb_build_object('superseded_by',ranked.latest)
    FROM ranked WHERE jobs.id=ranked.id AND ranked.id<>ranked.latest AND jobs.state IN ('done','failed');
UPDATE jobs SET kind='attempt_archive',payload=payload-'session_id' WHERE kind='session_archive';
""" + JOB_KIND_CONSTRAINT + ATTEMPT_ARCHIVE_INDEX


def upgrade_attempt_history(c: Connection[dict[str, Any]], relations: dict[str, str]) -> None:
    """The caller holds the jobs lock and has rechecked the v72 index after acquiring it."""
    c.execute("LOCK TABLE attempts,result_applications,console_flows,console_activity,console_sync IN ACCESS EXCLUSIVE MODE")
    if c.execute("SELECT 1 FROM jobs WHERE state='running' OR (result_received_at IS NOT NULL"
                 " AND result_applied_at IS NULL) LIMIT 1").fetchone():
        raise ValueError("finish running jobs and settle receipts with the previous version before upgrading")
    for name in ("worker_flow_archives", "amp_thread_archives"):
        if name in relations and c.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(name))).fetchone():
            raise ValueError("drain legacy archive queues before upgrading")
    # Pending native cleanups cannot be completed once their original binding is gone.
    if c.execute("SELECT 1 FROM jobs WHERE kind='session_archive' AND state='queued'"
                 " AND (payload->>'attempt_id' IS NULL OR payload->>'flow_id' IS NULL"
                 " OR payload->>'session_id' IS NOT NULL) LIMIT 1").fetchone():
        raise ValueError("drain legacy archive queues before upgrading")
    # Updating Jobs fires console_refresh. Switch the view before any Job writes.
    c.execute(COLUMN_ADDITIONS["attempts", "finish_job_id"])
    c.execute("DROP VIEW console_facts")
    c.execute(CONSOLE_FACTS_VIEW)
    c.execute(_CUTOVER)
    _receipts(c)
