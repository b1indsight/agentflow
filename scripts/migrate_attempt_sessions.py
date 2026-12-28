"""Offline v72 -> v73 cutover. No native identity is printed or sent over the Worker protocol."""

import argparse
import os
import sqlite3
from contextlib import ExitStack, closing
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from app.contracts.protocol.execution import matches_terminal_digest, terminal_digest
from app.contracts.receipts import decode_result_inbox
from app.persistence.console_schema import CONSOLE_FACTS_VIEW
from app.persistence.database import Row, require_current_schema, schema_columns, schema_relations
from app.persistence.schema import ATTEMPT_ARCHIVE_INDEX, JOB_KIND_CONSTRAINT
from app.worker.runtime import WorkerRootLock
from app.worker.state.database import WORKER_ID


def convert_receipt(inbox: dict[str, Any], digest: str) -> str:
    """Verify the original receipt before removing private fields and recomputing its checksum."""
    old = inbox.get("terminal", inbox)
    terminal = {k: v for k, v in old.items() if k not in ("connection_epoch", "protocol_version")}
    if not matches_terminal_digest(terminal, digest):
        raise ValueError("old receipt checksum mismatch")
    result = terminal["result"]
    result.pop("session_id", None)
    if isinstance(result.get("output"), dict):
        result["output"].pop("session_id", None)
    return terminal_digest(terminal)


def _receipts(c: psycopg.Connection[Row]) -> None:
    rows = c.execute("""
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
            for key in ("run", "pr_turn"):
                if plan.get(key):
                    plan[key].pop("session_id", None)
            plan["digest"] = digest
            c.execute("UPDATE result_applications SET plan=%s,digest=%s WHERE job_id=%s", (Jsonb(plan), digest, job))


def _bindings(c: psycopg.Connection[Row], workers: dict[str, sqlite3.Connection]) -> int:
    rows = c.execute("""
        SELECT a.id, a.codex_session_id AS sid,
          (SELECT assigned_worker_id FROM jobs WHERE attempt_id=a.id AND kind IN ('initial','coding','revision')
           AND assigned_worker_id IS NOT NULL ORDER BY (kind='initial'),id DESC LIMIT 1) AS owner
        FROM attempts a WHERE a.codex_session_id IS NOT NULL
        UNION
        SELECT (payload->>'attempt_id')::bigint,payload->>'session_id',target_worker_id FROM jobs
         WHERE kind='session_archive' AND state='queued' AND payload->>'session_id' IS NOT NULL
    """)
    count = 0
    for row in rows:
        owner, attempt = row["owner"], row["id"]
        if not attempt or owner not in workers:
            raise ValueError(f"missing Worker root or Attempt for Worker {owner}, Attempt {attempt}")
        db = workers[owner]
        key = f"attempt/{attempt}/session"
        db.execute("INSERT OR IGNORE INTO kv VALUES (?,?)", (key, row["sid"]))
        if db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()[0] != row["sid"]:
            raise ValueError(f"conflicting Worker binding for Attempt {attempt}")
        count += 1
    return count


_CUTOVER = """
DROP VIEW console_facts;
ALTER TABLE attempts DROP COLUMN codex_session_id, DROP COLUMN session_generation;
ALTER TABLE jobs DROP COLUMN observed_session_id, DROP CONSTRAINT ck_jobs_kind_fields;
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
UPDATE console_sync SET source=split_part(source,':',1)||':'||split_part(source,':',2)
 WHERE source LIKE 'worker:%:%';
UPDATE console_sync SET cursor=NULL,reason=CASE WHEN reason='no_session' THEN 'no_attempt' ELSE reason END
 WHERE source='worker';
UPDATE review_batches SET decision=(decision-'session_id') || jsonb_build_object('request_id',decision->'session_id')
 WHERE decision ? 'session_id';
""" + CONSOLE_FACTS_VIEW + """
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
DROP TABLE IF EXISTS worker_flow_archives,amp_thread_archives;
""" + JOB_KIND_CONSTRAINT + ATTEMPT_ARCHIVE_INDEX


def migrate(url: str, roots: list[Path], *, apply: bool = False) -> int:
    """Commit additive, idempotent Worker bindings first. PostgreSQL cutover is atomic."""
    with ExitStack() as stack:
        c = stack.enter_context(psycopg.connect(url, row_factory=dict_row))
        stack.enter_context(c.transaction(force_rollback=not apply))
        c.execute("LOCK TABLE attempts,jobs,result_applications,console_flows,console_activity,console_sync IN ACCESS EXCLUSIVE MODE")
        if ("attempts", "codex_session_id") not in schema_columns(c):
            require_current_schema(c, schema_relations(c))
            return 0
        if c.execute("SELECT 1 FROM jobs WHERE state='running' OR (result_received_at IS NOT NULL"
                     " AND result_applied_at IS NULL) LIMIT 1").fetchone():
            raise ValueError("drain active jobs and settle receipts first")
        tables = schema_relations(c)
        for name in ("worker_flow_archives", "amp_thread_archives"):
            if name in tables and c.execute(sql.SQL("SELECT 1 FROM {} LIMIT 1").format(sql.Identifier(name))).fetchone():
                raise ValueError("drain legacy archive queues first")
        if c.execute("SELECT 1 FROM jobs WHERE kind='session_archive' AND state='queued'"
                     " AND (payload->>'attempt_id' IS NULL OR payload->>'flow_id' IS NULL) LIMIT 1").fetchone():
            raise ValueError("drain legacy archive queues first")
        workers = {}
        for root in roots:
            path = root / "worker.sqlite3"
            if not path.is_file() or path.is_symlink():
                raise ValueError("expected an existing Worker database")
            lock = WorkerRootLock(root)
            lock.acquire()
            stack.callback(lock.release)
            db = stack.enter_context(closing(sqlite3.connect(path)))
            db.execute("BEGIN IMMEDIATE")
            owner = db.execute("SELECT value FROM kv WHERE key=?", (WORKER_ID,)).fetchone()
            if not owner or owner[0] in workers:
                raise ValueError("missing or duplicate Worker identity")
            if db.execute("SELECT 1 FROM executions WHERE NOT acknowledged LIMIT 1").fetchone():
                raise ValueError("settle Worker journals first")
            workers[owner[0]] = db
        count = _bindings(c, workers)
        _receipts(c)
        c.execute(_CUTOVER)
        require_current_schema(c, schema_relations(c))
        if apply:
            for db in workers.values():
                db.commit()
        return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker-root", type=Path, action="append", default=[])
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    total = migrate(os.environ["AGENTFLOW_DATABASE_URL"], args.worker_root, apply=args.apply)
    print(f"{'Migrated' if args.apply else 'Validated'} {total} Attempt bindings")
