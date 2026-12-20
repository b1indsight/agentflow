"""Offline cleanup for databases that ran an earlier PR #351 Controller."""

import os

import psycopg

from app.persistence.console_schema import CONSOLE_REFRESH
from app.persistence.schema import START_DEPENDENCIES


def _migrate_dependencies(connection: psycopg.Connection) -> None:
    connection.execute("LOCK TABLE flows, flow_start_dependencies IN ACCESS EXCLUSIVE MODE")
    if connection.execute("""
        SELECT FROM flow_start_dependencies GROUP BY flow_id, position HAVING count(*) > 1
    """).fetchone() is not None:
        raise ValueError("Ambiguous Flow dependency positions")

    if connection.execute("""
        SELECT FROM pg_attribute WHERE attrelid='flows'::regclass AND attname='depends_on' AND NOT attisdropped
    """).fetchone() is None:
        connection.execute(START_DEPENDENCIES)
        # Backfilling an unchanged relationship must not publish new activity.
        connection.execute("ALTER TABLE flows DISABLE TRIGGER console_fact_changed")
        connection.execute("""
            UPDATE flows f SET depends_on = d.ids
            FROM (SELECT flow_id, array_agg(upstream_flow_id::text ORDER BY position) AS ids
                  FROM flow_start_dependencies GROUP BY flow_id) d
            WHERE f.id = d.flow_id
        """)
        connection.execute("ALTER TABLE flows ENABLE TRIGGER console_fact_changed")

    # Also check pre-existing arrays. Never overwrite a conflicting declaration.
    if connection.execute("""
        SELECT FROM flows f FULL JOIN (
            SELECT flow_id, array_agg(upstream_flow_id::text ORDER BY position) AS ids
            FROM flow_start_dependencies GROUP BY flow_id
        ) d ON d.flow_id=f.id
        WHERE f.depends_on IS DISTINCT FROM coalesce(d.ids, '{}'::text[])
    """).fetchone() is not None:
        raise ValueError("Stored Flow dependencies disagree with the legacy table")


def migrate(connection: psycopg.Connection) -> None:
    with connection.transaction():
        if connection.execute("""
            SELECT FROM pg_class WHERE relnamespace=current_schema()::regnamespace
              AND relname='flow_start_dependencies'
        """).fetchone() is None:
            return
        _migrate_dependencies(connection)
        connection.execute(CONSOLE_REFRESH)
        # Repair only the mutable projection. Replaying console_refresh would add activity.
        connection.execute("""
            UPDATE console_flows c
            SET facts = (c.facts - 'start_wait') || CASE
                WHEN c.facts->>'action' = 'waiting_dependencies'
                THEN jsonb_build_object('action', f.action)
                ELSE '{}'::jsonb END
            FROM console_facts f
            WHERE f.id = c.flow_id
              AND (c.facts ? 'start_wait' OR c.facts->>'action' = 'waiting_dependencies')
        """)
        connection.execute("DROP TABLE flow_start_dependencies")
        connection.execute("DROP INDEX IF EXISTS ix_start_due")
        connection.execute("ALTER TABLE flows DROP COLUMN IF EXISTS start_check_at, DROP COLUMN IF EXISTS start_wait")


if __name__ == "__main__":
    with psycopg.connect(os.environ["AGENTFLOW_DATABASE_URL"]) as db:
        migrate(db)
