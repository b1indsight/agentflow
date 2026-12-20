"""Offline cleanup for databases that ran an earlier PR #351 Controller."""

import os

import psycopg

from app.persistence.console_schema import CONSOLE_REFRESH


def migrate(connection: psycopg.Connection) -> None:
    with connection.transaction():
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
        connection.execute("DROP INDEX IF EXISTS ix_start_due")
        connection.execute("ALTER TABLE flows DROP COLUMN IF EXISTS start_check_at, DROP COLUMN IF EXISTS start_wait")


if __name__ == "__main__":
    with psycopg.connect(os.environ["AGENTFLOW_DATABASE_URL"]) as db:
        migrate(db)
