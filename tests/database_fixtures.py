"""Create and reset disposable PostgreSQL schemas for integration tests."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from uuid import uuid4

from psycopg import sql
from psycopg.conninfo import make_conninfo

from app.persistence.database import Database


@contextmanager
def temporary_schema(admin: Database) -> Iterator[Database]:
    schema = f"test_{uuid4().hex}"
    name = sql.Identifier(schema)
    with admin.connection() as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(name))
    try:
        # Prepared ledger queries must never cross schemas with different row types.
        url = make_conninfo(admin.database_url, options=f"-c search_path={schema}")
        with closing(Database(url)) as db:
            yield db
    finally:
        with admin.connection() as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(name))


def reset_sql(db: Database) -> sql.Composed:
    """Build cleanup for this disposable schema only, before any test can change it."""
    tables = db.all(
        "SELECT schemaname, tablename FROM pg_tables WHERE schemaname = current_schema() "
        "AND tablename <> 'flowtool_schema_version' ORDER BY tablename"
    )
    names = [sql.Identifier(row["schemaname"], row["tablename"]) for row in tables]
    targets = sql.SQL(", ").join(names)
    if not db.exists("SELECT 1 WHERE current_setting('is_superuser') = 'on'"):
        return sql.SQL("TRUNCATE {} RESTART IDENTITY").format(targets)

    # Rewriting every index on TRUNCATE dominates small tests. Delete under the same
    # exclusive lock, suppressing cyclic FKs and evidence triggers only during cleanup.
    sequences = db.all("SELECT schemaname, sequencename FROM pg_sequences WHERE schemaname = current_schema()")
    return sql.SQL("; ").join([
        sql.SQL("LOCK TABLE {} IN ACCESS EXCLUSIVE MODE").format(targets),
        sql.SQL("SET LOCAL session_replication_role = replica"),
        *(sql.SQL("DELETE FROM {}").format(name) for name in names),
        sql.SQL("SET LOCAL session_replication_role = origin"),
        *(sql.SQL("ALTER SEQUENCE {} RESTART").format(sql.Identifier(row["schemaname"], row["sequencename"]))
          for row in sequences),
    ])


def reset_schema(db: Database, reset: sql.Composed) -> None:
    """Clear committed data and restore the initial settings row in one transaction."""
    with db.connection() as connection:
        connection.execute("SET LOCAL lock_timeout = '5s'")
        connection.execute(reset)
        connection.execute("INSERT INTO runtime_settings(id) VALUES (1)")
