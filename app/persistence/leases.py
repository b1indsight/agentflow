"""PostgreSQL receipt ownership shared by Controller-side consumers."""

from datetime import timedelta
from uuid import UUID, uuid4

from psycopg import sql

from app.persistence.database import Repository, Row


class LeaseStore(Repository):
    """Claim separately, then fence the business transaction with the same token."""

    table: str
    key: str
    attempts_column: str
    deadline: str
    database_clock = False
    claim_fields = sql.SQL("w.*")
    lock_fields = sql.SQL("1")

    def _clock_sql(self) -> sql.Composable:
        return sql.SQL("now()") if self.database_clock else sql.Literal(self._db.now())

    def _claim[T](self, model: type[T], selection: sql.Composable) -> T | None:
        query = sql.SQL("""
            WITH candidate AS (
              SELECT {key} FROM {table} head
              WHERE ((state='pending' AND {due}<={now})
                  OR (state='processing' AND claim_expires_at<={now}))
              {selection} FOR UPDATE SKIP LOCKED LIMIT 1
            )
            UPDATE {table} w SET state='processing', {tries}={tries}+1, claim_token=%s,
              claim_expires_at={now}+%s FROM candidate c WHERE w.{key}=c.{key} RETURNING {fields}
        """).format(key=sql.Identifier(self.key), table=sql.Identifier(self.table),
                    tries=sql.Identifier(self.attempts_column), due=sql.Identifier(self.deadline),
                    now=self._clock_sql(), selection=selection, fields=self.claim_fields)
        return self._db.one(query, (uuid4().hex, timedelta(seconds=60)), model=model)

    def _lock(self, key: str | UUID, token: str | None) -> Row | None:
        query = sql.SQL(
            "SELECT {} FROM {} WHERE {}=%s AND state='processing' AND claim_token=%s "
            "AND claim_expires_at>{} FOR UPDATE"
        ).format(self.lock_fields, sql.Identifier(self.table), sql.Identifier(self.key), self._clock_sql())
        return self._db.one(query, (key, token))
