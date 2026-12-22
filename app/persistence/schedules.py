"""Durable deadlines for code-defined Controller tasks."""

from dataclasses import dataclass
from datetime import datetime

from app.persistence.database import Database, required


@dataclass
class ScheduleStore:
    database: Database

    def load(self, name: str, first_run: datetime) -> datetime:
        """Keep the saved deadline across restarts and interval changes."""
        with self.database.transaction() as tx:
            tx.exec("INSERT INTO task_schedules VALUES (%s, %s) ON CONFLICT DO NOTHING", (name, first_run))
            row = required(tx.one("SELECT next_run_at FROM task_schedules WHERE name=%s", (name,)))
            return row["next_run_at"]

    def save(self, name: str, deadline: datetime) -> None:
        """Checkpoint a completed attempt independently of the handler's transaction."""
        if not self.database.exec("UPDATE task_schedules SET next_run_at=%s WHERE name=%s", (deadline, name)):
            raise RuntimeError(f"Missing schedule for {name}")
