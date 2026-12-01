"""Durable console settings with independent optimistic concurrency checks."""

from enum import StrEnum

from psycopg import sql
from psycopg.rows import class_row
from psycopg.types.json import Jsonb

from app.domain.models import AgentModelSettings, CodingModelSettings
from app.persistence.records import required
from app.persistence.repository import Repository


class SettingsConflict(Exception):
    """Another settings write has advanced the caller's revision."""


class TextSetting(StrEnum):
    """Nullable text columns that can be changed independently of a settings group."""

    SKILL_REPOSITORY = "skill_repository"


class SettingsStore(Repository):
    """Persist individual settings and the revision-guarded coding defaults."""

    def get_value(self, key: TextSetting) -> str | None:
        with self._db.connection() as connection:
            row = required(connection.execute(
                sql.SQL("SELECT {} AS value FROM runtime_settings WHERE id=1").format(sql.Identifier(key.value)),
            ).fetchone())
            return row["value"]

    def set_value(self, key: TextSetting, value: str | None, *, expected: str | None) -> None:
        """Replace a single value only if it still matches the caller's snapshot (including NULL)."""
        with self._db.connection() as connection:
            updated = connection.execute(
                sql.SQL("UPDATE runtime_settings SET {col}=%s WHERE id=1 AND {col} IS NOT DISTINCT FROM %s")
                .format(col=sql.Identifier(key.value)), (value, expected),
            )
            if not updated.rowcount:
                raise SettingsConflict

    def get(self) -> CodingModelSettings:
        with self._db.connection() as connection:
            return required(connection.cursor(row_factory=class_row(CodingModelSettings)).execute(
                "SELECT models,utility_models,revision FROM runtime_settings WHERE id=1",
            ).fetchone())

    def update(
        self,
        models: dict[str, AgentModelSettings],
        *,
        utility_models: dict[str, AgentModelSettings] | None = None,
        expected_revision: int,
    ) -> CodingModelSettings:
        with self._db.connection() as connection:
            models_payload = Jsonb({agent: settings.model_dump() for agent, settings in models.items()})
            if utility_models is None:
                row = connection.cursor(row_factory=class_row(CodingModelSettings)).execute(
                    "UPDATE runtime_settings SET models=%s,revision=revision+1 WHERE id=1 AND revision=%s "
                    "RETURNING models,utility_models,revision",
                    (models_payload, expected_revision),
                ).fetchone()
            else:
                utility_payload = Jsonb({agent: settings.model_dump() for agent, settings in utility_models.items()})
                row = connection.cursor(row_factory=class_row(CodingModelSettings)).execute(
                    "UPDATE runtime_settings SET models=%s,utility_models=%s,revision=revision+1 "
                    "WHERE id=1 AND revision=%s RETURNING models,utility_models,revision",
                    (models_payload, utility_payload, expected_revision),
                ).fetchone()
            if row is None:
                raise SettingsConflict
            return row
