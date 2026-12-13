"""Durable console settings with independent optimistic concurrency checks."""

from enum import StrEnum

from psycopg import sql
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
        row = required(self._db.one(
            sql.SQL("SELECT {} AS value FROM runtime_settings WHERE id=1").format(sql.Identifier(key.value)),
        ))
        return row["value"]

    def set_value(self, key: TextSetting, value: str | None, *, expected: str | None) -> None:
        """Replace a single value only if it still matches the caller's snapshot (including NULL)."""
        updated = self._db.exec(
            sql.SQL("UPDATE runtime_settings SET {col}=%s WHERE id=1 AND {col} IS NOT DISTINCT FROM %s")
            .format(col=sql.Identifier(key.value)), (value, expected),
        )
        if not updated:
            raise SettingsConflict

    def get(self) -> CodingModelSettings:
        return required(self._db.one(
            "SELECT models,revision FROM runtime_settings WHERE id=1", model=CodingModelSettings,
        ))

    def update(
        self, models: dict[str, AgentModelSettings], *, expected_revision: int,
    ) -> CodingModelSettings:
        row = self._db.one(
            "UPDATE runtime_settings SET models=%s,revision=revision+1 WHERE id=1 AND revision=%s"
            " RETURNING models,revision",
            (Jsonb({agent: settings.model_dump() for agent, settings in models.items()}), expected_revision),
            model=CodingModelSettings,
        )
        if row is None:
            raise SettingsConflict
        return row
