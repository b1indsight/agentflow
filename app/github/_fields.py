"""Pydantic declarations shared by immutable resource observations."""

from typing import Any, ClassVar

from pydantic import BaseModel, ConfigDict
from pydantic.fields import FieldInfo
from pydantic_core import PydanticUndefined


def unobserved_field() -> FieldInfo:
    """Omit unknown facts from serialization while preserving an observed None."""
    return FieldInfo.from_field(default_factory=lambda: PydanticUndefined,
                                exclude_if=lambda value: value is PydanticUndefined)


class ObservedResource(BaseModel):
    """Immutable observation whose unset fields raise instead of leaking sentinel values."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    _unobserved_message: ClassVar[str] = "{name} has not been observed; call refetch()"

    def __getattribute__(self, name: str) -> Any:
        # Unset Pydantic defaults represent unknown observations, never remote facts.
        if (name in type(self).model_fields
                and name not in object.__getattribute__(self, "__pydantic_fields_set__")):
            raise AttributeError(self._unobserved_message.format(name=name))
        return super().__getattribute__(name)
