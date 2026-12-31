import dataclasses
import functools
import typing
from typing import Any, Optional, Set, Type

from mashumaro.dialect import Dialect
from pydantic import BaseModel

from flytekit.extras.pydantic_transformer.transformer import dump_model, load_model


def _find_models(tp: Any, models: Set[Type[BaseModel]], seen: Set[type]) -> None:
    if isinstance(tp, type) and issubclass(tp, BaseModel):
        # Pydantic handles everything below a model, so there is no need to look inside.
        models.add(tp)
        return

    for arg in typing.get_args(tp):
        _find_models(arg, models, seen)

    cls = typing.get_origin(tp) or tp
    if isinstance(cls, type) and dataclasses.is_dataclass(cls) and cls not in seen:
        seen.add(cls)
        try:
            field_types = list(typing.get_type_hints(cls, include_extras=True).values())
        except Exception:
            # An annotation can't be resolved. mashumaro reports that with a better error message.
            field_types = [f.type for f in dataclasses.fields(cls)]
        for field_type in field_types:
            _find_models(field_type, models, seen)


def get_pydantic_dialect(tp: Any) -> Optional[Type[Dialect]]:
    """
    Return a mashumaro dialect that lets Pydantic (de)serialize the models used in ``tp``, or None if there are none.

    mashumaro doesn't know Pydantic models. The strategies are registered per model class, because deserializing needs
    the class and older mashumaro versions only look up the exact type.
    """
    models: Set[Type[BaseModel]] = set()
    _find_models(tp, models, set())
    if not models:
        return None

    class PydanticDialect(Dialect):
        serialization_strategy = {
            model: {"serialize": dump_model, "deserialize": functools.partial(load_model, model)} for model in models
        }

    return PydanticDialect
