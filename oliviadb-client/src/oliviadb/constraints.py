# SPDX-License-Identifier: Apache-2.0
"""The limits of a schema's types as ``typing.Annotated`` metadata (OliviaDB/oliviadb#120).

Generated ``New`` classes annotate a field with them: ``name: Annotated[str, MaxLen(20)]`` for a
``string(20)``, ``Ge``/``Le`` for the range of an integer, ``MinLen``/``MaxLen`` for ``bytes(n)``,
``Digits(p, s)`` for ``decimal(p,s)``. With ``annotated-types`` installed (pydantic depends on it)
``MaxLen``, ``MinLen``, ``Ge`` and ``Le`` *are* its classes, so ``pydantic.TypeAdapter`` and
``pydantic.dataclasses`` enforce them; without it they are plain frozen dataclasses with the same
attributes and nothing enforces them but the client's own check of a write, which is exact
(``string(n)`` counts UTF-8 bytes, ``MaxLen`` counts characters, which are never more: a string
``MaxLen`` refuses, the server refuses too). ``Digits`` has the attributes ``max_digits`` and
``decimal_places`` of pydantic's ``Field``."""

from __future__ import annotations

from dataclasses import dataclass

try:  # pragma: no cover - which branch runs depends on the environment
    from annotated_types import Ge, Le, MaxLen, MinLen  # type: ignore[import-not-found,unused-ignore]
except ImportError:  # pragma: no cover

    @dataclass(frozen=True)
    class MaxLen:  # type: ignore[no-redef,unused-ignore]
        """At most ``max_length`` (``annotated_types.MaxLen``)."""

        max_length: int

    @dataclass(frozen=True)
    class MinLen:  # type: ignore[no-redef,unused-ignore]
        """At least ``min_length`` (``annotated_types.MinLen``)."""

        min_length: int

    @dataclass(frozen=True)
    class Ge:  # type: ignore[no-redef,unused-ignore]
        """At least ``ge`` (``annotated_types.Ge``)."""

        ge: int

    @dataclass(frozen=True)
    class Le:  # type: ignore[no-redef,unused-ignore]
        """At most ``le`` (``annotated_types.Le``)."""

        le: int


@dataclass(frozen=True)
class Digits:
    """A ``decimal(p,s)``: at most ``max_digits`` digits, ``decimal_places`` of them after the point.

    >>> d = Digits(max_digits=12, decimal_places=2)
    >>> (d.max_digits, d.decimal_places)
    (12, 2)
    """

    max_digits: int
    decimal_places: int


__all__ = ["Digits", "Ge", "Le", "MaxLen", "MinLen"]
