# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#120: the limits of a schema's types as ``typing.Annotated`` metadata. The shape
of the generated classes is checked in the core (``generated_code_carries_the_limits``); here the
runtime names they use exist and read the way ``annotated-types`` readers (pydantic) expect."""

from __future__ import annotations

import unittest
from dataclasses import dataclass
from decimal import Decimal
from typing import Annotated, get_type_hints

from oliviadb import constraints as _c


@dataclass(frozen=True, kw_only=True)
class New:
    name: Annotated[str, _c.MaxLen(20)]
    amount: Annotated[Decimal, _c.Digits(18, 2)]
    n: Annotated[int, _c.Ge(0), _c.Le(255)]
    pan: Annotated[bytes, _c.MinLen(4), _c.MaxLen(4)]


class Constraints(unittest.TestCase):
    def test_generated_shape_resolves_with_extras(self) -> None:
        hints = get_type_hints(New, include_extras=True)
        self.assertEqual(hints["name"].__metadata__[0].max_length, 20)
        d = hints["amount"].__metadata__[0]
        self.assertEqual((d.max_digits, d.decimal_places), (18, 2))
        self.assertEqual([m.ge if hasattr(m, "ge") else m.le for m in hints["n"].__metadata__], [0, 255])
        pan = hints["pan"].__metadata__
        self.assertEqual((pan[0].min_length, pan[1].max_length), (4, 4))

    def test_pydantic_enforces_them_when_it_is_installed(self) -> None:
        try:
            from pydantic import TypeAdapter, ValidationError
        except ImportError:
            self.skipTest("pydantic is not installed")
        ta = TypeAdapter(get_type_hints(New, include_extras=True)["name"])
        ta.validate_python("x" * 20)
        with self.assertRaises(ValidationError):
            ta.validate_python("x" * 21)


if __name__ == "__main__":
    unittest.main()
