# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#120: a value that breaks its type's constraint is refused before it is sent,
with the answer the server gives (422 invalid-request, ``field``). The expected texts are the
server's own (core ``oliviadb-schema/src/codec.rs``: ``put_text``, ``parse_decimal``, ``put_be``)."""

from __future__ import annotations

import unittest
from decimal import Decimal

from oliviadb import InvalidRequestError
from oliviadb import dsl as _d


def refused(limit: str, value: object) -> InvalidRequestError:
    with unittest.TestCase().assertRaises(InvalidRequestError) as cm:
        _d.check_limit("f", limit, value)
    return cm.exception


class Limits(unittest.TestCase):
    def test_string_counts_utf8_bytes_like_the_server(self) -> None:
        _d.check_limit("f", "string(40)", "x" * 40)
        e = refused("string(40)", "x" * 41)
        self.assertEqual(e.detail, "f: 41 bytes of UTF-8, at most 40")
        self.assertEqual((e.status, e.field, e.retryable), (422, "f", False))
        _d.check_limit("f", "string(40)", "é" * 20)
        self.assertEqual(refused("string(40)", "é" * 21).detail, "f: 42 bytes of UTF-8, at most 40")

    def test_decimal_fraction_digits_and_precision(self) -> None:
        _d.check_limit("f", "decimal(9,2)", Decimal("1234567.89"))
        _d.check_limit("f", "decimal(9,2)", Decimal("-0.5"))
        self.assertEqual(refused("decimal(9,2)", Decimal("1.234")).detail, 'f: "1.234" has more than 2 fraction digits')
        self.assertEqual(refused("decimal(9,2)", Decimal("12345678")).detail, 'f: "12345678" has more than 9 digits')

    def test_integer_ranges(self) -> None:
        _d.check_limit("f", "int8", -128)
        self.assertEqual(refused("int8", 128).detail, "f: 128 is outside -128..=127")
        self.assertEqual(refused("uint8", -1).detail, "f: -1 is outside 0..=255")
        self.assertEqual(refused("int32", 2**31).detail, "f: 2147483648 is outside -2147483648..=2147483647")
        _d.check_limit("f", "uint64", 2**64 - 1)

    def test_bytes_and_no_limit(self) -> None:
        self.assertEqual(refused("bytes(4)", b"abc").detail, "f: 3 bytes, bytes(4) wants 4")
        _d.check_limit("f", None, "anything")
        _d.check_limit("f", "string(1)", None)

    def test_encode_fields_checks_sets_not_adds(self) -> None:
        defs = {
            "label": _d.F("label", _d.c_str, True, limit="string(3)"),
            "count": _d.F("count", _d.c_int, True, limit="int8"),
        }
        self.assertEqual(_d.encode_fields(defs, {"label": "abc", "count": 1}), {"label": "abc", "count": 1})
        with self.assertRaises(InvalidRequestError):
            _d.encode_fields(defs, {"label": "abcd"})
        # A delta may be outside the type's range; the server checks the result.
        self.assertEqual(_d.encode_fields(defs, {"count": 200}, check=False), {"count": 200})


if __name__ == "__main__":
    unittest.main()
