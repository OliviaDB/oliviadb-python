# SPDX-License-Identifier: Apache-2.0
"""Percent escapes that are not UTF-8 are refused in a reference's key parts (OliviaDB/oliviadb#572)."""

from __future__ import annotations

import unittest

from oliviadb import dsl, v2


class RefUtf8Test(unittest.TestCase):
    def test_escapes_that_are_not_utf8_are_refused(self) -> None:
        for text in ("C1/%E2%28", "C1/%C3", "bad%zz"):
            with self.assertRaises(dsl.DecodeError, msg=text):
                _ = dsl.Ref(text).key_parts
            with self.assertRaises(v2.V2Error, msg=text):
                _ = v2.Ref(text).key
        self.assertEqual(dsl.Ref("M%201,x/%C3%A9").key_parts, ("M 1", "x", "\u00e9"))
