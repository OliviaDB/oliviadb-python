# SPDX-License-Identifier: Apache-2.0
"""A typed path from text names its type or is refused (``path-keys.md``: levels alternate a type name and a key).
OliviaDB/oliviadb#343, #356."""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb.dsl import Path, RequestRefusedError


class PathTypeTest(unittest.TestCase):
    def test_the_type_names_and_the_number_of_levels_are_checked(self) -> None:
        for text, node in (("Book/b/Chapter/~0001", True), ("Book/b/Chapter", False)):
            self.assertEqual(Path.from_text(text).require_type("Book/Chapter", node).text, text)
        for text in ("Book/b", "Book/b/Chapter", "Book/b/Page/1", "Shelf/b/Chapter/1", "Book/b/Chapter/1/Line/1", ""):
            with self.assertRaises(RequestRefusedError, msg=text):
                Path.from_text(text).require_type("Book/Chapter", True)


if __name__ == "__main__":
    unittest.main()
