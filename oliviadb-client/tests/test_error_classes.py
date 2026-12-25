# SPDX-License-Identifier: Apache-2.0
"""A 413 and a 429 have classes of their own, a 429's an ``UnavailableError`` as before (spec
``sdk-dsl.md`` 4, OliviaDB/oliviadb#326)."""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

import oliviadb


class ErrorClassesTest(unittest.TestCase):
    def test_413(self) -> None:
        e = oliviadb.OliviaDbError.of(413, {"type": "https://olivia-db.com/problems/txn-too-large", "limit": 10})
        self.assertIsInstance(e, oliviadb.TooLargeError)
        self.assertEqual(e.limit, 10)

    def test_429(self) -> None:
        e = oliviadb.OliviaDbError.of(429, {"type": "https://olivia-db.com/problems/rate-limited"})
        self.assertIsInstance(e, oliviadb.RateLimitedError)
        self.assertIsInstance(e, oliviadb.UnavailableError)
        self.assertNotIsInstance(oliviadb.OliviaDbError.of(503, {}), oliviadb.RateLimitedError)


if __name__ == "__main__":
    unittest.main()
