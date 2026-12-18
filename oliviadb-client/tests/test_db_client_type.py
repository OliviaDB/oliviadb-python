# SPDX-License-Identifier: Apache-2.0
"""OliviaDB/oliviadb#362: ``Db`` and ``AsyncDb`` refuse a URL (or nothing) where a client goes, at once and
with a message that says what to give, instead of an ``AttributeError`` at the first request."""

from __future__ import annotations

import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from oliviadb import OliviaDbClient
from oliviadb.aio import AsyncDb
from oliviadb.dsl import Db


class DbClientTypeTest(unittest.TestCase):
    def test_a_url_or_nothing_is_refused(self) -> None:
        for bad in ("https://localhost:8443", b"x", None):
            with self.assertRaisesRegex(TypeError, "Db takes a client"):
                Db(bad)
            with self.assertRaisesRegex(TypeError, "Db takes a client"):
                AsyncDb(bad)

    def test_a_client_is_taken(self) -> None:
        self.assertIsInstance(Db(OliviaDbClient("http://127.0.0.1:1", api_key="k")), Db)


if __name__ == "__main__":
    unittest.main()
